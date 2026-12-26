use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::ffi::{ByteProgress, CableEvents, CableOutcome, Cell, Config, ConfigCode, DbError, HttpRequest, OpenDatabase, OpenOptions, OpenPorts, OperationDefinition, PutFile, PutTarget, RawFailure, RawOutcome, SessionStanding, TestClock, Transport};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::transport::TransferIdentity;
use crate::value::ScalarKind;
use serde_json::{json, Value};
use tokio::sync::oneshot;

const DOCUMENT: &str = "query Lookup($id: ID!) { note(id: $id) { id text } }";
const PRIMARY: &str = "https://a.test/graphql";
const OTHER_PORT: &str = "https://a.test:8443/graphql";
const OTHER_HOST: &str = "https://b.test/graphql";
const PRIMARY_EQUIVALENT: &str = "https://A.TEST:443/tenant/v2/graphql";

// Accepts either wire spelling of host case and default port, keeps the route.
fn wire_route(url: &str) -> String {
    let Some((scheme, (authority, path))) = url.split_once("://").and_then(|(scheme, rest)| Some((scheme, rest.split_once('/')?))) else { return url.into() };
    let (scheme, host) = (scheme.to_ascii_lowercase(), authority.to_ascii_lowercase());
    let host = if scheme == "https" { host.strip_suffix(":443").unwrap_or(&host) } else { &host };
    format!("{scheme}://{host}/{path}")
}

#[derive(Default)]
struct Endpoint { requests: Mutex<Vec<HttpRequest>>, unexpected: AtomicUsize, held: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<String>)>>, scripted: Mutex<HashMap<String, VecDeque<RawOutcome>>>, applied: Mutex<Vec<String>> }

#[async_trait::async_trait]
impl Transport for Endpoint {
    fn app_headers(&self) -> HashMap<String, String> { HashMap::new() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: HttpRequest) -> RawOutcome {
        self.requests.lock().unwrap().push(request.clone());
        let held = self.held.lock().unwrap().take();
        let input = serde_json::from_str::<Value>(&request.body).ok().and_then(|body| body["variables"]["text"].as_str().map(str::to_owned));
        let scripted = input.and_then(|input| self.scripted.lock().unwrap().get_mut(&input)?.pop_front().map(|outcome| (input, outcome)));
        if let Some((input, outcome)) = scripted {
            self.applied.lock().unwrap().push(input);
            if let Some((entered, release)) = held {
                entered.send(()).expect("handoff observer left");
                tokio::time::timeout(Duration::from_secs(5), release).await.expect("failure not released").expect("failure gate dropped");
            }
            return outcome;
        }
        if let Some((entered, release)) = held {
            entered.send(()).expect("handoff observer left");
            let text = tokio::time::timeout(Duration::from_secs(5), release).await.expect("response not released").expect("response gate dropped");
            return RawOutcome::response(200, json!({"data":{"note":{"id":"7","text":text}}}).to_string());
        }
        let text = match wire_route(&request.url).as_str() {
            PRIMARY => "alpha",
            "https://a.test/tenant/v2/graphql" => "delta",
            OTHER_PORT => "beta",
            OTHER_HOST => "gamma",
            "https://graphql.test/graphql" => "from server",
            _ => return RawOutcome::Failed { failure: RawFailure::deadline() },
        };
        RawOutcome::response(200, json!({"data":{"note":{"id":"7","text":text}}}).to_string())
    }

    async fn open_cable(&self, _: String, _: HashMap<String, String>, _: u64, _: Arc<dyn CableEvents>) -> CableOutcome {
        self.unexpected.fetch_add(1, Ordering::SeqCst);
        CableOutcome::Failed { failure: RawFailure::deadline(), handshake_status: None }
    }

    async fn put(&self, _: PutTarget, _: PutFile, _: TransferIdentity, _: Arc<ByteProgress>) -> RawOutcome {
        self.unexpected.fetch_add(1, Ordering::SeqCst);
        RawOutcome::Failed { failure: RawFailure::deadline() }
    }
}

async fn connect(endpoint: &str, http: Arc<Endpoint>) -> Result<Arc<crate::ffi::Database>, crate::ffi::DbError> {
    let options = OpenOptions { operations: vec![OperationDefinition { name: "Lookup".into(), document: DOCUMENT.into() }] };
    let schema = json!({"models": [], "operations": [{"name": "Lookup", "returns": FieldSpec::raw("Lookup")}]});
    let ports = OpenPorts { endpoint: Some(endpoint.into()), transport: Some(http), ..Default::default() };
    OpenDatabase::new().open(Config { path: None }, schema.to_string(), options, ports, None).await
}

#[tokio::test(flavor = "multi_thread")]
async fn public_graphql_needs_no_custom_session() {
    within(async {
        let http = Arc::new(Endpoint::default());
        let url = "https://graphql.test/graphql";
        let database = connect(url, http.clone()).await.unwrap();
        database.set_online(true).await.unwrap();
        let result = database.call(database.session_epoch(), "Lookup".into(), r#"{"id":"7"}"#.into()).await;
        let status = database.session_status().unwrap();
        database.close_database().await.unwrap();
        assert_eq!(http.unexpected.load(Ordering::SeqCst), 0);
        assert_eq!(status.phase, SessionStanding::None);
        assert_eq!(serde_json::from_str::<Value>(&result.unwrap()).unwrap(), json!({"id":"7","text":"from server"}));
        let calls = http.requests.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert_eq!((call.url.as_str(), call.method.as_str()), (url, "POST"));
        assert_eq!(serde_json::from_str::<Value>(&call.body).unwrap(), json!({"operationName":"Lookup","variables":{"id":"7"},"query":DOCUMENT}));
        assert!(call.headers.keys().all(|key| matches!(key.to_ascii_lowercase().as_str(), "content-type" | "accept" | "user-agent")), "unexpected header names: {:?}", call.headers.keys());
        assert!(call.headers.iter().any(|(name, value)| name.eq_ignore_ascii_case("content-type") && value == "application/json"));
    }).await;
}

async fn append_with_uncertain_answer(text: &str, failure: RawOutcome) -> (bool, String) {
    let url = "https://graphql.test/graphql";
    let document = "mutation Append($id: ID!, $text: String!) { appendNote(id: $id, text: $text) { id text } }";
    let reply = |id: &str, value: &str| RawOutcome::response(200, json!({"data":{"appendNote":{"id":id,"text":value}}}).to_string());
    let script = HashMap::from([
        ("control".to_string(), VecDeque::from([reply("server-control", "stamped by the server")])),
        (text.to_string(), VecDeque::from([failure, reply("server-replay", "replayed")])),
        ("later".to_string(), VecDeque::from([reply("server-later", "confirmed for the later input")])),
    ]);
    let http = Arc::new(Endpoint { scripted: Mutex::new(script), ..Default::default() });
    let clock = TestClock::new(1_000);
    let options = OpenOptions { operations: vec![OperationDefinition { name: "Append".into(), document: document.into() }] };
    let schema = json!({"models": [], "operations": [{"name": "Append", "returns": FieldSpec::raw("Append")}]});
    let ports = OpenPorts { endpoint: Some(url.into()), transport: Some(http.clone()), ..Default::default() };
    let database = OpenDatabase::new().open_with_clock(Config { path: None }, schema.to_string(), ports, clock.clone(), options, None).await.unwrap();
    database.set_online(true).await.unwrap();
    let send = |value: &str| {
        let (database, input) = (database.clone(), json!({"id":"7","text":value}).to_string());
        async move { database.call(database.session_epoch(), "Append".into(), input).await }
    };
    let control = send("control").await.map(|answer| serde_json::from_str::<Value>(&answer).unwrap());
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    *http.held.lock().unwrap() = Some((entered_tx, release_rx));
    let mut pending = tokio::spawn(send(text));
    tokio::select! {
        early = &mut pending => panic!("call ended before the transport handoff: {early:?}"),
        entered = entered_rx => entered.unwrap(),
    }
    let waiting = !pending.is_finished();
    let released = release_tx.send(String::new()).is_ok();
    let result = loop {
        let armed = clock.armed();
        clock.advance(1_000);
        tokio::select! {
            done = &mut pending => break done.expect("call task failed"),
            _ = clock.await_armed(armed) => {}
        }
    };
    clock.advance(60_000);
    let later = send("later").await.map(|answer| serde_json::from_str::<Value>(&answer).unwrap());
    database.close_database().await.unwrap();

    let applied = http.applied.lock().unwrap().clone();
    let dispatches: Vec<_> = http.requests.lock().unwrap().iter().map(|sent| (sent.url.clone(), sent.method.clone(), serde_json::from_str::<Value>(&sent.body).unwrap())).collect();
    let expected = ["control", text, "later"].map(|value| (url.to_string(), "POST".to_string(), json!({"operationName":"Append","variables":{"id":"7","text":value},"query":document})));
    let unexpected = http.unexpected.load(Ordering::SeqCst);
    let holds = matches!(&control, Ok(value) if *value == json!({"id":"server-control","text":"stamped by the server"}))
        && waiting && released
        && matches!(result, Err(DbError::Unconfirmed))
        && matches!(&later, Ok(value) if *value == json!({"id":"server-later","text":"confirmed for the later input"}))
        && applied == ["control", text, "later"]
        && dispatches == expected
        && unexpected == 0;
    let sent: Vec<_> = dispatches.iter().map(|(to, method, body)| format!("{method} {to} {} {}", body["operationName"], body["variables"])).collect();
    (holds, format!("control {control:?}; pending at held failure {waiting}; released {released}; caller {result:?}; later call {later:?}; applied {applied:?}; dispatches {sent:?}; exact requests {}; unexpected {unexpected}", dispatches == expected))
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_standard_mutation_answer_is_unconfirmed_without_a_second_dispatch() {
    let lost = RawOutcome::Failed { failure: RawFailure { domain: "NSURLErrorDomain".into(), code: Some(-1005), message: "the connection was lost after the server applied the request".into() } };
    let link = within(append_with_uncertain_answer("after link loss", lost)).await;
    let gateway = within(append_with_uncertain_answer("after gateway timeout", RawOutcome::response(504, ""))).await;
    assert!(link.0 && gateway.0, "\nlost link (-1005) holds={}: {}\ngateway 504 holds={}: {}", link.0, link.1, gateway.0, gateway.1);
}

#[tokio::test(flavor = "multi_thread")]
async fn disabling_message_protection_never_permits_cleartext_http() {
    within(async {
        let mut holds = true;
        let mut observed = Vec::new();
        for origin in [
            "http://graphql.test/graphql",
            "HtTp://graphql.test/graphql",
            "http://localhost/graphql",
            "http://127.0.0.1/graphql",
            "http://[::1]/graphql",
            "http://graphql.test:443/graphql",
        ] {
            let http = Arc::new(Endpoint::default());
            let opened = connect(origin, http.clone()).await;
            let dispatched_at_open = http.requests.lock().unwrap().len();
            let (refused, outcome) = match opened {
                Err(error) => (matches!(error, DbError::Config { code: ConfigCode::InvalidRequest, .. }), format!("open {error:?}")),
                Ok(database) => {
                    let online = database.set_online(true).await;
                    let (entered, _observer) = oneshot::channel();
                    let (release, gate) = oneshot::channel();
                    release.send("answered".to_string()).unwrap();
                    *http.held.lock().unwrap() = Some((entered, gate));
                    let call = database.call(database.session_epoch(), "Lookup".into(), r#"{"id":"7"}"#.into()).await;
                    let closed = database.close_database().await;
                    (false, format!("open accepted; online {online:?}; call {call:?}; close {closed:?}"))
                }
            };
            let dispatched: Vec<_> = http.requests.lock().unwrap().iter().map(|sent| sent.url.clone()).collect();
            let unexpected = http.unexpected.load(Ordering::SeqCst);
            // Sole ownership after a refusal leaves nothing that could still dispatch later.
            let owners = Arc::strong_count(&http);
            holds &= refused && dispatched_at_open == 0 && dispatched.is_empty() && unexpected == 0 && owners == 1;
            observed.push(format!("{origin}: {outcome}; dispatches at open {dispatched_at_open}; dispatches in total {} {dispatched:?}; unexpected {unexpected}; transport owners {owners}", dispatched.len()));
        }
        assert!(holds, "cleartext origin not refused before dispatch:\n{}", observed.join("\n"));
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn persisted_remote_rows_belong_to_the_graphql_origin() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let owner = OpenDatabase::new();
        let mut model = ModelSpec::new("Note", vec![
            FieldSpec::scalar("id", ScalarKind::Id),
            FieldSpec::scalar("text", ScalarKind::Str),
        ]);
        model.storage = Storage::Disk;
        let schema = json!({"models":[model],"operations":[{
            "name":"Lookup","returns":FieldSpec::raw("Lookup"),
            "lands":[{"model":"Note","root":"note"}]
        }]}).to_string();
        // Each visit: endpoint, row found on open, row written by a call.
        let spellings = [
            (PRIMARY_EQUIVALENT, None, Some("delta")),
            (PRIMARY, Some("delta"), Some("alpha")),
            (PRIMARY_EQUIVALENT, Some("alpha"), None),
        ];
        let origins = [
            (PRIMARY, None, Some("alpha")),
            (PRIMARY, Some("alpha"), None),
            (OTHER_PORT, None, Some("beta")),
            (OTHER_PORT, Some("beta"), None),
            (PRIMARY, Some("alpha"), None),
            (OTHER_HOST, None, Some("gamma")),
            (OTHER_HOST, Some("gamma"), None),
            (PRIMARY, Some("alpha"), None),
            (OTHER_PORT, Some("beta"), None),
            (PRIMARY_EQUIVALENT, Some("alpha"), None),
        ];
        let note = |text: &str| ("7".to_string(), vec![Cell::Text { value: text.into() }]);
        for (file, visits) in [("spellings.sqlite", &spellings[..]), ("origins.sqlite", &origins[..])] {
            let path = directory.path().join(file);
            let http = Arc::new(Endpoint::default());
            let mut routes = Vec::new();
            for &(url, found, written) in visits {
                let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
                let ports = OpenPorts { endpoint: Some(url.into()), transport: Some(http.clone()), ..Default::default() };
                let options = OpenOptions { operations: vec![OperationDefinition { name: "Lookup".into(), document: DOCUMENT.into() }] };
                let db = owner.open(config, schema.clone(), options, ports, None).await.unwrap();
                let epoch = db.session_epoch();
                let mut called = None;
                if written.is_some() {
                    let previous = db.read_row(epoch, "Note".into(), "7".into()).await.unwrap().map(|row| (row.id, row.cells));
                    assert_eq!(previous, found.map(note), "{file}: row on open at {url}");
                    db.set_online(true).await.unwrap();
                    called = Some(db.call(epoch, "Lookup".into(), r#"{"id":"7"}"#.into()).await);
                    routes.push(wire_route(url));
                }
                let row = db.read_row(epoch, "Note".into(), "7".into()).await.unwrap().map(|row| (row.id, row.cells));
                db.close_database().await.unwrap();
                let sent: Vec<_> = http.requests.lock().unwrap().iter().map(|request| wire_route(&request.url)).collect();
                assert_eq!(sent, routes, "{file}: missing, misrouted or unexpected request by the visit to {url}");
                assert!(matches!(called, None | Some(Ok(_))), "{file}: call at {url}: {called:?}");
                assert_eq!(row, written.or(found).map(note), "{file}: persisted row at {url}");
            }
            assert_eq!(http.unexpected.load(Ordering::SeqCst), 0, "{file}");
        }
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn public_device_read_outlives_an_account_reset() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.sqlite");
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let http = Arc::new(Endpoint { held: Mutex::new(Some((entered_tx, release_rx))), ..Default::default() });
        let mut model = ModelSpec::new("Note", vec![
            FieldSpec::scalar("id", ScalarKind::Id),
            FieldSpec::scalar("text", ScalarKind::Str),
        ]);
        model.storage = Storage::Disk;
        let schema = json!({"models":[model],"operations":[{
            "name":"Lookup","returns":FieldSpec::raw("Lookup"),
            "lands":[{"model":"Note","root":"note"}]
        }]}).to_string();
        let options = OpenOptions { operations: vec![OperationDefinition { name: "Lookup".into(), document: DOCUMENT.into() }] };
        let ports = OpenPorts { endpoint: Some("https://graphql.test/graphql".into()), transport: Some(http.clone()), ..Default::default() };
        let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
        let database = OpenDatabase::new().open(config, schema, options, ports, None).await.unwrap();
        database.set_online(true).await.unwrap();
        assert_eq!(database.session_status().unwrap().phase, SessionStanding::None);
        let mut pending = tokio::spawn({
            let database = database.clone();
            async move { database.call(database.session_epoch(), "Lookup".into(), r#"{"id":"7"}"#.into()).await }
        });
        tokio::select! {
            early = &mut pending => panic!("read ended before the transport handoff: {early:?}"),
            entered = entered_rx => entered.unwrap(),
        }
        let handoff: Vec<_> = http.requests.lock().unwrap().iter().map(|sent| (sent.url.clone(), sent.method.clone(), serde_json::from_str::<Value>(&sent.body).unwrap())).collect();
        assert_eq!(handoff, [("https://graphql.test/graphql".to_string(), "POST".to_string(), json!({"operationName":"Lookup","variables":{"id":"7"},"query":DOCUMENT}))]);
        let names: Vec<String> = http.requests.lock().unwrap()[0].headers.keys().cloned().collect();
        assert!(names.iter().all(|name| matches!(name.to_ascii_lowercase().as_str(), "content-type" | "accept" | "user-agent")), "unexpected header names: {names:?}");
        database.session_reset().await.unwrap();
        let before = database.read_row(database.session_epoch(), "Note".into(), "7".into()).await;
        let marker = uuid::Uuid::new_v4().to_string();
        let delivered = release_tx.send(marker.clone()).is_ok();
        let result = pending.await.expect("read task failed");
        let row = database.read_row(database.session_epoch(), "Note".into(), "7".into()).await;
        database.close_database().await.unwrap();
        let requests = http.requests.lock().unwrap().len();

        assert!(matches!(before, Ok(None)), "record before the response: {before:?}");
        let result = result.map(|text| serde_json::from_str::<Value>(&text).unwrap());
        let row = row.map(|row| row.map(|row| (row.id, row.cells)));
        assert!(
            delivered
                && matches!(&result, Ok(value) if *value == json!({"id":"7","text":marker}))
                && matches!(&row, Ok(Some((id, cells))) if id == "7" && *cells == [Cell::Text { value: marker.clone() }])
                && requests == 1,
            "original response delivered: {delivered}; marker: {marker}; caller: {result:?}; committed: {row:?}; dispatches: {requests}"
        );
        assert_eq!(http.unexpected.load(Ordering::SeqCst), 0);
    }).await;
}
