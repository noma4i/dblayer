use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::json;

use super::*;
use crate::schema::{FieldSpec, ModelSpec, NodeRead, RelationSpec, RemoteShape, VariableSource, NODE_PARAM};
use crate::test_wait::within;
use crate::transport::encrypted::tests::fake_server_tests::{decrypt_request, seal_response};
use crate::value::ScalarKind;

struct Server {
    state: Mutex<ServerState>,
    pause: Mutex<Option<Arc<Pause>>>,
    clock: Arc<TestClock>,
}

impl Default for Server {
    fn default() -> Self { Self { state: Mutex::default(), pause: Mutex::default(), clock: TestClock::new(1_000_000) } }
}

struct Pause {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    dropped: std::sync::atomic::AtomicBool,
}

struct PauseDropped(Arc<Pause>);
impl Drop for PauseDropped {
    fn drop(&mut self) {
        self.0.dropped.store(true, std::sync::atomic::Ordering::SeqCst);
        self.0.entered.notify_one();
    }
}

#[derive(Default)]
struct ServerState {
    account: String,
    signed: bool,
    challenge: Option<String>,
    forbidden: bool,
    rate_limited_registration: bool,
    refused_first_sign_in: usize,
    status: Option<u16>,
    hits: usize,
    calls: BTreeMap<String, usize>,
    violations: Vec<String>,
}

impl Server {
    fn hits(&self) -> usize { self.state.lock().unwrap().hits }
    fn fail_with(&self, status: Option<u16>) { self.state.lock().unwrap().status = status; }
    fn pause_next(&self) -> Arc<Pause> {
        let pause = Arc::new(Pause { entered: tokio::sync::Notify::new(), release: tokio::sync::Semaphore::new(0), dropped: false.into() });
        *self.pause.lock().unwrap() = Some(pause.clone());
        pause
    }
    fn calls(&self) -> BTreeMap<String, usize> { self.state.lock().unwrap().calls.clone() }
    fn forbid(&self, forbidden: bool) { self.state.lock().unwrap().forbidden = forbidden; }
    fn violations(&self) -> Vec<String> { self.state.lock().unwrap().violations.clone() }
}

#[async_trait]
impl FakeHttp for Server {
    async fn post(&self, path: String, body: String, _: crate::transport::NetworkPurpose) -> Result<EncryptedReply, DbError> {
        let request = decrypt_request(&body).unwrap();
        let answer = {
            let mut state = self.state.lock().unwrap();
            if state.forbidden {
                state.violations.push(format!("{path} {}", request["body"]["operationName"]));
                return Ok(EncryptedReply { status: 400, body: String::new() });
            }
            state.hits += 1;
            if let Some(status) = state.status {
                return Ok(EncryptedReply { status, body: String::new() });
            }
            if state.rate_limited_registration {
                let credential = request["credential"].as_str().unwrap().to_string();
                match path.as_str() {
                    "/api/auth/start" => {
                        assert_eq!(request["sequence"], 1);
                        state.challenge = Some(credential);
                        json!({"sent":true})
                    },
                    "/api/auth/otp" => {
                        assert_eq!((request["sequence"].as_i64(), state.challenge.as_deref()), (Some(2), Some(credential.as_str())));
                        json!({"error":"RATE_LIMITED","retryAfter":30})
                    },
                    "/api/auth/login_link" => {
                        assert_eq!((request["sequence"].as_i64(), state.challenge.as_deref()), (Some(3), Some(credential.as_str())));
                        state.account = "confirmed".into();
                        state.signed = true;
                        json!({"sessionId":state.account})
                    },
                    other => panic!("unexpected path {other}"),
                }
            } else if path.ends_with("logout") {
                state.signed = false;
                json!({"revoked":true})
            } else if path == "/api/auth/otp" {
                if let Some(credential) = request["credential"].as_str() {
                    assert_eq!(request["sequence"], 1);
                    state.challenge = Some(credential.to_string());
                }
                json!({"sent":true})
            } else if path == "/api/auth/confirm" && state.challenge.is_some() {
                assert_eq!(request["credential"].as_str(), state.challenge.as_deref());
                assert_eq!(request["sequence"], 2);
                state.account = "confirmed".into();
                state.signed = true;
                json!({"sessionId":state.account})
            } else if path == "/api/auth/login_link" && state.refused_first_sign_in > 0 {
                state.refused_first_sign_in -= 1;
                json!({"error":"RATE_LIMITED","retryAfter":30})
            } else if path == "/api/auth/login_link" {
                state.account = request["body"]["account"].as_str().unwrap().into();
                state.signed = true;
                json!({"sessionId":state.account})
            } else if !state.signed {
                json!({"error":"UNAUTHENTICATED"})
            } else {
                let operation = request["body"]["operationName"].as_str().unwrap();
                *state.calls.entry(operation.into()).or_default() += 1;
                let row = json!({"__typename":"User","id":"user","name":state.account});
                match operation {
                    "SessionProfile" => json!({"data":{"sessionProfile":{"id":state.account}}}),
                    "UserNode" => json!({"data":{"node":row}}),
                    "MyProfile" => json!({"data":{"me":row}}),
                    "Users" => json!({"data":{"users":[row]}}),
                    "PagedUsers" => {
                        let after = request["body"]["variables"]["after"].as_str();
                        let suffix = if after.is_some() { "tail" } else { "head" };
                        json!({"data":{"pagedUsers":{"nodes":[{"id":format!("{}-{suffix}", state.account),"name":state.account}],"pageInfo":{"hasNextPage":true,"endCursor":"next"}}}})
                    },
                    _ => panic!("unexpected operation {operation}"),
                }
            }
        };
        let pause = self.pause.lock().unwrap().take();
        if let Some(pause) = pause {
            let _dropped = PauseDropped(pause.clone());
            pause.entered.notify_one();
            pause.release.acquire().await.unwrap().forget();
        }
        let sequence = if request["body"]["operationName"] == "RecordEvent" && answer["error"] == "UNAUTHENTICATED" || answer["error"] == "RATE_LIMITED" && request["sequence"] == 1 { None } else { request["sequence"].as_i64() };
        Ok(EncryptedReply { status: 200, body: seal_response(&request, sequence, answer) })
    }
}

pub(in super::super) use super::tape::Rows;

pub(in super::super) fn models() -> String {
    let mut user = ModelSpec::new("User", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("name", ScalarKind::Str)]);
    for (name, operation, shape) in [("profile", "MyProfile", RemoteShape::Single), ("all", "Users", RemoteShape::List { coverage: crate::schema::Coverage::Complete })] {
        let mut relation = super::load_tests::relation(name, "5.minutes");
        let remote = relation.remote.as_mut().unwrap();
        remote.operation = operation.into();
        remote.shape = shape;
        user.relations.push(relation);
    }
    let mut node = RelationSpec::new("node", &[]);
    node.text_params = vec![NODE_PARAM.into()];
    node.node = Some(NodeRead::One);
    let mut remote = user.relations[0].remote.clone().unwrap();
    remote.operation = "UserNode".into();
    remote.variables.insert("id".into(), VariableSource::Param { name: NODE_PARAM.into() });
    node.remote = Some(remote);
    user.relations.push(node);
    serde_json::to_string(&vec![user]).unwrap()
}

async fn open(server: Arc<Server>) -> Arc<Database> { open_models(server, models()).await }

async fn open_models(server: Arc<Server>, model_text: String) -> Arc<Database> {
    let mut encrypted = crate::transport::encrypted::tests::protocol_tests::config();
    encrypted.endpoints.session_operations.insert("login_link".into(), EncryptedSessionOperation { path: "/api/auth/login_link".into(), class: crate::transport::EncryptedOperationClass::Authenticated });
    encrypted.endpoints.session_operations.insert("otp".into(), EncryptedSessionOperation { path: "/api/auth/otp".into(), class: crate::transport::EncryptedOperationClass::Sessionless });
    let database = OpenDatabase::new().open_with_clock(Config { path: None }, crate::ffi::specs(model_text), crate::ffi::OpenPorts { partial_operations: true, transport: Some(Arc::new(super::encrypted_tests::SubscriptionsOnly)), encrypted: Some(encrypted), credentials: Some(Arc::new(super::session_guards_tests::WatchedHeld::default())), http: Some(server.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }, server.clock.clone(), crate::ffi::OpenOptions::default(), None).await.unwrap();
    database.register_operations(json!([
        {"name":"MyProfile","document":"query MyProfile { me { id name } }"},
        {"name":"UserNode","document":"query UserNode($id: ID!) { node(id: $id) { ... on User { id name } } }"},
        {"name":"Users","document":"query Users { users { id name } }"},
        {"name":"PagedUsers","document":"query PagedUsers($after: String) { pagedUsers(after: $after) { nodes { id name } pageInfo { hasNextPage endCursor } } }","rootPath":"pagedUsers"},
        {"name":"SessionProfile","document":"query SessionProfile { sessionProfile { id } }"}
    ]).to_string()).await.unwrap();
    database.set_online(true).await.unwrap();
    database
}

async fn sign_in(database: &Database, account: &str) {
    within(database.session_call("login_link".into(), json!({"account":account}).to_string())).await.unwrap();
    within(database.run(database.session_epoch(), "SessionProfile".into(), "{}".into())).await.unwrap();
    within(database.refresh(database.session_epoch(), "User".into(), Some("profile".into()), "{}".into())).await.unwrap();
}

async fn pending_registration(interrupt_challenge: bool) -> (tempfile::TempDir, Arc<Server>, Arc<Database>) {
    use crate::ffi::SessionStanding;
    use crate::transport::EncryptedOperationClass;

    let server = Arc::new(Server::default());
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("registration.sqlite").to_string_lossy().into_owned();
    let credentials = Arc::new(super::session_guards_tests::WatchedHeld::default());
    let mut config = crate::transport::encrypted::tests::protocol_tests::config();
    config.endpoints.session_operations.insert("otp".into(), EncryptedSessionOperation { path: "/api/auth/otp".into(), class: EncryptedOperationClass::AuthenticationChallenge });
    config.endpoints.session_operations.get_mut("confirm").unwrap().class = EncryptedOperationClass::AuthenticationConfirmation;
    let specs = json!({"models": serde_json::from_str::<serde_json::Value>(&models()).unwrap(), "operations": [{"name": "RecordEvent", "returns": FieldSpec::raw("RecordEvent")}]});
    let open = || async {
        let database = within(OpenDatabase::new().open_with_clock(Config { path: Some(path.clone()) }, specs.to_string(), crate::ffi::OpenPorts { partial_operations: true, transport: Some(Arc::new(super::encrypted_tests::SubscriptionsOnly)), encrypted: Some(config.clone()), credentials: Some(credentials.clone()), http: Some(server.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }, server.clock.clone(), crate::ffi::OpenOptions::default(), None)).await.unwrap();
        database.register_operations(json!([
            {"name":"MyProfile","document":"query MyProfile { me { id name } }"},
            {"name":"RecordEvent","document":"mutation RecordEvent { recordEvent { id } }"},
        ]).to_string()).await.unwrap();
        database.set_online(true).await.unwrap();
        database
    };
    let database = open().await;
    if interrupt_challenge {
        let pause = interrupt_auth(&database, &server, "otp").await;
        pause.release.add_permits(1);
        within(crate::ffi::settled(&database)).await.unwrap();
    } else {
        within(database.session_call("otp".into(), "{}".into())).await.unwrap();
    }
    let pending = database.session_status().unwrap();
    assert_eq!(pending.phase, SessionStanding::PendingAuthentication);
    assert!(pending.identity.is_some());
    within(database.close_database()).await.unwrap();
    drop(database);

    let database = open().await;
    let restored = database.session_status().unwrap();
    assert_eq!((restored.phase, restored.identity), (pending.phase, pending.identity));
    (directory, server, database)
}

async fn interrupt_auth(database: &Arc<Database>, server: &Server, operation: &'static str) -> Arc<Pause> {
    let pause = server.pause_next();
    let caller = database.clone();
    let waiting = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move {
        caller.session_call(operation.into(), "{}".into()).await
    }));
    within(pause.entered.notified()).await;
    waiting.abort();
    assert!(within(waiting).await.unwrap_err().is_cancelled());
    within(crate::ffi::owners_drained(database)).await.unwrap();
    pause
}

/// D-479: a rate limited challenge does not hold the confirmation of the same registration.
#[tokio::test(flavor = "multi_thread")]
async fn registration_rate_limit_allows_confirmation() {
    use crate::ffi::{SessionCode, SessionStanding};
    use crate::transport::EncryptedOperationClass;

    let server = Arc::new(Server::default());
    server.state.lock().unwrap().rate_limited_registration = true;
    let mut config = crate::transport::encrypted::tests::protocol_tests::config();
    for (name, path, class) in [("start", "/api/auth/start", EncryptedOperationClass::AuthenticationChallenge), ("otp", "/api/auth/otp", EncryptedOperationClass::AuthenticationChallenge), ("login_link", "/api/auth/login_link", EncryptedOperationClass::AuthenticationConfirmation)] {
        config.endpoints.session_operations.insert(name.into(), EncryptedSessionOperation { path: path.into(), class });
    }
    let ports = crate::ffi::OpenPorts { partial_operations: true, transport: Some(Arc::new(super::encrypted_tests::SubscriptionsOnly)), encrypted: Some(config), credentials: Some(Arc::new(super::session_guards_tests::WatchedHeld::default())), http: Some(server.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
    let database = within(OpenDatabase::new().open_with_clock(Config { path: None }, crate::ffi::specs(models()), ports, server.clock.clone(), crate::ffi::OpenOptions::default(), None)).await.unwrap();
    database.set_online(true).await.unwrap();
    within(database.session_call("start".into(), "{}".into())).await.unwrap();
    let refused = within(database.session_call("otp".into(), "{}".into())).await;
    assert!(matches!(refused, Err(DbError::Session { code: SessionCode::RateLimited, .. })), "typed refusal: {refused:?}");
    assert_eq!(database.session_status().unwrap().phase, SessionStanding::PendingAuthentication);
    let before = server.hits();
    let caller = database.clone();
    let login = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { caller.session_call("login_link".into(), "{}".into()).await }));
    within(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!(server.hits(), before + 1, "the confirmation waited for the pause of the challenge");
    assert_eq!(database.session_status().unwrap().phase, SessionStanding::Active);
    within(login).await.unwrap().unwrap();
    within(database.close_database()).await.unwrap();
}

/// D-479: a first sign-in refused before its sequence is consumed holds the next sign-in until `retryAfter`.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limit_unconsumed_first_sign_in_holds_the_next_sign_in() {
    use crate::ffi::SessionCode;

    let server = Arc::new(Server::default());
    server.state.lock().unwrap().refused_first_sign_in = 1;
    let database = open(server.clone()).await;
    let refused = within(database.session_call("login_link".into(), json!({"account":"A"}).to_string())).await;
    assert!(matches!(refused, Err(DbError::Session { code: SessionCode::RateLimited, .. })), "typed refusal: {refused:?}");
    let before = server.hits();
    let caller = database.clone();
    let login = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { caller.session_call("login_link".into(), json!({"account":"B"}).to_string()).await }));
    within(crate::ffi::settled(&database)).await.unwrap();
    server.clock.advance(29_999);
    within(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!(server.hits(), before, "the sign-in left before the pause ended");
    server.clock.advance(1);
    let answer = within(login).await.unwrap().unwrap();
    assert_eq!(serde_json::from_str::<serde_json::Value>(&answer).unwrap(), json!({"sessionId":"B"}), "the answer of the requested account");
    assert_eq!(database.session_status().unwrap().phase, crate::ffi::SessionStanding::Active);
    assert_eq!(server.hits(), before + 1, "the sign-in left once after the pause");
    within(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn registration_recovers_confirmation_after_caller_leaves() {
    let (_directory, server, database) = pending_registration(false).await;
    let before = server.hits();
    let pause = interrupt_auth(&database, &server, "confirm").await;
    pause.release.add_permits(1);
    within(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!(database.session_status().unwrap().phase, crate::ffi::SessionStanding::Active);
    assert_eq!(server.hits(), before + 1);
    let result = within(database.interrupted_session_answer()).await.unwrap();
    assert_eq!(result.as_deref(), Some(r#"{"sessionId":"confirmed"}"#));
    assert_eq!(within(database.interrupted_session_answer()).await.unwrap(), None);
    within(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn registration_waits_for_the_original_confirmation() {
    let (_directory, server, database) = pending_registration(true).await;
    let before = server.hits();
    let pause = interrupt_auth(&database, &server, "confirm").await;
    let recover = || async {
        let idle = database.life.waiting_calls();
        let reader = database.clone();
        let answer = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move {
            reader.interrupted_session_answer().await
        }));
        crate::test_wait::settled(&database, "recovery admitted", || answer.is_finished() || database.life.waiting_calls() > idle).await;
        within(crate::ffi::owners_drained(&database)).await.unwrap();
        assert!(!answer.is_finished());
        answer
    };
    let departed = recover().await;
    departed.abort();
    assert!(within(departed).await.unwrap_err().is_cancelled());
    within(crate::ffi::owners_drained(&database)).await.unwrap();
    let answer = recover().await;
    pause.release.add_permits(1);
    let result = within(answer).await.unwrap().unwrap();
    assert_eq!(result.as_deref(), Some(r#"{"sessionId":"confirmed"}"#));
    assert_eq!(database.session_status().unwrap().phase, crate::ffi::SessionStanding::Active);
    assert_eq!(server.hits(), before + 1);
    assert_eq!(within(database.interrupted_session_answer()).await.unwrap(), None);
    within(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn registration_keeps_the_pending_credential_until_confirmation() {
    use crate::ffi::{SessionRefusalReason, SessionStanding};
    let (_directory, server, database) = pending_registration(false).await;
    let restored = database.session_status().unwrap();
    let refusals = database.session_refusals().unwrap();
    let event = database.call(restored.epoch, "RecordEvent".into(), "{}".into());
    assert!(matches!(within(event).await, Err(DbError::Unauthorized { .. })));
    let read = || database.refresh(restored.epoch, "User".into(), Some("profile".into()), "{}".into());
    assert!(matches!(within(read()).await, Err(DbError::Unauthorized { .. })));
    database.set_online(false).await.unwrap();
    let before = server.hits();
    let idle = database.life.waiting_calls();
    let caller = database.clone();
    let waiting = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move {
        caller.session_call("confirm".into(), "{}".into()).await
    }));
    crate::test_wait::settled(&database, "confirmation admitted offline", || database.life.waiting_calls() > idle).await;
    within(crate::ffi::owners_drained(&database)).await.unwrap();
    waiting.abort();
    assert!(within(waiting).await.unwrap_err().is_cancelled());
    within(crate::ffi::owners_drained(&database)).await.unwrap();
    database.set_online(true).await.unwrap();
    within(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!(server.hits(), before, "a cancelled confirmation reached the server on reconnect");
    assert_eq!(within(database.interrupted_session_answer()).await.unwrap(), None);
    assert_eq!(database.session_status().unwrap().phase, SessionStanding::PendingAuthentication);
    within(database.session_call("confirm".into(), "{}".into())).await.unwrap();
    let confirmed = database.session_status().unwrap();
    assert_eq!((confirmed.phase, confirmed.identity, confirmed.epoch), (SessionStanding::Active, restored.identity, restored.epoch));
    server.fail_with(Some(401));
    server.clock.advance(1_000);
    assert!(matches!(within(read()).await, Err(DbError::Unauthorized { .. })));
    let refusal = within(refusals.next()).await.unwrap();
    assert_eq!((refusal.epoch, refusal.reason), (confirmed.epoch, SessionRefusalReason::Http401));
    within(database.close_database()).await.unwrap();
}

pub(in super::super) fn named(row: &WireRow, name: &str) -> bool { row.cells.contains(&super::wire::Cell::Text { value: name.into() }) }

#[tokio::test(flavor = "multi_thread")]
async fn session_reset_and_close_reject_answers_started_before_the_transition() {
    for (session_call, end) in [(false, "session_reset"), (false, "close"), (true, "session_reset"), (false, "logout")] {
        let close = end == "close";
        let server = Arc::new(Server::default());
        let database = open(server.clone()).await;
        sign_in(&database, "A").await;
        let pause = Arc::new(Pause { entered: tokio::sync::Notify::new(), release: tokio::sync::Semaphore::new(0), dropped: false.into() });
        server.clock.advance(1_000);
        *server.pause.lock().unwrap() = Some(pause.clone());
        let caller = database.clone();
        let work = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move {
            if session_call {
                caller.session_call("login_link".into(), json!({"account":"late"}).to_string()).await.map(|_| ())
            } else {
                caller.refresh(caller.session_epoch(), "User".into(), Some("profile".into()), "{}".into()).await.map(|_| ())
            }
        }));
        within(pause.entered.notified()).await;
        match end {
            "close" => database.close_now(),
            "logout" => within(database.session_reset()).await.unwrap(),
            _ => database.session_reset().await.unwrap(),
        }
        pause.release.add_permits(1);
        let ended = within(work).await.unwrap();
        let accepted = match (session_call, end == "close") {
            (_, true) => matches!(ended, Err(DbError::Closed { .. })),
            (true, false) => matches!(ended, Err(DbError::NoSession { .. })),
            (false, false) => matches!(ended, Err(DbError::NoSession { .. })),
        };
        assert!(accepted, "old response was accepted (D-263: close = Closed, session end of a load = NoSession, session_call = NoSession, D-279): session_call={session_call}, end={end}: {ended:?}");
        if !close {
            if end == "session_reset" { assert!(database.signed_in_digest().is_none()); }
            server.forbid(true);
            within(crate::ffi::settled(&database)).await.unwrap();
            assert!(server.violations().is_empty(), "{end}: {:?}", server.violations());
            database.close_now();
        }
    }
}

async fn end_it(database: &Database, end: &str) {
    match end {
        "close" => database.close_now(),
        _ => database.session_reset().await.unwrap(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_waiting_in_a_retry_or_a_queue_ends_with_the_session_reset_and_the_close() {
    for end in ["session_reset", "close"] {
        let server = Arc::new(Server::default());
        let database = open(server.clone()).await;
        sign_in(&database, "A").await;
        server.fail_with(Some(500));
        let hits = server.hits();
        let caller = database.clone();
        let retrying = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { caller.session_call("login_link".into(), json!({"account":"late"}).to_string()).await.map(|_| ()) }));
        crate::test_wait::settled(&database, "the request failed and the call waits for its retry", || server.hits() > hits).await;
        end_it(&database, end).await;
        let ended = within(retrying).await.unwrap();
        let expected_close = end == "close";
        assert!(if expected_close { matches!(ended, Err(DbError::Closed { .. })) } else { matches!(ended, Err(DbError::NoSession { .. })) }, "{end}: a call in a retry wait outlived the transition: {ended:?}");
        database.close_now();
    }
    let server = Arc::new(Server::default());
    let database = open(server.clone()).await;
    sign_in(&database, "A").await;
    let pause = server.pause_next();
    let idle = database.life.waiting_calls();
    let (first, second) = (database.clone(), database.clone());
    let running = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { first.session_call("login_link".into(), json!({"account":"first"}).to_string()).await.map(|_| ()) }));
    within(pause.entered.notified()).await;
    let queued = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { second.session_call("login_link".into(), json!({"account":"queued"}).to_string()).await.map(|_| ()) }));
    crate::test_wait::settled(&database, "both calls wait for their outcomes", || database.life.waiting_calls() >= idle + 2).await;
    let life = database.life_handle();
    tokio::task::spawn_blocking(move || life.barrier()).await.unwrap();
    database.session_reset().await.unwrap();
    let (running, queued) = (within(running).await.unwrap(), within(queued).await.unwrap());
    assert!(matches!(running, Err(DbError::NoSession { .. })), "D-279: the call in flight ends with the session: {running:?}");
    assert!(matches!(queued, Err(DbError::NoSession { .. })), "a call queued behind another one ran after the session reset: {queued:?}");
    assert!(database.signed_in_digest().is_none());
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_confirmed_logout_that_reaches_the_commit_after_the_close_clears_nothing() {
    let server = Arc::new(Server::default());
    let database = open(server.clone()).await;
    sign_in(&database, "A").await;
    let pause = server.pause_next();
    let caller = database.clone();
    let work = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { caller.session_call("logout".into(), "{}".into()).await.map(|_| ()) }));
    within(pause.entered.notified()).await;
    database.close_now();
    pause.release.add_permits(1);
    let ended = within(work).await.unwrap();
    assert!(matches!(ended, Err(DbError::Closed { .. })), "the revoked answer of the closed database was accepted: {ended:?}");
    assert!(database.signed_in_digest().is_some(), "the answer cleared the session after the database closed");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_after_a_reset_does_not_join_the_flight_of_the_old_generation() {
    let server = Arc::new(Server::default());
    let database = open(server.clone()).await;
    sign_in(&database, "A").await;
    let pause = server.pause_next();
    let first = database.clone();
    let epoch = first.session_epoch();
    let old = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { first.refresh(epoch, "User".into(), Some("all".into()), "{}".into()).await }));
    within(pause.entered.notified()).await;
    let before = server.calls()["Users"];
    within(database.session_reset()).await.unwrap();
    sign_in(&database, "B").await;
    within(database.refresh(database.session_epoch(), "User".into(), Some("all".into()), "{}".into())).await.unwrap();
    assert_eq!(server.calls()["Users"], before + 1, "the refresh after the reset waited for the old request");
    let old = within(old).await.unwrap();
    assert!(matches!(old, Err(DbError::NoSession { .. })), "the refresh of the old data waited for its request after the reset (D-263: a session end is NoSession): {old:?}");
    pause.release.add_permits(1);
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_ends_every_explicit_call_waiting_on_the_old_flight_without_its_request() {
    let server = Arc::new(Server::default());
    let database = open(server.clone()).await;
    sign_in(&database, "A").await;
    let pause = server.pause_next();
    let first = database.clone();
    let epoch = first.session_epoch();
    let owner = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { first.refresh(epoch, "User".into(), Some("all".into()), "{}".into()).await }));
    within(pause.entered.notified()).await;
    let second = database.clone();
    let epoch = second.session_epoch();
    let waiting = database.life.waiting_calls();
    let joined = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move { second.load(epoch, "User".into(), "all".into(), "{}".into()).await }));
    crate::test_wait::settled(&database, "the load joined the flight", || database.life.waiting_calls() > waiting).await;
    within(database.session_reset()).await.unwrap();
    let (owner, joined) = (within(owner).await.unwrap(), within(joined).await.unwrap());
    assert!(matches!(owner, Err(DbError::NoSession { .. })), "the owner of the old flight waited for its request (D-263): {owner:?}");
    assert!(matches!(joined, Err(DbError::NoSession { .. })), "a call joined to the old flight waited for its request (D-263): {joined:?}");
    pause.release.add_permits(1);
    database.close_now();
}


#[tokio::test(flavor = "multi_thread")]
async fn window_old_page_cancelled_before_new_session_window() {
    use crate::schema::{Coverage, PageDirection};
    let mut specs: Vec<ModelSpec> = serde_json::from_str(&models()).unwrap();
    let user = specs.iter_mut().find(|model| model.key.as_str() == "User").unwrap();
    let relation = user.relations.iter_mut().find(|relation| relation.name == "all").unwrap();
    let remote = relation.remote.as_mut().unwrap();
    remote.operation = "PagedUsers".into();
    remote.shape = RemoteShape::Connection { direction: PageDirection::Forward, coverage: Coverage::Page, max_pages: None, cursor: None };
    remote.selects_page_info = true;
    let server = Arc::new(Server::default());
    let database = open_models(server.clone(), serde_json::to_string(&specs).unwrap()).await;
    sign_in(&database, "A").await;
    let old_epoch = database.session_epoch();
    within(database.load(old_epoch, "User".into(), "all".into(), "{}".into())).await.unwrap();
    let model = database.db.spec("User").unwrap();
    let relation = model.relations.iter().find(|relation| relation.name == "all").unwrap();
    let (_, key) = crate::store::window_identity(&model, "User", "all", relation.remote.as_ref().unwrap(), &Default::default()).unwrap();
    let pause = server.pause_next();
    let caller = database.clone();
    let old_page = tokio::spawn(crate::runtime::counted(Some(database.life.launch()), async move {
        caller.load_more(old_epoch, "User".into(), Some("all".into()), "{}".into()).await
    }));
    within(pause.entered.notified()).await;
    let old_issued = database.db.window(&key).unwrap().unwrap().issued;
    within(database.session_reset()).await.unwrap();
    crate::test_wait::signalled(&pause.entered, "the old page transport is cancelled", || pause.dropped.load(std::sync::atomic::Ordering::SeqCst)).await;
    sign_in(&database, "B").await;
    let new_epoch = database.session_epoch();
    assert_ne!(old_epoch, new_epoch);
    within(database.load(new_epoch, "User".into(), "all".into(), "{}".into())).await.unwrap();
    let new_issued = database.db.window(&key).unwrap().unwrap().issued;
    let query = crate::ffi::QuerySpec::json(r#"{"model":"User","relation":"all","params":{}}"#);
    let before = within(database.read_query(new_epoch, query.clone())).await.unwrap();
    assert_eq!(before.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(), ["B-head"]);
    pause.release.add_permits(1);
    let outcome = within(old_page).await.unwrap();
    assert!(outcome.is_err(), "old request survived the epoch: {outcome:?}");
    within(crate::ffi::settled(&database)).await.unwrap();
    let after = within(database.read_query(new_epoch, query)).await.unwrap();
    assert_eq!(after.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(), ["B-head"], "old issued={old_issued}, new issued={new_issued}");
    database.close_now();
}
