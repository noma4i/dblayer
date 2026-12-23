use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::ffi::{ByteProgress, CableEvents, CableOutcome, Cell, Config, Database, HttpRequest, OpenDatabase, OpenOptions, OpenPorts, OperationDefinition, PutFile, PutTarget, RawFailure, RawOutcome, SessionStanding, Transport};
use crate::schema::{Coverage, FieldSpec, ModelSpec, NodeRead, RelationSpec, RemoteShape, RemoteSpec, Storage};
use crate::test_wait::within;
use crate::transport::TransferIdentity;
use crate::value::ScalarKind;
use serde_json::{json, Value};

const DOCUMENT: &str = "query NoteNodes($ids: [ID!]!) { nodes(ids: $ids) { __typename ... on Note { id text rank } } }";
const ENDPOINT: &str = "https://graphql.test/graphql";
const CREDENTIAL_HEADERS: [&str; 3] = ["authorization", "proxy-authorization", "cookie"];

#[derive(Default)]
struct Notes { requests: Mutex<Vec<HttpRequest>>, unexpected: AtomicUsize }

#[async_trait::async_trait]
impl Transport for Notes {
    fn app_headers(&self) -> HashMap<String, String> { HashMap::new() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: HttpRequest) -> RawOutcome {
        self.requests.lock().unwrap().push(request.clone());
        let refused = RawOutcome::Failed { failure: RawFailure::deadline() };
        if request.url != ENDPOINT { return refused; }
        let Ok(body) = serde_json::from_str::<Value>(&request.body) else { return refused };
        let Some(ids) = body["variables"]["ids"].as_array() else { return refused };
        let nodes = ids.iter().map(|id| match id.as_str() {
            Some("1") => Some(json!({"__typename":"Note","id":"1","text":"alpha","rank":10})),
            Some("2") => Some(json!({"__typename":"Note","id":"2","text":"beta","rank":20})),
            _ => None,
        }).collect::<Option<Vec<_>>>();
        match nodes {
            Some(nodes) => RawOutcome::response(200, json!({"data":{"nodes":nodes}}).to_string()),
            None => refused,
        }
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

fn schema() -> String {
    let mut model = ModelSpec::new("Note", vec![
        FieldSpec::scalar("id", ScalarKind::Id),
        FieldSpec::scalar("text", ScalarKind::Str),
        FieldSpec::scalar("rank", ScalarKind::Int),
    ]);
    model.storage = Storage::Disk;
    let mut relation = RelationSpec::global("byIds");
    relation.node = Some(NodeRead::Many);
    relation.remote = Some(RemoteSpec {
        operation: "NoteNodes".into(),
        shape: RemoteShape::List { coverage: Coverage::Complete },
        stale_time: "1.hour".into(),
        empty_stale_time: None,
        selects_page_info: false,
        page_size: None,
        variables: BTreeMap::new(),
        root: None,
        total_from: None,
    });
    model.relations.push(relation);
    json!({"models":[model],"operations":[]}).to_string()
}

async fn open(owner: &OpenDatabase, path: String, http: Arc<Notes>) -> Arc<Database> {
    let options = OpenOptions { operations: vec![OperationDefinition { name: "NoteNodes".into(), document: DOCUMENT.into() }] };
    let ports = OpenPorts { endpoint: Some(ENDPOINT.into()), transport: Some(http), ..Default::default() };
    owner.open(Config { path: Some(path) }, schema(), options, ports, None).await.expect("database open refused")
}

#[tokio::test(flavor = "multi_thread")]
async fn anonymous_public_nodes_survive_offline_reopen() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.sqlite").to_str().unwrap().to_owned();
        let expected = [
            ("2".to_string(), vec![Cell::Text { value: "beta".into() }, Cell::Int { value: 20 }]),
            ("1".to_string(), vec![Cell::Text { value: "alpha".into() }, Cell::Int { value: 10 }]),
        ];
        let http = Arc::new(Notes::default());

        {
            let owner = OpenDatabase::new();
            let database = open(&owner, path.clone(), http.clone()).await;
            database.set_online(true).await.unwrap();
            let returned = database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), vec!["2".into(), "1".into()]).await;
            let status = database.session_status();
            database.close_database().await.unwrap();
            let returned = returned.unwrap_or_else(|error| panic!("first anonymous nodes read refused: {error:?}"));
            assert_eq!(returned.into_iter().map(|row| (row.id, row.cells)).collect::<Vec<_>>(), expected);
            assert_eq!(status.unwrap().phase, SessionStanding::None);
        }

        let offline_http = Arc::new(Notes::default());
        let owner = OpenDatabase::new();
        let reopened = open(&owner, path, offline_http.clone()).await;
        let offline = reopened.set_online(false).await;
        let epoch = reopened.session_epoch();
        let second = reopened.read_row(epoch, "Note".into(), "2".into()).await;
        let first = reopened.read_row(epoch, "Note".into(), "1".into()).await;
        reopened.close_database().await.unwrap();
        offline.expect("offline switch refused");

        let stored = [second, first].map(|row| row.expect("offline stored read refused").map(|row| (row.id, row.cells)));
        assert_eq!(stored, expected.map(Some));

        assert!(offline_http.requests.lock().unwrap().is_empty(), "reopened database used the network");
        assert_eq!(offline_http.unexpected.load(Ordering::SeqCst), 0);
        assert_eq!(http.unexpected.load(Ordering::SeqCst), 0);
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!((request.url.as_str(), request.method.as_str()), (ENDPOINT, "POST"));
        let content_types = request.headers.iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("content-type"))
            .map(|(_, value)| value.split(';').next().unwrap_or_default().trim().to_ascii_lowercase())
            .collect::<Vec<_>>();
        assert_eq!(content_types, ["application/json"]);
        let credentials = request.headers.keys()
            .filter(|name| CREDENTIAL_HEADERS.iter().any(|credential| name.eq_ignore_ascii_case(credential)))
            .collect::<Vec<_>>();
        assert!(credentials.is_empty(), "credential headers on an anonymous request: {credentials:?}");
        let body = serde_json::from_str::<Value>(&request.body).unwrap();
        assert_eq!((&body["operationName"], &body["query"]), (&json!("NoteNodes"), &json!(DOCUMENT)));
        let mut ids = body["variables"]["ids"].as_array().expect("ids variable missing").iter().map(|id| id.as_str()).collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, [Some("1"), Some("2")]);
    }).await;
}
