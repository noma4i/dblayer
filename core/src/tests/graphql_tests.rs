use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::ffi::{ByteProgress, CableEvents, CableOutcome, Config, ConfigCode, DbError, HttpRequest, OpenDatabase, OpenOptions, OpenPorts, OperationDefinition, PutFile, PutTarget, RawFailure, RawOutcome, SessionStanding, Transport};
use crate::schema::FieldSpec;
use crate::test_wait::within;
use crate::transport::TransferIdentity;
use serde_json::{json, Value};

const DOCUMENT: &str = "query Lookup($id: ID!) { note(id: $id) { id text } }";

#[derive(Default)]
struct Endpoint { requests: Mutex<Vec<HttpRequest>>, unexpected: AtomicUsize }

#[async_trait::async_trait]
impl Transport for Endpoint {
    fn app_headers(&self) -> HashMap<String, String> { HashMap::new() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: HttpRequest) -> RawOutcome {
        self.requests.lock().unwrap().push(request);
        RawOutcome::response(200, r#"{"data":{"note":{"id":"7","text":"from server"}}}"#)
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

#[tokio::test(flavor = "multi_thread")]
async fn disabling_message_protection_never_permits_cleartext_http() {
    within(async {
        let http = Arc::new(Endpoint::default());
        let result = connect("http://graphql.test/graphql", http.clone()).await;
        if let Ok(database) = &result {
            database.close_database().await.unwrap();
        }
        assert!(http.requests.lock().unwrap().is_empty());
        assert_eq!(http.unexpected.load(Ordering::SeqCst), 0);
        assert!(matches!(result, Err(DbError::Config { code: ConfigCode::InvalidRequest, .. })), "expected cleartext refusal, got {:?}", result.map(|_| ()));
    }).await;
}
