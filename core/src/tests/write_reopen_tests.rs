use std::sync::Arc;

use super::numbered_peer::Peer;
use super::public_nodes_tests::signed_ports;
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{Cell, Config, Database, DbError, OpenDatabase, OpenOptions, OpenPorts, QuerySpec, SessionStanding, TestClock};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::value::ScalarKind;

/// V831: signed account data reopened without verification ports refuses an account read and an account create with
/// NoSession. After a verified reopen with the original ports the account read shows exactly the earlier id and cells.
/// Not covered: physical writes, hidden rows, process restart, each port alone, update, destroy, subject models, memory
/// storage, a concurrent session end, native wrappers.
#[tokio::test(flavor = "multi_thread")]
async fn account_create_without_verification_ports_is_refused_and_adds_no_visible_row() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("AccountNote", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        let mut declared = serde_json::to_value(model).unwrap();
        declared["partition"] = "account".into();
        let schema = serde_json::json!({"models": [declared]}).to_string();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("unverified-create.sqlite").to_str().unwrap().to_owned();
        let http = Arc::new(SignedPeer::new(peer));
        let vault = Arc::new(Vault::default());
        let clock = TestClock::new(1_000);
        let ports = || signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
        let open = |ports: OpenPorts| {
            let (config, schema, clock) = (Config { path: Some(path.clone()) }, schema.clone(), clock.clone());
            async move { OpenDatabase::new().open_with_clock(config, schema, ports, clock, OpenOptions::default(), None).await.expect("setup: open refused") }
        };
        let create = |database: Arc<Database>, text: &'static str| async move {
            database.create(database.session_epoch(), "AccountNote".into(), serde_json::json!({"text": text}).to_string(), "{}".into()).await
        };
        let contents = |database: Arc<Database>| async move {
            let every = QuerySpec { model: "AccountNote".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: Vec::new(), limit: None, offset: None, refresh_on_connect: false };
            database.read_query(database.session_epoch(), every).await
        };

        let database = open(ports()).await;
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), serde_json::json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let sentinel = create(database.clone(), "kept").await.expect("setup: the sentinel create refused").optimistic_value.expect("setup: create returned no row");
        let Ok(kept) = contents(database.clone()).await else { panic!("setup: the sentinel read refused") };
        let stored: Vec<_> = kept.into_iter().map(|row| (row.id, row.cells)).collect();
        assert_eq!(stored, vec![(sentinel.id, vec![Cell::Text { value: "kept".into() }])], "setup: the sentinel is not independently readable");
        let status = database.session_status().expect("setup: status refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the original session is not active with an identity");
        let original = status.identity;
        database.close_database().await.expect("setup: signed close refused");
        drop(database);

        let database = open(OpenPorts::default()).await;
        let status = database.session_status().expect("setup: status without ports refused");
        assert!(status.phase != SessionStanding::Active && status.identity.is_none(), "setup: an account is published without verification ports");
        // The same query that showed the sentinel must be refused with NoSession on this handle.
        assert!(matches!(contents(database.clone()).await, Err(DbError::NoSession { .. })), "setup: the account read without verification ports is not refused with NoSession");
        let created = create(database.clone(), "attempted").await;
        let attempted = match &created {
            Ok(receipt) => format!("a receipt, optimistic row: {}", receipt.optimistic_value.is_some()),
            Err(DbError::NoSession { .. }) => "NoSession".into(),
            Err(_) => "another error".into(),
        };
        database.close_database().await.expect("close without ports refused");
        drop(database);

        let database = open(ports()).await;
        let status = database.session_status().expect("restored status refused");
        let found = contents(database.clone()).await;
        database.close_database().await.expect("restored close refused");
        assert!(status.phase == SessionStanding::Active && status.identity == original, "the original session is not restored");
        let Ok(found) = found else { panic!("the restored account read was refused, storage is not observed; the create returned {attempted}") };
        let found: Vec<_> = found.into_iter().map(|row| (row.id, row.cells)).collect();
        assert_eq!(found, stored, "account rows changed by a create without verification ports, which returned {attempted}");
        assert!(matches!(created, Err(DbError::NoSession { .. })), "a create without verification ports: expected NoSession, got {attempted}");
    }).await;
}
