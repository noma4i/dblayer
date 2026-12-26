use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::numbered_peer::Peer;
use super::public_nodes_tests::signed_ports;
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{Cell, Config, ConfigCode, DbError, OpenDatabase, OpenOptions, OpenPorts, QuerySpec, SessionStanding, TestClock};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::ScalarKind;

/// V834: under an added nullable field the original identity keeps public visibility of its account row: ID, revision, text
/// and a null new field. Without verification ports neither account read shows it. One opener in one process.
/// Not covered: physical conversion or stored bytes, ownership, restart, scope change, released formats, another account.
#[tokio::test(flavor = "multi_thread")]
async fn signed_account_row_survives_a_nullable_addition_and_stays_hidden_without_ports() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let schema = |added: bool| {
            let mut fields = vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)];
            if added { fields.push(FieldSpec::scalar("subtitle", ScalarKind::Str).nullable()); }
            let mut model = ModelSpec::new("Note", fields);
            model.storage = Storage::Local;
            model.partition = Some(Partition::Account);
            serde_json::json!({"models": [model]}).to_string()
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("signed.sqlite").to_str().unwrap().to_owned();
        let (http, vault) = (Arc::new(SignedPeer::new(peer)), Arc::new(Vault::default()));
        let (clock, owner) = (TestClock::new(1_000), OpenDatabase::new());
        let ports = || signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
        let open = |added: bool, ports: OpenPorts| owner.open_with_clock(Config { path: Some(path.clone()) }, schema(added), ports, clock.clone(), OpenOptions::default(), None);
        let every = || QuerySpec { model: "Note".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: Vec::new(), limit: None, offset: None, refresh_on_connect: false };

        let source = open(false, ports()).await.expect("setup: signed open refused");
        source.set_online(true).await.expect("setup: online switch refused");
        source.session_call("signIn".into(), serde_json::json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let status = source.session_status().expect("setup: status refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the login gave no verified access");
        let identity = status.identity;
        let written = source.create(source.session_epoch(), "Note".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: local row refused");
        let id = written.optimistic_value.expect("setup: create returned no row").id;
        source.close_database().await.expect("setup: source close refused");
        // The peer counts every send, cable open and upload. The sign-in proves that the counter moves.
        let attempts = http.attempts.load(Ordering::SeqCst);
        assert!(attempts > 0, "setup: the transport counter saw no sign-in");

        // Each call opens and closes its own handle, offline. It returns the row revision, which the query must repeat.
        let verified = async |stage: &str, added: bool| {
            let database = match open(added, ports()).await {
                Ok(database) => database,
                Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => panic!("{stage}: the entire file is refused"),
                Err(error) => panic!("{stage}: open failed: {error:?}"),
            };
            database.set_online(false).await.expect("offline switch refused");
            let status = database.session_status().expect("status refused");
            let single = database.read_row(database.session_epoch(), "Note".into(), id.clone()).await;
            let listed = database.read_query(database.session_epoch(), every()).await;
            database.close_database().await.expect("close refused");
            assert!(status.phase == SessionStanding::Active && status.identity == identity, "{stage}: the original identity is not active");
            let row = single.unwrap_or_else(|error| panic!("{stage}: typed row refusal: {error:?}")).unwrap_or_else(|| panic!("{stage}: the row is absent"));
            let listed = listed.unwrap_or_else(|error| panic!("{stage}: typed query refusal: {error:?}"));
            let cells: Vec<Cell> = std::iter::once(Cell::Text { value: "held".into() }).chain(added.then_some(Cell::Null)).collect();
            assert_eq!((&row.id, &row.cells), (&id, &cells), "{stage}: single read");
            let listed: Vec<_> = listed.into_iter().map(|row| (row.id, row.cells, row.revision)).collect();
            assert_eq!(listed, vec![(id.clone(), cells, row.revision)], "{stage}: account query");
            row.revision
        };
        let revision = verified("unchanged reopen", false).await;
        assert_eq!(verified("conversion", true).await, revision, "conversion: the row revision changed");
        assert_eq!(verified("converted reopen", true).await, revision, "converted reopen: the row revision changed");

        let database = open(true, OpenPorts::default()).await.expect("without ports: the entire file is refused");
        let single = database.read_row(database.session_epoch(), "Note".into(), id.clone()).await;
        let listed = database.read_query(database.session_epoch(), every()).await;
        database.close_database().await.expect("close without ports refused");
        // Categories only: neither a row nor an error payload is printed.
        let single = match single {
            Ok(Some(_)) => "disclosure",
            Ok(None) => "successful miss",
            Err(DbError::NoSession { .. }) => "NoSession",
            Err(_) => "other error",
        };
        let listed = match listed {
            Ok(rows) if rows.is_empty() => "successful miss",
            Ok(_) => "disclosure",
            Err(DbError::NoSession { .. }) => "NoSession",
            Err(_) => "other error",
        };
        assert_eq!((single, listed), ("NoSession", "NoSession"), "without ports: (single read, account query)");

        assert_eq!(verified("ports restored", true).await, revision, "ports restored: the row revision changed");
        assert_eq!(http.attempts.load(Ordering::SeqCst), attempts, "a ported offline reopen reached the transport");
    }).await;
}
