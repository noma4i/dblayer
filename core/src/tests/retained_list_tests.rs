use std::sync::Arc;
use std::time::Duration;

use super::numbered_peer::Peer;
use super::public_nodes_tests::signed_ports;
use super::reactive_end_tests::bounded;
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{Cell, Config, Database, EndCause, OpenDatabase, OpenOptions, OpenPorts, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadValue, SessionStanding, TestClock};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};

/// The first result of a new list of `model` in the current epoch and, behind a terminal one, the next result.
async fn pulls(database: &Database, model: &str) -> (Result<Option<ReadValue>, String>, Option<Result<Option<ReadValue>, String>>) {
    let query = QuerySpec { model: model.into(),relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::List { query });
    let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await.expect("setup: list claim timed out");
    let ReadClaim::Claimed { reader } = claim else { panic!("setup: list was not claimed: {claim:?}") };
    let first = bounded("first pull", stream.pull(reader)).await;
    let next = match &first {
        Ok(Some(ReadValue::Ended { .. })) => Some(bounded("next pull", stream.pull(reader)).await),
        _ => None,
    };
    stream.release_reader(reader);
    (first, next)
}

/// The id, revision and cells of each row of a list result that is a snapshot without error.
fn rows(result: Result<Option<ReadValue>, String>) -> Vec<(String, impl PartialEq + std::fmt::Debug, Vec<Cell>)> {
    let Ok(Some(ReadValue::Snapshot { rows, state, .. })) = result else { panic!("the account list with verification ports gave {result:?}") };
    assert!(state.error.is_none(), "the account list with verification ports carried {:?}", state.error);
    rows.into_iter().map(|row| (row.id, row.revision, row.cells)).collect()
}

/// V838: a file that holds a verified login and a populated account list is reopened without verification ports. The
/// first result of the account list is a terminal `SessionEnded`, the epoch holds still and the list of an independent
/// device model is a valid empty snapshot. A later verified reopen shows the same account and row.
/// Not covered: process restart, each port alone, direct reads, other stream kinds, a handle that gains a login.
#[tokio::test(flavor = "multi_thread")]
async fn saved_login_without_verification_ports_cannot_authorize_an_account_list() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let models = [("AccountNote", Partition::Account), ("DeviceNote", Partition::Device)].map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            model.partition = Some(scope);
            model
        });
        let schema = serde_json::json!({ "models": models }).to_string();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("retained-list.sqlite").to_str().unwrap().to_owned();
        let (http, vault, clock) = (Arc::new(SignedPeer::new(peer)), Arc::new(Vault::default()), TestClock::new(1_000));
        let ports = || signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
        let open = |ports: OpenPorts| {
            let (config, schema, clock) = (Config { path: Some(path.clone()) }, schema.clone(), clock.clone());
            async move { OpenDatabase::new().open_with_clock(config, schema, ports, clock, OpenOptions::default(), None).await.expect("setup: open refused") }
        };

        let database = open(ports()).await;
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), serde_json::json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let written = database.create(database.session_epoch(), "AccountNote".into(), r#"{"text":"account held"}"#.into(), "{}".into()).await.expect("setup: account row refused");
        let id = written.optimistic_value.expect("setup: create returned no row").id;
        let stored = rows(pulls(&database, "AccountNote").await.0);
        assert!(stored.len() == 1 && stored[0].0 == id && stored[0].2 == [Cell::Text { value: "account held".into() }], "setup: the account list does not hold the written row: {stored:?}");
        let status = database.session_status().expect("setup: status refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the login is not active with an identity");
        let original = status.identity;
        database.close_database().await.expect("setup: signed close refused");
        drop(database);

        let database = open(OpenPorts::default()).await;
        let epoch = database.session_epoch();
        let without_ports = pulls(&database, "AccountNote").await;
        let device = pulls(&database, "DeviceNote").await;
        let epoch_after = database.session_epoch();
        database.close_database().await.expect("close without ports refused");
        drop(database);

        let database = open(ports()).await;
        let status = database.session_status().expect("control: restored status refused");
        assert!(status.phase == SessionStanding::Active && status.identity == original, "control: the original account is not restored");
        let restored = rows(pulls(&database, "AccountNote").await.0);
        database.close_database().await.expect("control: restored close refused");
        assert_eq!(restored, stored, "control: the persisted account row changed");
        assert_eq!(epoch_after, epoch, "control: the epoch moved across the pulls without verification ports");
        assert!(matches!(&device, (Ok(Some(ReadValue::Snapshot { rows, state, .. })), None) if rows.is_empty() && state.error.is_none()), "control: the device list without verification ports gave {device:?}; account list: {without_ports:?}");
        assert_eq!(without_ports, (Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded })), Some(Ok(None))), "(first, next) result of the account list without verification ports");
    }).await;
}
