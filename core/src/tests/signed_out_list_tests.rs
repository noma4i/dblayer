use std::time::Duration;

use super::reactive_end_tests::{bounded, contents};
use crate::ffi::{Cell, Config, Database, EndCause, OpenDatabase, OpenOptions, OpenPorts, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadValue};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};

/// The first pull and the next one of a new list of `model` in the current epoch.
async fn pulls(database: &Database, model: &str) -> (Result<Option<ReadValue>, String>, Result<Option<ReadValue>, String>) {
    let query = QuerySpec { model: model.into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::List { query });
    let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await.expect("setup: list claim timed out");
    let ReadClaim::Claimed { reader } = claim else { panic!("setup: list was not claimed: {claim:?}") };
    let first = bounded("first pull", stream.pull(reader)).await;
    // A live list has no second value to give, so only a first terminal is followed by another pull.
    let next = match &first {
        Ok(Some(ReadValue::Ended { .. })) => bounded("next pull", stream.pull(reader)).await,
        _ => Err("next pull skipped: the first pull timed out, gave no value or gave a value that is not terminal".to_owned()),
    };
    stream.release_reader(reader);
    (first, next)
}

/// V836: on a fresh database opened without a login or session ports, the first subscriber of a declared local account
/// list gets `SessionEnded` as its first terminal and exhaustion as its next result. In the same position on another fresh
/// database, before any write, the device list is a valid empty snapshot. Populated, it shows its row on the first handle.
/// Not covered: immediacy, counts, keyed reads, event models, a reset, a login, signed ports, closing, undeclared models.
#[tokio::test(flavor = "multi_thread")]
async fn account_list_without_login_or_session_ports_is_only_a_session_ended_terminal() {
    within(async {
        let models = [("AccountNote", Partition::Account), ("DeviceNote", Partition::Device)].map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            model.partition = Some(scope);
            model
        });
        let schema = serde_json::json!({ "models": models }).to_string();
        let directory = tempfile::tempdir().unwrap();
        let open = |name: &str| {
            let (config, declared) = (Config { path: Some(directory.path().join(name).to_str().unwrap().to_owned()) }, schema.clone());
            async move { OpenDatabase::new().open(config, declared, OpenOptions::default(), OpenPorts::default(), None).await.expect("setup: open refused") }
        };

        let fresh = open("fresh.sqlite").await;
        let (empty, _) = pulls(&fresh, "DeviceNote").await;
        fresh.close_database().await.expect("control: close refused");

        let database = open("sessionless.sqlite").await;
        let account = pulls(&database, "AccountNote").await;
        let written = database.create(database.session_epoch(), "DeviceNote".into(), r#"{"text":"device held"}"#.into(), "{}".into()).await.expect("setup: device row refused");
        let id = written.optimistic_value.expect("setup: create returned no row").id;
        let (device, _) = pulls(&database, "DeviceNote").await;
        database.close_database().await.expect("setup: close refused");

        assert!(matches!(&empty, Ok(Some(ReadValue::Snapshot { rows, state, .. })) if rows.is_empty() && state.error.is_none()), "control: the first device list of a fresh database gave {empty:?}; account list: {account:?}");
        let Ok(Some(ReadValue::Snapshot { rows, state, .. })) = device else { panic!("control: the device list on the same handle gave {device:?}; account list: {account:?}") };
        assert!(state.error.is_none(), "control: the device list carried {:?}", state.error);
        assert_eq!(contents(&rows), [(id, vec![Cell::Text { value: "device held".into() }])], "control: the device row");
        assert_eq!(account, (Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded })), Ok(None)), "(first, next pull) of the account list");
    }).await;
}
