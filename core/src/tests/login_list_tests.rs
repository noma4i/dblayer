use std::sync::Arc;
use std::time::Duration;

use super::numbered_peer::Peer;
use super::public_nodes_tests::signed_ports;
use super::reactive_end_tests::bounded;
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{Cell, Config, CredentialStore, Database, EndCause, OpenDatabase, OpenOptions, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadValue, SessionStanding, TestClock};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};

/// The first result of a new subscription to every account note, asked in the current epoch.
async fn first_listed(database: &Database) -> Result<Option<ReadValue>, String> {
    let query = QuerySpec { model: "AccountNote".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
    let epoch = database.session_epoch();
    let stream = database.subscribe_values(epoch, ReadRequest::List { query });
    let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await.map_err(|_| "claim timed out".to_string())?;
    let ReadClaim::Claimed { reader } = claim else { return Err("the list was not claimed".into()) };
    let first = bounded("first list value", stream.pull(reader)).await;
    stream.release_reader(reader);
    assert_eq!(database.session_epoch(), epoch, "setup: the epoch moved under the subscription");
    first
}

/// The rows of a snapshot without error, or the result as it came.
fn rows_of(value: Option<ReadValue>) -> Result<Vec<(String, Vec<Cell>)>, Option<ReadValue>> {
    match value {
        Some(ReadValue::Snapshot { rows, state, .. }) if state.error.is_none() => Ok(rows.into_iter().map(|row| (row.id, row.cells)).collect()),
        other => Err(other),
    }
}

/// V837: on one handle with signed ports installed throughout, a local account list asked while signed out ends with
/// `SessionEnded`, and the identical selection asked after a verified sign-in is empty before any create and then shows
/// exactly the row created.
/// Not covered: the reader opened before the sign-in, a failed sign-in, a reset, another account, reopen, device lists.
#[tokio::test(flavor = "multi_thread")]
async fn local_account_list_is_admitted_only_after_sign_in_on_the_same_handle() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("AccountNote", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        let mut declared = serde_json::to_value(model).unwrap();
        declared["partition"] = "account".into();
        let schema = serde_json::json!({"models": [declared]}).to_string();
        let directory = tempfile::tempdir().unwrap();
        let config = Config { path: Some(directory.path().join("login-list.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let vault = Arc::new(Vault::default());
        let ports = signed_ports(http.clone(), server_key, pin, vault.clone());
        let database = OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), OpenOptions::default(), None).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        let status = database.session_status().expect("setup: status refused");
        assert!(status.phase != SessionStanding::Active && status.identity.is_none() && matches!(vault.get(), Ok(None)), "setup: the fresh database is not signed out");

        let signed_out = first_listed(&database).await;
        // Printed at once, so a later refused setup step cannot hide it.
        let refused = signed_out == Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded }));
        eprintln!("signed-out list ended with SessionEnded: {refused}");

        database.session_call("signIn".into(), serde_json::json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let status = database.session_status().expect("setup: status after login refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the login gave no verified access");
        let empty = first_listed(&database).await.map(rows_of);
        let created = database.create(database.session_epoch(), "AccountNote".into(), serde_json::json!({"text":"known"}).to_string(), "{}".into()).await;
        let id = created.expect("setup: account create refused").optimistic_value.expect("setup: create returned no row").id;
        let populated = first_listed(&database).await.map(rows_of);
        database.close_database().await.expect("close refused");

        assert_eq!((http.faults.lock().unwrap().len(), http.retired.lock().unwrap().len(), http.peer.lock().unwrap().contract.last()), (0, 0, 1), "setup: (unexpected requests, replaced logins, login cursor)");
        let expected = Ok(Ok(vec![(id, vec![Cell::Text { value: "known".into() }])]));
        let refusal = Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded }));
        assert_eq!((signed_out, empty, populated), (refusal, Ok(Ok(Vec::new())), expected), "(first result before the sign-in, after it before the create, after the create)");
    }).await;
}
