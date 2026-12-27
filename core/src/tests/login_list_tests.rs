use std::sync::Arc;
use std::time::Duration;

use super::numbered_peer::Peer;
use super::public_nodes_tests::signed_ports;
use super::reactive_end_tests::bounded;
use super::reactive_end_tests::{advance, after_wakes, contents, poll_with, Wakes};
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{Cell, Config, CredentialStore, Database, EndCause, OpenDatabase, OpenOptions, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadValue, SessionStanding, TestClock};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};

fn account_query() -> QuerySpec {
    QuerySpec { model: "AccountNote".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false }
}

#[tokio::test(flavor = "multi_thread")]
async fn account_list_pending_wait_ends_after_reset_and_peer_delivery() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("AccountNote", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        let mut declared = serde_json::to_value(model).unwrap();
        declared["partition"] = "account".into();
        let directory = tempfile::tempdir().unwrap();
        let config = Config { path: Some(directory.path().join("pending.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let ports = signed_ports(http, server_key, pin, Arc::new(Vault::default()));
        let database = OpenDatabase::new().open_with_clock(config, serde_json::json!({"models": [declared]}).to_string(), ports, TestClock::new(1_000), OpenOptions::default(), None).await.unwrap();
        database.set_online(true).await.unwrap();
        database.session_call("signIn".into(), serde_json::json!({"value":"account"}).to_string()).await.unwrap();
        let status = database.session_status().unwrap();
        assert!(status.phase == SessionStanding::Active && status.identity.is_some());
        let epoch = database.session_epoch();
        let first_id = database.create(epoch, "AccountNote".into(), r#"{"text":"first"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        let mut readers = Vec::new();
        for _ in 0..2 {
            let stream = database.subscribe_values(epoch, ReadRequest::List { query: account_query() });
            let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("claim refused") };
            let initial = bounded("initial", stream.pull(reader)).await.unwrap();
            let Some(ReadValue::Snapshot { revision, rows, state, .. }) = initial else { panic!("initial snapshot missing") };
            assert!(state.error.is_none());
            assert_eq!(contents(&rows), [(first_id.clone(), vec![Cell::Text { value: "first".into() }])]);
            readers.push((stream, reader, revision, rows));
        }
        let (control, control_reader, revision, rows) = readers.pop().unwrap();
        let (target, target_reader, _, _) = readers.pop().unwrap();
        let mut target_wait = Box::pin(target.pull(target_reader));
        let target_wakes = Arc::new(Wakes::default());
        if let std::task::Poll::Ready(value) = poll_with(target_wait.as_mut(), &std::task::Waker::from(target_wakes.clone())) {
            drop(target_wait);
            target.release_reader(target_reader);
            control.release_reader(control_reader);
            let closed = database.close_database().await;
            panic!("target wait was ready during setup: {value:?}; close: {closed:?}");
        }
        let mut control_wait = Box::pin(control.pull(control_reader));
        let control_wakes = Arc::new(Wakes::default());
        let control_poll = poll_with(control_wait.as_mut(), &std::task::Waker::from(control_wakes.clone()));
        let control_pending = control_poll.is_pending();
        let added_id = database.create(epoch, "AccountNote".into(), r#"{"text":"second"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        let control_answer = after_wakes(control_wait, control_wakes, control_poll).await;
        let delivered = advance(&control_answer, revision, &rows).map(|(_, rows)| contents(&rows));
        let target_wake = tokio::time::timeout(Duration::from_secs(1), target_wakes.0.notified()).await;
        let before_reset = database.session_epoch();
        let reset = tokio::time::timeout(Duration::from_secs(1), database.session_reset()).await;
        let after_reset = database.session_epoch();
        let answer = bounded("held successor", target_wait).await;
        let exhaustion = if matches!(&answer, Ok(Some(_))) {
            Some(bounded("exhaustion", target.pull(target_reader)).await)
        } else {
            None
        };
        target.release_reader(target_reader);
        control.release_reader(control_reader);
        let closed = database.close_database().await;
        let mut expected = vec![(first_id.clone(), vec![Cell::Text { value: "first".into() }]), (added_id.clone(), vec![Cell::Text { value: "second".into() }])];
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        assert!(control_pending, "control wait was not pending; answer: {answer:?}, exhaustion: {exhaustion:?}");
        assert!(target_wake.is_ok(), "setup: target wait received no wake before reset");
        assert_ne!(first_id, added_id);
        assert_eq!(before_reset, epoch);
        assert!(matches!(reset, Ok(Ok(()))) && after_reset != epoch, "reset did not complete or change epoch");
        assert_eq!(delivered, Some(expected), "control answer: {control_answer:?}");
        assert_eq!((answer, exhaustion), (Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded })), Some(Ok(None))));
        assert!(closed.is_ok());
    }).await;
}

/// The first result of a new subscription to every account note, asked in the current epoch.
async fn first_listed(database: &Database) -> Result<Option<ReadValue>, String> {
    let query = account_query();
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
/// The terminal reader is pulled before sign-in and after a write. Excludes failed sign-in, reset, another account, reopen and device lists.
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

        let query = account_query();
        let epoch = database.session_epoch();
        let stream = database.subscribe_values(epoch, ReadRequest::List { query });
        let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await;
        let (reader, claim_failure) = match claim {
            Ok(ReadClaim::Claimed { reader }) => (Some(reader), None),
            Ok(_) => (None, Some("signed-out list was not claimed")),
            Err(_) => (None, Some("signed-out claim timed out")),
        };
        let signed_out = match reader {
            Some(reader) => bounded("signed-out list", stream.pull(reader)).await,
            None => Err(claim_failure.unwrap().into()),
        };
        assert_eq!(database.session_epoch(), epoch, "setup: the epoch moved under the subscription");
        // Printed at once, so a later refused setup step cannot hide it.
        let refused = signed_out == Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded }));
        eprintln!("signed-out list ended with SessionEnded: {refused}");
        let before_login = if refused { Some(bounded("exhaustion before sign-in", stream.pull(reader.unwrap())).await) } else { None };

        database.session_call("signIn".into(), serde_json::json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let status = database.session_status().expect("setup: status after login refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the login gave no verified access");
        let empty = first_listed(&database).await.map(rows_of);
        let created = database.create(database.session_epoch(), "AccountNote".into(), serde_json::json!({"text":"known"}).to_string(), "{}".into()).await;
        let id = created.expect("setup: account create refused").optimistic_value.expect("setup: create returned no row").id;
        let populated = first_listed(&database).await.map(rows_of);
        let after_write = if refused { Some(bounded("exhaustion after write", stream.pull(reader.unwrap())).await) } else { None };
        if let Some(reader) = reader { stream.release_reader(reader); }
        eprintln!("exhaustion probes: before sign-in {before_login:?}, after write {after_write:?}; None means inapplicable");
        database.close_database().await.expect("close refused");

        assert_eq!((http.faults.lock().unwrap().len(), http.retired.lock().unwrap().len(), http.peer.lock().unwrap().contract.last()), (0, 0, 1), "setup: (unexpected requests, replaced logins, login cursor)");
        let expected = Ok(Ok(vec![(id, vec![Cell::Text { value: "known".into() }])]));
        let refusal = Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded }));
        assert_eq!((signed_out, empty, populated, before_login, after_write), (refusal, Ok(Ok(Vec::new())), expected, Some(Ok(None)), Some(Ok(None))), "(first result before sign-in, empty, populated, exhaustion before sign-in, exhaustion after write); absent probes are inapplicable");
    }).await;
}
