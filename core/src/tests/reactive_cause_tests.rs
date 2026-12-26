use super::reactive_end_tests::{bounded, open_notes, Notes};
use crate::ffi::{Config, EndCause, OnlineSink, OpenDatabase, OpenOptions, OpenPorts, PlatformObserver, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadStream, ReadValue};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Reports the entry of `stop` and holds it until the test drops its release sender. `expired` records a wait that ended without that release.
struct HeldStop {
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    expired: Arc<AtomicBool>,
}

impl PlatformObserver for HeldStop {
    fn start(&self, sink: Arc<OnlineSink>) {
        sink.set_online(true);
        sink.enter_foreground(sink.register_foreground());
        sink.set_power_saving(false);
    }

    fn stop(&self) {
        if let Some(entered) = self.entered.lock().unwrap().take() { let _ = entered.send(()); }
        let waited = self.release.lock().unwrap().recv_timeout(Duration::from_secs(5));
        if waited != Err(RecvTimeoutError::Disconnected) { self.expired.store(true, Ordering::SeqCst); }
    }
}

/// The claim and two pulls of one reader, with the Invalid cause reduced to its kind.
async fn claim_and_drain(stream: &ReadStream) -> Result<(bool, Option<ReadValue>), String> {
    let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await.map_err(|_| "claim timed out")?;
    let ReadClaim::Claimed { reader } = claim else { return Err(format!("not claimed: {claim:?}")) };
    let first = bounded("first terminal pull", stream.pull(reader)).await?;
    let second = bounded("second terminal pull", stream.pull(reader)).await?;
    match first {
        Some(ReadValue::Ended { cause: EndCause::Invalid { .. } }) => Ok((true, second)),
        other => Err(format!("first pull {other:?}, second pull {second:?}")),
    }
}

async fn ready_change_reader(stream: &ReadStream) -> u64 {
    let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await.expect("setup: change stream claim timed out");
    let ReadClaim::Claimed { reader } = claim else { panic!("setup: change stream was not claimed: {claim:?}") };
    let ready = bounded("change registration", stream.pull(reader)).await;
    assert_eq!(ready, Ok(Some(ReadValue::Ready)), "setup: no registration report");
    reader
}

/// Commits one new note through the database that holds no reserved position and returns its id.
async fn create_note(notes: &Notes) -> String {
    let epoch = notes.database.session_epoch();
    let create = notes.database.create(epoch, "Note".into(), r#"{"text":"new"}"#.into(), "{}".into());
    let created = tokio::time::timeout(Duration::from_secs(1), create).await.expect("setup: an unordered create waited for a reserved position");
    created.unwrap().optimistic_value.unwrap().id
}

async fn changed_ids(stream: &ReadStream, reader: u64) -> Result<Vec<(String, String)>, String> {
    match bounded("change pull", stream.pull(reader)).await? {
        Some(ReadValue::Changes { rows, .. }) => Ok(rows.into_iter().map(|row| (row.model, row.id)).collect()),
        other => Err(format!("no change batch: {other:?}")),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ordered_change_stream_excludes_a_commit_made_while_its_predecessor_holds_the_position() {
    within(async {
        let notes = open_notes().await;
        let witness = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::Changes);
        let witness_reader = ready_change_reader(&witness).await;

        let predecessor = notes.database.in_order();
        let ordered = notes.database.in_order();
        let stream = ordered.subscribe_values(ordered.session_epoch(), ReadRequest::Changes);

        let before_admission = create_note(&notes).await;
        let note = |id: &str| -> Result<_, String> { Ok(vec![("Note".to_string(), id.to_string())]) };
        assert_eq!(changed_ids(&witness, witness_reader).await, note(&before_admission), "setup: the first commit was not published");

        drop(predecessor);
        let after_admission = create_note(&notes).await;
        assert_eq!(changed_ids(&witness, witness_reader).await, note(&after_admission), "setup: the second commit was not published");

        let reader = ready_change_reader(&stream).await;
        assert_eq!(changed_ids(&stream, reader).await, note(&after_admission), "first ordered event; the pre-admission note is {before_admission}");
        let third = create_note(&notes).await;
        assert!(third != before_admission && third != after_admission && before_admission != after_admission, "setup: note ids are not distinct");
        assert_eq!(changed_ids(&witness, witness_reader).await, note(&third), "setup: the third commit was not published");
        assert_eq!(changed_ids(&stream, reader).await, note(&third), "immediate successor of the first ordered event");
        notes.database.close_database().await.unwrap();
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_keeps_an_undeclared_event_model_invalid_after_cancel_and_close() {
    within(async {
        let notes = open_notes().await;
        let subscribe = || notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::Events { model: "Missing".into() });
        let cancelled = subscribe();
        let closed = subscribe();
        let live = claim_and_drain(&subscribe()).await;
        assert_eq!(live, Ok((true, None)), "setup: a live stream of an undeclared model must end as Invalid once");

        tokio::time::timeout(Duration::from_secs(1), cancelled.cancel()).await.expect("stream cancellation did not complete");
        notes.database.close_database().await.unwrap();
        let after_cancel = claim_and_drain(&cancelled).await;
        let after_close = claim_and_drain(&closed).await;

        assert_eq!(
            (after_cancel, after_close),
            (Ok((true, None)), Ok((true, None))),
            "outcomes [cancelled then closed, closed only] as (first pull is Invalid, second pull)"
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_subscribed_while_the_observer_stops_ends_as_closed_without_rows() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.sqlite").to_str().unwrap().to_owned();
        let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        let (entered, stopping) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let expired = Arc::new(AtomicBool::new(false));
        let observer = Arc::new(HeldStop { entered: Mutex::new(Some(entered)), release: Mutex::new(held), expired: expired.clone() });
        let owner = OpenDatabase::new();
        let schema = serde_json::json!({"models": [model]}).to_string();
        let database = owner.open(Config { path: Some(path) }, schema, OpenOptions::default(), OpenPorts::default(), Some(observer)).await.unwrap();
        let epoch = database.session_epoch();
        database.create(epoch, "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.unwrap();
        let query = QuerySpec { model: "Note".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };

        let closer = database.clone();
        let closing = tokio::spawn(async move { closer.close_database().await });
        tokio::time::timeout(Duration::from_secs(2), stopping).await.expect("setup: close never asked the observer to stop").unwrap();

        let status = database.session_status();
        let stream = database.subscribe_values(epoch, ReadRequest::List { query });
        let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await;
        let mut wait = match &claim {
            Ok(ReadClaim::Claimed { reader }) => Some((*reader, Box::pin(stream.pull(*reader)))),
            _ => None,
        };
        // A pending first pull stays alive across the release: dropping it would cancel the demand.
        let mut first = None;
        if let Some((_, pull)) = wait.as_mut() { first = tokio::time::timeout(Duration::from_secs(1), pull.as_mut()).await.ok(); }
        let pending_while_held = wait.is_some() && first.is_none();

        drop(release);
        if let (true, Some((_, pull))) = (pending_while_held, wait.as_mut()) { first = tokio::time::timeout(Duration::from_secs(1), pull.as_mut()).await.ok(); }
        let second = match (&wait, &first) {
            (Some((reader, _)), Some(_)) => Some(bounded("second pull", stream.pull(*reader)).await),
            _ => None,
        };
        let closed = tokio::time::timeout(Duration::from_secs(2), closing).await;

        let trace = format!("claim {claim:?}; first pull pending while stop was held: {pending_while_held}; session_status then: {status:?}; close: {closed:?}");
        eprintln!("{trace}");
        assert!(!expired.load(Ordering::SeqCst), "setup: the observer stopped waiting before the test released it; {trace}");
        assert_eq!(
            (pending_while_held, first, second),
            (false, Some(Some(ReadValue::Ended { cause: EndCause::Closed })), Some(Ok(None))),
            "(first pull pending while stop was held, that same pull, next pull) of a subscription made after close started, None = not completed or not attempted; {trace}"
        );
        assert!(matches!(closed, Ok(Ok(Ok(())))), "close did not complete with the stream handle retained; {trace}");
    }).await;
}
