use crate::ffi::{Cell, Config, Database, EndCause, OpenDatabase, OpenOptions, OpenPorts, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadStream, ReadValue, RowEdit, WireRow};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};
use std::sync::Arc;

pub(super) struct Notes {
    _directory: tempfile::TempDir,
    _owner: Arc<OpenDatabase>,
    pub(super) database: Arc<Database>,
    pub(super) id: String,
    pub(super) query: QuerySpec,
}

pub(super) async fn open_notes() -> Notes {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("notes.sqlite").to_str().unwrap().to_owned();
    let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
    model.storage = Storage::Local;
    model.partition = Some(Partition::Device);
    let schema = serde_json::json!({"models": [model]}).to_string();
    let owner = OpenDatabase::new();
    let database = owner.open(Config { path: Some(path) }, schema, OpenOptions::default(), OpenPorts::default(), None).await.unwrap();
    let epoch = database.session_epoch();
    let created = database.create(epoch, "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.unwrap();
    let id = created.optimistic_value.unwrap().id;

    let query = QuerySpec { model: "Note".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
    Notes { _directory: directory, _owner: owner, database, id, query }
}

async fn issue_reader(notes: &Notes) -> (Arc<ReadStream>, u64) {
    let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
    let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
    let Some(ReadValue::Snapshot { rows, .. }) = stream.pull(reader).await else { panic!("the stream gave no complete initial value") };
    assert_eq!(rows.into_iter().map(|row| row.cells).collect::<Vec<_>>(), [[Cell::Text { value: "kept".into() }]]);
    (stream, reader)
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_stays_exhausted_after_releasing_its_cancelled_reader() {
    within(async {
        let notes = open_notes().await;
        let mut observed = Vec::new();
        for pull_before_release in [false, true] {
            let (stream, reader) = issue_reader(&notes).await;

            stream.cancel().await;
            assert_eq!(stream.pull(reader).await, Some(ReadValue::Ended { cause: EndCause::Cancelled }));
            let before_release = if pull_before_release { Some(stream.pull(reader).await) } else { None };
            stream.release_reader(reader);
            observed.push((before_release, stream.pull(reader).await));
        }

        assert!(notes.database.read_row(notes.database.session_epoch(), "Note".into(), notes.id.clone()).await.unwrap().is_some());
        assert_eq!(observed, [(None, None), (Some(None), None)], "a consumed iterator produced another value");
        notes.database.close_database().await.unwrap();
    }).await;
}

async fn claim_and_read(stream: &ReadStream) -> Result<(u64, i64, Vec<WireRow>), String> {
    let ReadClaim::Claimed { reader } = stream.claim_reader().await else { return Err("claim refused".into()) };
    match bounded("initial wait", stream.pull(reader)).await {
        Ok(Some(ReadValue::Snapshot { revision, rows, .. })) => Ok((reader, revision, rows)),
        other => Err(format!("no complete initial value: {other:?}")),
    }
}

fn initial_and_updated(next: &Result<Option<ReadValue>, &'static str>, revision: i64, rows: &[WireRow]) -> Result<(Vec<(String, Vec<Cell>)>, Vec<(String, Vec<Cell>)>), String> {
    let after = advance(next, revision, rows).map(|(_, rows)| contents(&rows));
    after.map(|after| (contents(rows), after)).ok_or_else(|| format!("no update on revision {revision}: {next:?}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_refuses_a_foreign_reader_after_its_database_closed() {
    within(async {
        let notes = open_notes().await;
        let subscribe = || notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
        let (first, second, unbound_pulled, unbound_released) = (subscribe(), subscribe(), subscribe(), subscribe());
        let first_held = claim_and_read(&first).await.expect("setup: first reader");
        let second_held = claim_and_read(&second).await.expect("setup: second reader");
        let (first_reader, second_reader) = (first_held.0, second_held.0);

        let foreign_idle = first.pull(second_reader).await;
        let mut waits = Vec::new();
        for (stream, reader) in [(&first, first_reader), (&second, second_reader)] {
            let mut wait = Box::pin(stream.pull(reader));
            let wakes = Arc::new(Wakes::default());
            let first_poll = poll_with(wait.as_mut(), &std::task::Waker::from(wakes.clone()));
            assert!(first_poll.is_pending(), "setup: a legitimate wait completed with no change available: {first_poll:?}");
            waits.push((wait, wakes));
        }

        let foreign_live = first.pull(second_reader).await;
        let foreign_unbound = bounded("foreign pull before binding", unbound_pulled.pull(second_reader)).await;
        second.release_reader(first_reader);
        unbound_released.release_reader(second_reader);
        let pulled_held = claim_and_read(&unbound_pulled).await;
        let released_held = claim_and_read(&unbound_released).await;

        let added_id = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"added"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        let kept = (notes.id.clone(), vec![Cell::Text { value: "kept".into() }]);
        let mut inserted = vec![kept.clone(), (added_id, vec![Cell::Text { value: "added".into() }])];
        inserted.sort_by(|left, right| left.0.cmp(&right.0));

        let mut delivered = Vec::new();
        for ((wait, wakes), (_, revision, rows)) in waits.into_iter().zip([first_held, second_held]) {
            let next = after_wakes(wait, wakes, std::task::Poll::Pending).await;
            delivered.push(initial_and_updated(&next, revision, &rows));
        }
        for (stream, held) in [(&unbound_pulled, pulled_held), (&unbound_released, released_held)] {
            delivered.push(match held {
                Ok((reader, revision, rows)) => {
                    let next = bounded("wait for the change", stream.pull(reader)).await.map_err(|_| "timed out");
                    initial_and_updated(&next, revision, &rows)
                }
                Err(refusal) => Err(refusal),
            });
        }
        notes.database.close_database().await.unwrap();
        let foreign_pending = first.pull(second_reader).await;
        let first_own = (first.pull(first_reader).await, first.pull(first_reader).await);
        let second_own = (second.pull(second_reader).await, second.pull(second_reader).await);
        let foreign_exhausted = first.pull(second_reader).await;
        let after_refusal = (first.pull(first_reader).await, second.pull(second_reader).await);

        let [idle_invalid, concurrent_invalid] = [&foreign_idle, &foreign_live].map(|answer| matches!(answer, Some(ReadValue::Ended { cause: EndCause::Invalid { .. } })));
        let unbound_refused = matches!(foreign_unbound, Ok(Some(ReadValue::Ended { cause: EndCause::Invalid { .. } })));
        let closed_once = (Some(ReadValue::Ended { cause: EndCause::Closed }), None);
        let legitimate: Vec<Result<_, String>> = vec![Ok((vec![kept], inserted)); 4];
        assert_eq!(
            (unbound_refused, delivered, idle_invalid, concurrent_invalid, foreign_pending, first_own, second_own, foreign_exhausted, after_refusal),
            (true, legitimate, true, true, foreign_idle.clone(), closed_once.clone(), closed_once, foreign_idle, (None, None)),
            "outcomes [foreign pull before binding is Invalid, (initial, updated) lists of donor first, second after foreign release, unbound after foreign pull, unbound after foreign release; idle live refusal is Invalid, concurrent live refusal is Invalid, foreign after close, first own twice, second own twice, foreign after exhaustion, both after it]; unbound pull answered {foreign_unbound:?}"
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_delivers_the_first_terminal_cause_after_both_cancel_and_release() {
    within(async {
        let notes = open_notes().await;
        let mut observed = Vec::new();
        for reverse_pulls in [false, true] {
            let cancel_first = issue_reader(&notes).await;
            let release_first = issue_reader(&notes).await;

            cancel_first.0.cancel().await;
            cancel_first.0.release_reader(cancel_first.1);

            release_first.0.release_reader(release_first.1);
            release_first.0.cancel().await;

            let mut readers = [&cancel_first, &release_first];
            if reverse_pulls { readers.reverse(); }
            let mut pulls = Vec::new();
            for (stream, reader) in readers {
                pulls.push((stream.pull(*reader).await, stream.pull(*reader).await));
            }
            if reverse_pulls { pulls.reverse(); }
            observed.push(pulls);
        }

        assert!(notes.database.read_row(notes.database.session_epoch(), "Note".into(), notes.id.clone()).await.unwrap().is_some());
        let by_reader = vec![
            (Some(ReadValue::Ended { cause: EndCause::Cancelled }), None),
            (Some(ReadValue::Ended { cause: EndCause::Closed }), None),
        ];
        assert_eq!(
            observed,
            [by_reader.clone(), by_reader],
            "each reader must get its first terminal decision once: pairs [pulls in termination order, pulls reversed], readers [cancel then release, release then cancel]"
        );
        notes.database.close_database().await.unwrap();
    }).await;
}

pub(super) fn contents(rows: &[WireRow]) -> Vec<(String, Vec<Cell>)> {
    rows.iter().map(|row| (row.id.clone(), row.cells.clone())).collect()
}

pub(super) fn apply(mut held: Vec<WireRow>, edits: &[RowEdit]) -> Option<Vec<WireRow>> {
    if edits.len() > 256 {
        return None;
    }
    for edit in edits {
        match edit.clone() {
            RowEdit::Insert { index, row } if index as usize <= held.len() && held.iter().all(|other| other.id != row.id) => held.insert(index as usize, row),
            RowEdit::Rewrite { index, row, temporary: None } if held.get(index as usize)?.id == row.id => held[index as usize] = row,
            RowEdit::Remove { index, id } if held.get(index as usize)?.id == id => {
                held.remove(index as usize);
            }
            RowEdit::Move { from, to } if (from as usize) < held.len() && (to as usize) < held.len() => {
                let row = held.remove(from as usize);
                held.insert(to as usize, row);
            }
            _ => return None,
        }
    }
    Some(held)
}

pub(super) async fn bounded(label: &str, wait: impl std::future::Future<Output = Option<ReadValue>>) -> Result<Option<ReadValue>, String> {
    tokio::time::timeout(std::time::Duration::from_secs(1), wait).await.map_err(|_| format!("{label} timed out"))
}

pub(super) fn poll_with<F: std::future::Future>(wait: std::pin::Pin<&mut F>, waker: &std::task::Waker) -> std::task::Poll<F::Output> {
    wait.poll(&mut std::task::Context::from_waker(waker))
}

#[derive(Default)]
pub(super) struct Wakes(pub(super) tokio::sync::Notify);

impl std::task::Wake for Wakes {
    fn wake(self: Arc<Self>) { self.0.notify_one(); }
}

/// Polls again only after the listener was woken. The deadline covers the wake alone and never polls the wait.
pub(super) async fn after_wakes<F: std::future::Future>(mut wait: std::pin::Pin<Box<F>>, wakes: Arc<Wakes>, mut polled: std::task::Poll<F::Output>) -> Result<F::Output, &'static str> {
    let waker = std::task::Waker::from(wakes.clone());
    loop {
        if let std::task::Poll::Ready(value) = polled { return Ok(value); }
        tokio::time::timeout(std::time::Duration::from_secs(1), wakes.0.notified()).await.map_err(|_| "no wake within 1 s after a Pending poll")?;
        polled = poll_with(wait.as_mut(), &waker);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_keeps_delivering_after_one_pending_wait_is_dropped() {
    within(async {
        let notes = open_notes().await;
        let kept = (notes.id.clone(), vec![Cell::Text { value: "kept".into() }]);
        let mut readers = Vec::new();
        for _ in 0..2 {
            let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
            let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
            let initial = bounded("setup: initial wait", stream.pull(reader)).await;
            let Ok(Some(ReadValue::Snapshot { revision, rows, .. })) = initial else { panic!("setup: no complete initial value: {initial:?}") };
            assert_eq!(contents(&rows), [kept.clone()]);
            readers.push((stream, reader, revision, rows));
        }

        let mut competing = None;
        let mut replacements = Vec::new();
        for (index, (stream, reader, ..)) in readers.iter().enumerate() {
            let mut dropped = Box::pin(stream.pull(*reader));
            let first_poll = poll_with(dropped.as_mut(), std::task::Waker::noop());
            assert!(first_poll.is_pending(), "setup: a wait with no change available completed: {first_poll:?}");
            if index == 0 {
                competing = Some(bounded("competing wait", stream.pull(*reader)).await);
            }
            drop(dropped);
            let mut replacement = Box::pin(stream.pull(*reader));
            let wakes = Arc::new(Wakes::default());
            let first_poll = poll_with(replacement.as_mut(), &std::task::Waker::from(wakes.clone()));
            replacements.push((replacement, wakes, first_poll));
        }

        let added_id = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"added"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        assert_ne!(added_id, notes.id);
        let mut expected = vec![kept, (added_id, vec![Cell::Text { value: "added".into() }])];
        expected.sort_by(|left, right| left.0.cmp(&right.0));

        let mut observed = Vec::new();
        let mut delivered = Vec::new();
        for ((_, _, first, held), (replacement, wakes, first_poll)) in readers.iter().zip(replacements).rev() {
            let (first, held) = (*first, held.clone());
            let answer = after_wakes(replacement, wakes, first_poll).await;
            delivered.push(match &answer {
                Ok(Some(ReadValue::Snapshot { revision, rows, .. })) if *revision > first => Some(contents(rows)),
                Ok(Some(ReadValue::Delta { base, revision, edits, .. })) if *base == first && *revision > first => apply(held, edits).map(|rows| contents(&rows)),
                _ => None,
            });
            observed.push((first, answer));
        }
        notes.database.close_database().await.unwrap();

        let report = format!("readers [uncontested, witness] as (initial revision, replacement answer): {observed:?}; competing wait: {competing:?}");
        assert_eq!(delivered[0], Some(expected.clone()), "delivery, uncontested reader: {report}");
        assert!(matches!(competing, Some(Ok(Some(ReadValue::Ended { .. })))), "setup, witness reader: a concurrent wait must fail; {report}");
        assert_eq!(delivered[1], Some(expected), "delivery, witness reader: {report}");
    }).await;
}

pub(super) fn advance(answer: &Result<Option<ReadValue>, &'static str>, base: i64, held: &[WireRow]) -> Option<(i64, Vec<WireRow>)> {
    match answer {
        Ok(Some(ReadValue::Snapshot { revision, rows, .. })) if *revision > base => Some((*revision, rows.clone())),
        Ok(Some(ReadValue::Delta { base: from, revision, edits, .. })) if *from == base && *revision > base => apply(held.to_vec(), edits).map(|rows| (*revision, rows)),
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_withholds_an_unconsumed_update_after_its_stream_is_cancelled() {
    within(async {
        let notes = open_notes().await;
        let kept = (notes.id.clone(), vec![Cell::Text { value: "kept".into() }]);
        let mut readers = Vec::new();
        for _ in 0..2 {
            let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
            let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
            let initial = bounded("setup: initial wait", stream.pull(reader)).await;
            let Ok(Some(ReadValue::Snapshot { revision, rows, .. })) = initial else { panic!("setup: no complete initial value: {initial:?}") };
            assert_eq!(contents(&rows), [kept.clone()]);
            readers.push((stream, reader, revision, rows));
        }
        let (peer, peer_reader, peer_revision, peer_rows) = readers.pop().unwrap();
        let (cancelled, cancelled_reader, ..) = readers.pop().unwrap();

        let mut pending = Vec::new();
        for (stream, reader) in [(&cancelled, cancelled_reader), (&peer, peer_reader)] {
            let mut wait = Box::pin(stream.pull(reader));
            let wakes = Arc::new(Wakes::default());
            let first_poll = poll_with(wait.as_mut(), &std::task::Waker::from(wakes.clone()));
            assert!(first_poll.is_pending(), "setup: a wait with no change available completed: {first_poll:?}");
            let competing = bounded("setup: competing wait", stream.pull(reader)).await;
            assert!(matches!(competing, Ok(Some(ReadValue::Ended { cause: EndCause::Invalid { .. } }))), "setup: the competing wait was not refused as Invalid: {competing:?}");
            pending.push((wait, wakes));
        }
        let (peer_wait, peer_wakes) = pending.pop().unwrap();
        let (mut held_wait, _) = pending.pop().unwrap();
        let held_wakes = Arc::new(Wakes::default());
        let repolled = poll_with(held_wait.as_mut(), &std::task::Waker::from(held_wakes.clone()));
        assert!(repolled.is_pending(), "setup: the held wait completed before the insert: {repolled:?}");
        let _ = tokio::time::timeout(std::time::Duration::ZERO, held_wakes.0.notified()).await;

        let added_id = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"added"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        let mut inserted = vec![kept, (added_id.clone(), vec![Cell::Text { value: "added".into() }])];
        inserted.sort_by(|left, right| left.0.cmp(&right.0));

        let first = after_wakes(peer_wait, peer_wakes, std::task::Poll::Pending).await;
        let Some((first_revision, first_rows)) = advance(&first, peer_revision, &peer_rows) else { panic!("setup: the peer got no update on base {peer_revision}: {first:?}") };
        assert_eq!(contents(&first_rows), inserted, "setup: peer contents after the insert: {first:?}");
        tokio::time::timeout(std::time::Duration::from_secs(1), held_wakes.0.notified()).await.expect("setup: the held wait got no wake of its own");

        tokio::time::timeout(std::time::Duration::from_secs(1), cancelled.cancel()).await.expect("stream cancellation did not complete");
        let polled = poll_with(held_wait.as_mut(), &std::task::Waker::from(held_wakes.clone()));
        let held_answer = after_wakes(held_wait, held_wakes, polled).await;
        let after_held = bounded("pull after the held answer", cancelled.pull(cancelled_reader)).await;

        notes.database.update(notes.database.session_epoch(), "Note".into(), added_id.clone(), r#"{"text":"changed"}"#.into(), "{}".into()).await.unwrap();
        for row in &mut inserted {
            if row.0 == added_id { row.1 = vec![Cell::Text { value: "changed".into() }]; }
        }
        let next = bounded("peer wait after the cancellation", peer.pull(peer_reader)).await.map_err(|_| "timed out");
        let survived = advance(&next, first_revision, &first_rows).map(|(_, rows)| contents(&rows));
        notes.database.close_database().await.unwrap();

        assert_eq!(
            (held_answer, after_held, survived),
            (Ok(Some(ReadValue::Ended { cause: EndCause::Cancelled })), Ok(None), Some(inserted)),
            "outcomes [held wait polled after cancellation, pull after it, peer list after the update]; peer base {peer_revision} -> {first_revision}, peer answers {first:?} then {next:?}"
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_keeps_its_cancelled_result_from_a_competing_pull() {
    within(async {
        let notes = open_notes().await;
        let (stream, reader) = issue_reader(&notes).await;

        let mut outstanding = Box::pin(stream.pull(reader));
        let first_poll = poll_with(outstanding.as_mut(), std::task::Waker::noop());
        assert!(first_poll.is_pending(), "setup: a wait with no change available completed: {first_poll:?}");
        tokio::time::timeout(std::time::Duration::from_secs(1), stream.cancel()).await.expect("stream cancellation did not complete");

        let competing = bounded("competing pull", stream.pull(reader)).await;
        let original = bounded("outstanding pull", outstanding).await;
        let next = bounded("next pull", stream.pull(reader)).await;
        notes.database.close_database().await.unwrap();

        let refused_as_invalid = matches!(competing, Ok(Some(ReadValue::Ended { cause: EndCause::Invalid { .. } })));
        assert_eq!(
            (refused_as_invalid, &original, &next),
            (true, &Ok(Some(ReadValue::Ended { cause: EndCause::Cancelled })), &Ok(None)),
            "outcomes [competing pull is Invalid, outstanding pull, next pull]; competing {competing:?}, outstanding {original:?}, next {next:?}"
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_redelivers_cancelled_after_its_woken_wait_is_dropped() {
    within(async {
        let notes = open_notes().await;
        let (stream, reader) = issue_reader(&notes).await;

        let mut outstanding = Box::pin(stream.pull(reader));
        let wakes = Arc::new(Wakes::default());
        let first_poll = poll_with(outstanding.as_mut(), &std::task::Waker::from(wakes.clone()));
        assert!(first_poll.is_pending(), "setup: a wait with no change available completed: {first_poll:?}");
        let competing = bounded("setup: competing wait", stream.pull(reader)).await;
        assert!(matches!(competing, Ok(Some(ReadValue::Ended { cause: EndCause::Invalid { .. } }))), "setup: the first wait was not outstanding: {competing:?}");
        let early = tokio::time::timeout(std::time::Duration::ZERO, wakes.0.notified()).await;
        assert!(early.is_err(), "setup: the wait was woken before the cancellation");

        tokio::time::timeout(std::time::Duration::from_secs(1), stream.cancel()).await.expect("stream cancellation did not complete");
        tokio::time::timeout(std::time::Duration::from_secs(1), wakes.0.notified()).await.expect("cancellation did not wake the outstanding wait");
        drop(outstanding);

        let retried = bounded("retried pull", stream.pull(reader)).await;
        let next = bounded("next pull", stream.pull(reader)).await;
        notes.database.close_database().await.unwrap();

        assert_eq!(
            (retried, next),
            (Ok(Some(ReadValue::Ended { cause: EndCause::Cancelled })), Ok(None)),
            "outcomes [first pull after the woken wait was dropped, pull after it]"
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_redelivers_current_rows_after_its_woken_data_wait_is_dropped() {
    within(async {
        let notes = open_notes().await;
        let kept = (notes.id.clone(), vec![Cell::Text { value: "kept".into() }]);
        let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
        let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
        let initial = bounded("setup: initial wait", stream.pull(reader)).await;
        let Ok(Some(ReadValue::Snapshot { revision: first, rows: held, .. })) = initial else { panic!("setup: no complete initial value: {initial:?}") };
        assert_eq!(contents(&held), [kept.clone()]);

        let mut outstanding = Box::pin(stream.pull(reader));
        let wakes = Arc::new(Wakes::default());
        let first_poll = poll_with(outstanding.as_mut(), &std::task::Waker::from(wakes.clone()));
        assert!(first_poll.is_pending(), "setup: a wait with no change available completed: {first_poll:?}");
        let competing = bounded("setup: competing wait", stream.pull(reader)).await;
        assert!(matches!(competing, Ok(Some(ReadValue::Ended { cause: EndCause::Invalid { .. } }))), "setup: the first wait was not outstanding: {competing:?}");
        let early = tokio::time::timeout(std::time::Duration::ZERO, wakes.0.notified()).await;
        assert!(early.is_err(), "setup: the wait was woken before the write");

        let peer = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
        let ReadClaim::Claimed { reader: peer_reader } = peer.claim_reader().await else { panic!("the only reader was refused") };
        let peer_initial = bounded("setup: peer initial wait", peer.pull(peer_reader)).await;
        let Ok(Some(ReadValue::Snapshot { revision: peer_revision, rows: peer_rows, .. })) = peer_initial else { panic!("setup: no complete initial peer value: {peer_initial:?}") };
        let mut peer_wait = Box::pin(peer.pull(peer_reader));
        let peer_wakes = Arc::new(Wakes::default());
        let peer_poll = poll_with(peer_wait.as_mut(), &std::task::Waker::from(peer_wakes.clone()));

        let added_id = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"added"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        let mut expected = vec![kept, (added_id.clone(), vec![Cell::Text { value: "added".into() }])];
        expected.sort_by(|left, right| left.0.cmp(&right.0));
        tokio::time::timeout(std::time::Duration::from_secs(1), wakes.0.notified()).await.expect("setup: the write did not wake the outstanding wait");
        let peer_answer = after_wakes(peer_wait, peer_wakes, peer_poll).await;
        assert_eq!(advance(&peer_answer, peer_revision, &peer_rows).map(|(_, rows)| contents(&rows)), Some(expected.clone()), "setup: the peer did not receive the change: {peer_answer:?}");
        drop(outstanding);

        let mut renewed = Box::pin(stream.pull(reader));
        let renewed_wakes = Arc::new(Wakes::default());
        let renewed_poll = poll_with(renewed.as_mut(), &std::task::Waker::from(renewed_wakes.clone()));
        let unprompted = after_wakes(Box::pin(renewed.as_mut()), renewed_wakes.clone(), renewed_poll).await;
        let after_second_write = if unprompted.is_err() {
            notes.database.update(notes.database.session_epoch(), "Note".into(), added_id, r#"{"text":"changed"}"#.into(), "{}".into()).await.unwrap();
            Some(after_wakes(renewed, renewed_wakes, std::task::Poll::Pending).await)
        } else {
            None
        };
        notes.database.close_database().await.unwrap();

        let foreign_base = [Some(&unprompted), after_second_write.as_ref()].into_iter().flatten().find_map(|answer| match answer {
            Ok(Some(ReadValue::Delta { base, .. })) if *base != first => Some(*base),
            _ => None,
        });
        let full_snapshot = match &unprompted {
            Ok(Some(ReadValue::Snapshot { revision, rows, .. })) if *revision > first => Some(contents(rows)),
            _ => None,
        };
        assert_eq!(
            (foreign_base, full_snapshot),
            (None, Some(expected)),
            "outcomes [delta base the caller never accepted, full snapshot without another write]; accepted revision {first}, next pull {unprompted:?}, same pull after a second write {after_second_write:?}"
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_recovers_latest_row_after_two_edits_and_abandoned_wake() {
    within(async {
        let notes = open_notes().await;
        let subscribe = || notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
        let (stream, peer) = (subscribe(), subscribe());
        let (reader, first_revision, first_rows) = claim_and_read(&stream).await.expect("setup: target initial value");
        let (peer_reader, mut peer_revision, mut peer_rows) = claim_and_read(&peer).await.expect("setup: observer initial value");
        let expected = |text: &str| vec![(notes.id.clone(), vec![Cell::Text { value: text.into() }])];
        assert_eq!(contents(&first_rows), expected("kept"));
        assert_eq!(contents(&peer_rows), expected("kept"));

        let mut outstanding = Box::pin(stream.pull(reader));
        let wakes = Arc::new(Wakes::default());
        let pending = poll_with(outstanding.as_mut(), &std::task::Waker::from(wakes.clone()));
        assert!(pending.is_pending(), "setup: target wait was not pending: {pending:?}");
        let competing = bounded("competing wait", stream.pull(reader)).await;
        assert!(matches!(competing, Ok(Some(ReadValue::Ended { cause: EndCause::Invalid { .. } }))), "setup: wait was not outstanding: {competing:?}");
        let early = tokio::time::timeout(std::time::Duration::ZERO, wakes.0.notified()).await;
        assert!(early.is_err(), "setup: notification before writes");

        for text in ["first", "second"] {
            notes.database.update(notes.database.session_epoch(), "Note".into(), notes.id.clone(), serde_json::json!({"text": text}).to_string(), "{}".into()).await.unwrap();
            let observed = bounded("observer update", peer.pull(peer_reader)).await.map_err(|_| "observer timed out");
            let Some((revision, rows)) = advance(&observed, peer_revision, &peer_rows) else { panic!("setup: observer did not advance: {observed:?}") };
            assert_eq!(contents(&rows), expected(text), "setup: observer order: {observed:?}");
            peer_revision = revision;
            peer_rows = rows;
            if text == "first" {
                tokio::time::timeout(std::time::Duration::from_secs(1), wakes.0.notified()).await.expect("setup: target was not notified before the second edit");
            }
        }
        drop(outstanding);
        let result = bounded("renewed demand", stream.pull(reader)).await;
        stream.release_reader(reader);
        peer.release_reader(peer_reader);
        notes.database.close_database().await.unwrap();

        let advanced = advance(&result.as_ref().map(|value| value.clone()).map_err(|_| "renewed demand timed out"), first_revision, &first_rows);
        assert!(matches!(&advanced, Some((revision, rows)) if *revision >= peer_revision && contents(rows) == expected("second")),
            "renewed demand must cover the second edit from the accepted base; initial revision {first_revision}, observer revision {peer_revision}, answer {result:?}");
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn change_stream_keeps_its_event_after_the_woken_wait_is_dropped() {
    within(async {
        let notes = open_notes().await;
        let mut readers = Vec::new();
        for _ in 0..2 {
            let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::Changes);
            let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
            let ready = bounded("setup: initial wait", stream.pull(reader)).await;
            assert_eq!(ready, Ok(Some(ReadValue::Ready)), "setup: the stream did not report its subscription");
            readers.push((stream, reader));
        }
        let (peer, peer_reader) = readers.pop().unwrap();
        let (stream, reader) = readers.pop().unwrap();

        let mut outstanding = Box::pin(stream.pull(reader));
        let wakes = Arc::new(Wakes::default());
        let first_poll = poll_with(outstanding.as_mut(), &std::task::Waker::from(wakes.clone()));
        assert!(first_poll.is_pending(), "setup: a wait with no change available completed: {first_poll:?}");
        let competing = bounded("setup: competing wait", stream.pull(reader)).await;
        assert!(matches!(competing, Ok(Some(ReadValue::Ended { cause: EndCause::Invalid { .. } }))), "setup: the first wait was not outstanding: {competing:?}");

        let mut ids = Vec::new();
        for text in ["first", "second"] {
            let id = notes.database.create(notes.database.session_epoch(), "Note".into(), serde_json::json!({"text": text}).to_string(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
            if ids.is_empty() {
                tokio::time::timeout(std::time::Duration::from_secs(1), wakes.0.notified()).await.expect("setup: the write did not wake the outstanding wait");
            }
            let seen = bounded("setup: peer wait", peer.pull(peer_reader)).await;
            assert!(matches!(&seen, Ok(Some(ReadValue::Changes { rows, .. })) if rows.iter().any(|row| row.id == id)), "setup: the peer did not observe the {text} row {id}: {seen:?}");
            ids.push(id);
        }
        drop(outstanding);

        let mut delivered = Vec::new();
        delivered.push(bounded("first pull after the dropped wait", stream.pull(reader)).await);
        delivered.push(bounded("second pull after the dropped wait", stream.pull(reader)).await);

        // A later event must come next: a repeat of either earlier one would arrive in its place.
        let last = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"third"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        let seen = bounded("setup: peer wait", peer.pull(peer_reader)).await;
        assert!(matches!(&seen, Ok(Some(ReadValue::Changes { rows, .. })) if rows.iter().any(|row| row.id == last)), "setup: the peer did not observe the third row {last}: {seen:?}");
        ids.push(last);
        delivered.push(bounded("pull after the third write", stream.pull(reader)).await);
        notes.database.close_database().await.unwrap();

        let named: Vec<Option<Vec<(&str, &str)>>> = delivered.iter().map(|answer| match answer {
            Ok(Some(ReadValue::Changes { rows, .. })) => Some(rows.iter().map(|row| (row.model.as_str(), row.id.as_str())).collect()),
            _ => None,
        }).collect();
        let expected: Vec<_> = ids.iter().map(|id| Some(vec![("Note", id.as_str())])).collect();
        assert_eq!(named, expected, "each change must arrive once and in order after a woken wait was dropped: [first, second, third]; answers {delivered:?}");
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn change_stream_delivers_after_an_accepted_event_and_abandoned_pending_wait() {
    within(async {
        let notes = open_notes().await;
        let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::Changes);
        let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("reader refused") };
        let ready = bounded("ready", stream.pull(reader)).await;
        let first_id = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"first"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        let first = bounded("first event", stream.pull(reader)).await;

        let mut abandoned = Box::pin(stream.pull(reader));
        let pending = poll_with(abandoned.as_mut(), std::task::Waker::noop());
        let was_pending = pending.is_pending();
        drop(abandoned);

        let second_id = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"second"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        let second = bounded("second event", stream.pull(reader)).await;
        let first_row = notes.database.read_row(notes.database.session_epoch(), "Note".into(), first_id.clone()).await;
        let second_row = notes.database.read_row(notes.database.session_epoch(), "Note".into(), second_id.clone()).await;
        stream.release_reader(reader);
        notes.database.close_database().await.unwrap();

        let matches_id = |answer: &Result<Option<ReadValue>, String>, id: &str| matches!(answer, Ok(Some(ReadValue::Changes { rows, .. })) if rows.len() == 1 && rows[0].model == "Note" && rows[0].id == id);
        assert_eq!(ready, Ok(Some(ReadValue::Ready)), "initial event: {ready:?}");
        assert!(first_row.is_ok_and(|row| row.is_some()) && second_row.is_ok_and(|row| row.is_some()) && first_id != second_id, "both distinct writes must persist");
        assert!(matches_id(&first, &first_id), "first event: {first:?}");
        assert!(was_pending, "later wait completed before the second write: {pending:?}");
        assert!(matches_id(&second, &second_id), "expected first id {first_id}, second id {second_id}; first event {first:?}; next event after abandoning the wait {second:?}");
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn device_reader_keeps_delivering_local_rows_after_a_session_reset() {
    within(async {
        let notes = open_notes().await;
        let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
        let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
        let Some(ReadValue::Snapshot { revision: first, rows: held, .. }) = stream.pull(reader).await else { panic!("the stream gave no complete initial value") };
        let kept = (notes.id.clone(), vec![Cell::Text { value: "kept".into() }]);
        assert_eq!(contents(&held), [kept.clone()]);

        notes.database.session_reset().await.unwrap();
        let after_reset = notes.database.read_query(notes.database.session_epoch(), notes.query.clone()).await.map(|rows| contents(&rows));

        let added_id = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"added"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        assert_ne!(added_id, notes.id);
        let after_insert = notes.database.read_query(notes.database.session_epoch(), notes.query.clone()).await.map(|rows| contents(&rows));

        let delivery = stream.pull(reader).await;
        let delivered = match &delivery {
            Some(ReadValue::Snapshot { revision, rows, .. }) if *revision > first => Some(contents(rows)),
            Some(ReadValue::Delta { base, revision, edits, .. }) if *base == first && *revision > first => apply(held, edits).map(|rows| contents(&rows)),
            _ => None,
        };
        notes.database.close_database().await.unwrap();

        let mut expected = vec![kept.clone(), (added_id, vec![Cell::Text { value: "added".into() }])];
        expected.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(
            (after_reset, after_insert, delivered),
            (Ok(vec![kept]), Ok(expected.clone()), Some(expected)),
            "outcomes [query after reset, query after insert, list of the first delivery to the original reader]; initial revision {first}, first delivery {delivery:?}"
        );
    }).await;
}
