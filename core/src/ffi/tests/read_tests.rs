//! The values of reading through `Database`: every value is the value of the owner `Deliveries`, the bridge adds the full rows.
//! dlv_open_rows, dlv_live_read_changed (P-DLV-01, P-DLV-14): the first value is a snapshot, the next is a delta with the order of the core.

use std::sync::Arc;

use super::{Config, Database, EndCause, ReadPhase, ReadRequest, ReadStream, ReadValue, RowEdit, TestClock};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::value::ScalarKind;


async fn open() -> Arc<Database> {
    let mut note = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str).optional()]);
    note.storage = Storage::Local;
    Database::open_with_clock(Config { path: None }, crate::ffi::specs(serde_json::to_string(&vec![note]).unwrap()), crate::ffi::OpenPorts::default(), TestClock::new(1_000_000)).await.unwrap()
}

async fn next(stream: &ReadStream) -> ReadValue { crate::test_wait::within(stream.pull_next()).await.expect("a value") }

#[tokio::test(flavor = "multi_thread")]
async fn stream_admission_precedes_query_and_relation_validation() {
    let db = open().await;
    let epoch = db.session_epoch();
    let invalid = db.subscribe_values(epoch + 1, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Missing"}"#) });
    assert!(matches!(next(&invalid).await, ReadValue::Ended { cause: EndCause::SessionEnded }));
    let stream = db.subscribe_values(epoch + 1, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    assert!(matches!(stream.refresh().await, Err(super::DbError::NoSession { .. })));
    assert!(matches!(stream.load_more().await, Err(super::DbError::NoSession { .. })));
    db.close_database().await.unwrap();
    assert!(matches!(stream.refresh().await, Err(super::DbError::Closed { .. })));
    assert!(matches!(stream.load_more().await, Err(super::DbError::Closed { .. })));
}

fn ids(rows: &[super::WireRow]) -> Vec<&str> { rows.iter().map(|row| row.id.as_str()).collect() }

#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_pending_pull_cancels_the_stream() {
    let db = open().await;
    let stream = db.subscribe_values(db.session_epoch(), ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    assert!(matches!(crate::test_wait::within(stream.pull_next()).await, Some(ReadValue::Snapshot { .. })));
    let mut pending = Box::pin(stream.pull_next());
    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(pending.as_mut(), cx).is_pending())).await);
    crate::ffi::owners_drained(&db).await.unwrap();
    drop(pending);
    assert!(matches!(crate::test_wait::within(stream.pull_next()).await, Some(ReadValue::Ended { cause: EndCause::Cancelled })));
    assert!(crate::test_wait::within(stream.pull_next()).await.is_none());
    crate::test_wait::within(db.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_prop_first_value_off_caller() {
    let db = open().await;
    let epoch = db.session_epoch();
    db.create(epoch, "Note".into(), r#"{"id":"n1"}"#.into(), "{}".into()).await.unwrap();
    assert_eq!(db.db.published_revision().load(std::sync::atomic::Ordering::Acquire), db.db.revision_seq().unwrap());
    let caller = std::thread::current().id();
    db.db.read_threads.lock().unwrap().clear();
    let stream = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    let reads = db.db.read_threads.lock().unwrap().clone();
    assert!(!reads.contains(&caller), "SQLite reads must run outside the caller");
    assert!(matches!(crate::test_wait::within(stream.pull_next()).await, Some(ReadValue::Snapshot { .. })));
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_prop_resync_rejected_replacement() {
    use crate::test_wait::within;
    let db = open().await;
    let epoch = db.session_epoch();
    db.create(epoch, "Note".into(), r#"{"id":"n1"}"#.into(), "{}".into()).await.unwrap();
    for request in [
        ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) },
        ReadRequest::Entity { model: "Note".into(), id: "n1".into(), fetch: super::ReadFetch::Never },
    ] {
        let stream = db.subscribe_values(epoch, request);
        assert!(matches!(within(stream.pull_next()).await, Some(ReadValue::Snapshot { .. })));
        stream.resync();
        assert!(matches!(within(stream.pull_next()).await, Some(ReadValue::Snapshot { .. })));
        stream.resync();
        let end = within(stream.pull_next()).await;
        assert!(matches!(end, Some(ReadValue::Ended { cause: EndCause::Internal { .. } })), "{end:?}");
        assert!(within(stream.pull_next()).await.is_none());
    }
    within(db.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_prop_resync_ends() {
    let db = open().await;
    let stream = db.subscribe_values(db.session_epoch(), ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    let ReadValue::Snapshot { revision, .. } = crate::test_wait::within(stream.pull_next()).await.unwrap() else { panic!("first snapshot") };
    stream.resync();
    let ReadValue::Snapshot { revision: recovered, .. } = crate::test_wait::within(stream.pull_next()).await.unwrap() else { panic!("resync snapshot") };
    assert!(recovered >= revision);
    db.create(db.session_epoch(), "Note".into(), r#"{"id":"n1"}"#.into(), "{}".into()).await.unwrap();
    let next = crate::test_wait::within(stream.pull_next()).await;
    assert!(matches!(next, Some(ReadValue::Delta { .. } | ReadValue::Snapshot { .. })), "{next:?}");
    stream.resync();
    assert!(matches!(crate::test_wait::within(stream.pull_next()).await, Some(ReadValue::Snapshot { .. })));
    crate::test_wait::within(db.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_prop_count_stream_tape_reads_the_count() {
    let db = open().await;
    let epoch = db.session_epoch();
    let tape = Arc::new(super::tape::Tape::default());
    let _count = db.watch(ReadRequest::Count { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) }, tape.clone());
    crate::test_wait::settled(&db, "the count stream shows 0", || tape.last().is_some_and(|seen| seen.count == Some(0))).await;
    db.create(epoch, "Note".into(), r#"{"id":"n1","text":"one"}"#.into(), "{}".into()).await.unwrap();
    crate::test_wait::settled(&db, "the count stream shows 1", || tape.last().is_some_and(|seen| seen.count == Some(1))).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_prop_one_change_every_view() {
    let db = open().await;
    let epoch = db.session_epoch();
    let list = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    let count = db.subscribe_values(epoch, ReadRequest::Count { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    let entity = db.subscribe_values(epoch, ReadRequest::Entity { model: "Note".into(), id: "n1".into(), fetch: super::ReadFetch::Never });
    for stream in [&list, &count, &entity] { crate::test_wait::within(stream.pull_next()).await.unwrap(); }
    db.create(epoch, "Note".into(), r#"{"id":"n1","text":"one"}"#.into(), "{}".into()).await.unwrap();
    let list_revision = match crate::test_wait::within(list.pull_next()).await.unwrap() { ReadValue::Delta { revision, .. } | ReadValue::Snapshot { revision, .. } => revision, value => panic!("{value:?}") };
    let count_revision = match crate::test_wait::within(count.pull_next()).await.unwrap() { ReadValue::Count { revision, count: 1, .. } => revision, value => panic!("{value:?}") };
    let entity_revision = match crate::test_wait::within(entity.pull_next()).await.unwrap() { ReadValue::Delta { revision, .. } | ReadValue::Snapshot { revision, .. } => revision, value => panic!("{value:?}") };
    assert_eq!((count_revision, entity_revision), (list_revision, list_revision));
    let first_revision = list_revision;
    db.update(epoch, "Note".into(), "n1".into(), r#"{"text":"two"}"#.into(), "{}".into()).await.unwrap();
    let list_revision = match crate::test_wait::within(list.pull_next()).await.unwrap() { ReadValue::Delta { revision, edits, .. } => { assert_eq!(ids(&RowEdit::carried(&edits)), ["n1"]); revision }, ReadValue::Snapshot { revision, rows, .. } => { assert_eq!(ids(&rows), ["n1"]); revision }, value => panic!("{value:?}") };
    let entity_revision = match crate::test_wait::within(entity.pull_next()).await.unwrap() { ReadValue::Delta { revision, edits, .. } => { assert_eq!(ids(&RowEdit::carried(&edits)), ["n1"]); revision }, ReadValue::Snapshot { revision, rows, .. } => { assert_eq!(ids(&rows), ["n1"]); revision }, value => panic!("{value:?}") };
    assert!(list_revision > first_revision);
    assert_eq!(entity_revision, list_revision);
    let mut pull = Box::pin(count.pull_next());
    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(pull.as_mut(), cx).is_pending())).await);
    let life = db.life_handle();
    crate::test_wait::within(tokio::task::spawn_blocking(move || life.barrier())).await.unwrap();
    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(pull.as_mut(), cx).is_pending())).await);
    db.destroy(epoch, "Note".into(), "n1".into()).await.unwrap();
    let count_revision = match crate::test_wait::within(pull).await.unwrap() { ReadValue::Count { revision, count: 0, .. } => revision, value => panic!("{value:?}") };
    let list_revision = match crate::test_wait::within(list.pull_next()).await.unwrap() { ReadValue::Delta { revision, edits, .. } if matches!(edits.as_slice(), [RowEdit::Remove { .. }]) => revision, ReadValue::Snapshot { revision, rows, .. } if rows.is_empty() => revision, value => panic!("{value:?}") };
    let entity_revision = match crate::test_wait::within(entity.pull_next()).await.unwrap() { ReadValue::Delta { revision, edits, .. } if matches!(edits.as_slice(), [RowEdit::Remove { .. }]) => revision, ReadValue::Snapshot { revision, rows, .. } if rows.is_empty() => revision, value => panic!("{value:?}") };
    assert_eq!((list_revision, entity_revision), (count_revision, count_revision));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_list_stream_gives_a_snapshot_then_a_delta_with_the_final_order() {
    let db = open().await;
    let epoch = db.session_epoch();
    db.create(epoch, "Note".into(), r#"{"id":"n1","text":"one"}"#.into(), "{}".into()).await.unwrap();
    let stream = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    let ReadValue::Snapshot { revision, rows, state, .. } = next(&stream).await else { panic!("the first value is a snapshot") };
    assert_eq!(ids(&rows), ["n1"]);
    assert_eq!(state.phase, ReadPhase::Loaded, "a local list has no window to load: it is loaded at once");
    db.create(epoch, "Note".into(), r#"{"id":"n2","text":"two"}"#.into(), "{}".into()).await.unwrap();
    let ReadValue::Delta { base, edits, .. } = next(&stream).await else { panic!("the next value is a delta") };
    assert_eq!(base, revision);
    assert_eq!((edits.len(), ids(&RowEdit::carried(&edits))), (1, vec!["n2"]), "only the new row travels");
    assert!(matches!(edits[0], RowEdit::Insert { index: 1, .. }), "with its place in the list: {edits:?}");
    stream.cancel().await;
    assert!(matches!(next(&stream).await, ReadValue::Ended { cause: EndCause::Cancelled }));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_changes_its_place_arrives_as_a_move_and_its_new_values() {
    let db = open().await;
    let epoch = db.session_epoch();
    for (id, text) in [("n1", "b"), ("n2", "c")] {
        db.create(epoch, "Note".into(), format!(r#"{{"id":"{id}","text":"{text}"}}"#), "{}".into()).await.unwrap();
    }
    let stream = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note","order":[{"field":"text","direction":"asc"}]}"#) });
    let ReadValue::Snapshot { mut rows, .. } = next(&stream).await else { panic!("the first value is a snapshot") };
    assert_eq!(ids(&rows), ["n1", "n2"]);
    db.update(epoch, "Note".into(), "n1".into(), r#"{"text":"d"}"#.into(), "{}".into()).await.unwrap();
    let ReadValue::Delta { edits, .. } = next(&stream).await else { panic!("the next value is a delta") };
    assert!(matches!(edits.as_slice(), [RowEdit::Move { .. }, RowEdit::Rewrite { index: 1, .. }]), "{edits:?}");
    RowEdit::replay(&mut rows, &edits);
    assert_eq!(ids(&rows), ["n2", "n1"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_enters_the_middle_of_the_list_arrives_with_its_index() {
    let db = open().await;
    let epoch = db.session_epoch();
    for (id, text) in [("n1", "b"), ("n3", "d")] {
        db.create(epoch, "Note".into(), format!(r#"{{"id":"{id}","text":"{text}"}}"#), "{}".into()).await.unwrap();
    }
    let stream = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note","order":[{"field":"text","direction":"asc"}]}"#) });
    let ReadValue::Snapshot { mut rows, .. } = next(&stream).await else { panic!("the first value is a snapshot") };
    for (id, text, index, expected) in [("n2", "c", 1, vec!["n1", "n2", "n3"]), ("n0", "a", 0, vec!["n0", "n1", "n2", "n3"])] {
        db.create(epoch, "Note".into(), format!(r#"{{"id":"{id}","text":"{text}"}}"#), "{}".into()).await.unwrap();
        let ReadValue::Delta { edits, .. } = next(&stream).await else { panic!("the next value is a delta") };
        assert!(matches!(edits.as_slice(), [RowEdit::Insert { index: at, row }] if *at == index && row.id == id), "{edits:?}");
        RowEdit::replay(&mut rows, &edits);
        assert_eq!(ids(&rows), expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_held_across_close_gets_one_ended_then_nothing() {
    let db = open().await;
    let stream = db.subscribe_values(db.session_epoch(), ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    let ReadValue::Snapshot { .. } = next(&stream).await else { panic!("the first value is a snapshot") };
    db.close_database().await.unwrap();
    assert!(matches!(next(&stream).await, ReadValue::Ended { cause: EndCause::Closed }));
    assert!(crate::test_wait::within(stream.pull_next()).await.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_cannot_be_read_or_subscribed_ends_with_its_cause() {
    let db = open().await;
    let epoch = db.session_epoch();
    let ghost = db.subscribe_values(epoch, ReadRequest::Entity { model: "Ghost".into(), id: "g1".into(), fetch: super::ReadFetch::Never });
    assert!(matches!(next(&ghost).await, ReadValue::Ended { cause: EndCause::Invalid { .. } }));
    let events = db.subscribe_values(epoch, ReadRequest::Events { model: "Note".into() });
    let value = next(&events).await;
    assert!(matches!(value, ReadValue::Ended { .. }), "no subscription can open here: the stream ends with its cause instead of waiting: {value:?}");
}

/// Requirement: P-DATA-91, a query window of `limit` rows after `offset` rows in `order`.
/// Observable: the rows of the snapshot, the edits of the delta after a row enters the window, the count, the end of a stream with a bad window. Assert: the window rows, at most `limit`, the entering row as `Insert` and the pushed out row as `Remove`, a count of all rows, `Ended(Invalid)` for `limit` 0 and a negative `offset`.
#[tokio::test(flavor = "multi_thread")]
async fn data_query_limit_offset() {
    let db = open().await;
    let epoch = db.session_epoch();
    for (id, text) in [("n1", "a"), ("n2", "b"), ("n3", "c"), ("n4", "d")] {
        db.create(epoch, "Note".into(), format!(r#"{{"id":"{id}","text":"{text}"}}"#), "{}".into()).await.unwrap();
    }
    let window = r#"{"model":"Note","order":[{"field":"text","direction":"asc"}],"limit":2,"offset":1}"#;
    let list = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(window) });
    let count = db.subscribe_values(epoch, ReadRequest::Count { query: crate::ffi::QuerySpec::json(window) });
    let ReadValue::Snapshot { mut rows, .. } = next(&list).await else { panic!("the first value is a snapshot") };
    assert_eq!(ids(&rows), ["n2", "n3"]);
    assert!(matches!(next(&count).await, ReadValue::Count { count: 4, .. }));
    db.create(epoch, "Note".into(), r#"{"id":"n5","text":"ab"}"#.into(), "{}".into()).await.unwrap();
    let ReadValue::Delta { edits, .. } = next(&list).await else { panic!("the next value is a delta") };
    assert!(edits.iter().any(|edit| matches!(edit, RowEdit::Insert { row, .. } if row.id == "n5")), "{edits:?}");
    assert!(edits.iter().any(|edit| matches!(edit, RowEdit::Remove { id, .. } if id == "n3")), "{edits:?}");
    RowEdit::replay(&mut rows, &edits);
    assert_eq!(ids(&rows), ["n5", "n2"]);
    assert!(matches!(next(&count).await, ReadValue::Count { count: 5, .. }));
    let stream = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note","limit":0}"#) });
    assert!(matches!(next(&stream).await, ReadValue::Ended { cause: EndCause::Invalid { .. } }), "a zero limit");
    crate::test_wait::within(db.close_database()).await.unwrap();
}

async fn settled(db: &Arc<Database>) {
    let life = db.life_handle();
    crate::test_wait::within(tokio::task::spawn_blocking(move || life.barrier())).await.unwrap();
}

fn delta_at(value: ReadValue) -> (i64, i64) {
    match value {
        ReadValue::Delta { base, revision, edits, .. } => { assert_eq!(ids(&RowEdit::carried(&edits)), ["n1"]); (base, revision) }
        other => panic!("a delta of n1 expected: {other:?}"),
    }
}

/// dlv_live_read_unacknowledged (P-DLV-17): a reader that pulls after a second commit takes one delta at the revision of the last commit, a reader that pulled between the commits saw both revisions: lists of one row differ in the first revision of a change and end on one.
#[tokio::test(flavor = "multi_thread")]
async fn a_pull_after_a_second_commit_takes_one_delta_at_the_last_revision() {
    let db = open().await;
    let epoch = db.session_epoch();
    db.create(epoch, "Note".into(), r#"{"id":"n1","text":"one"}"#.into(), "{}".into()).await.unwrap();
    let query = || ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) };
    let (early, late) = (db.subscribe_values(epoch, query()), db.subscribe_values(epoch, query()));
    for stream in [&early, &late] { assert!(matches!(crate::test_wait::within(stream.pull_next()).await, Some(ReadValue::Snapshot { .. }))); }

    db.update(epoch, "Note".into(), "n1".into(), r#"{"text":"two"}"#.into(), "{}".into()).await.unwrap();
    settled(&db).await;
    let (base, first) = delta_at(crate::test_wait::within(early.pull_next()).await.unwrap());
    db.update(epoch, "Note".into(), "n1".into(), r#"{"text":"three"}"#.into(), "{}".into()).await.unwrap();
    settled(&db).await;

    let (late_base, last) = delta_at(crate::test_wait::within(late.pull_next()).await.unwrap());
    let (early_base, early_last) = delta_at(crate::test_wait::within(early.pull_next()).await.unwrap());
    assert!(first > base && last > first, "two commits, two revisions: {base} {first} {last}");
    assert_eq!((late_base, early_base, early_last), (base, first, last), "the late reader skipped the revision between: one delta from the snapshot to the last commit");
}
