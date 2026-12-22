use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use serde_json::json;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use super::open_slot::OpenSlot;
use super::tape::Rows;
use super::wire::Cell;
use super::{Config, Database, DbError, EndCause, ReadRequest, ReadValue};
use crate::runtime::{Clock, ManualClock};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::{settled, within, within_named};
use crate::transport::MockTransport;
use crate::value::ScalarKind;

fn config() -> Config { Config { path: None } }

pub(super) async fn local_notes() -> Arc<Database> { local_notes_at(config()).await }

async fn local_notes_at(config: Config) -> Arc<Database> {
    let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
    model.storage = Storage::Local;
    Database::open(config, crate::ffi::specs(serde_json::to_string(&vec![model]).unwrap()), crate::ffi::OpenPorts::default()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_overlapping_local_writes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("notes.sqlite").to_string_lossy().into_owned();
    let at = || Config { path: Some(path.clone()) };
    let database = within_named(2, "the first open did not answer", local_notes_at(at())).await;
    let epoch = database.session_epoch();
    let (polled, mut polls) = mpsc::unbounded_channel();
    let (answer, mut answers) = mpsc::unbounded_channel();
    let mut held = JoinSet::new();
    for number in 0..16 {
        let (writing, polled, answer) = (database.clone(), polled.clone(), answer.clone());
        let task = async move {
            let mut write = pin!(writing.create(epoch, "Note".into(), format!(r#"{{"text":"{number}"}}"#), "{}".into()));
            let first = poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx))).await;
            let _ = polled.send(first.is_pending());
            let ended = match first { Poll::Ready(ended) => ended, Poll::Pending => write.await };
            let _ = answer.send((number, ended));
        };
        if number % 2 == 0 { held.spawn(task); } else { drop(tokio::spawn(task)); }
    }
    drop((polled, answer));
    let in_flight = within_named(2, "a write did not get its first poll", async {
        let mut in_flight = 0;
        for _ in 0..16 { in_flight += usize::from(within(polls.recv()).await.expect("a write task ended before its first poll")); }
        in_flight
    }).await;
    assert!(in_flight > 0, "no write was in flight when the close started");
    within_named(4, "close_database did not answer with writes in flight", database.close_database()).await.unwrap();
    let ended = within_named(3, "a write did not answer after the close", async {
        let mut ended = Vec::new();
        while let Some(one) = within(answers.recv()).await { ended.push(one); }
        held.join_all().await;
        ended
    }).await;
    assert_eq!(ended.len(), 16);
    let mut saved: Vec<(i32, String)> = ended.into_iter().filter_map(|(number, ended)| match ended {
        Ok(receipt) => Some((number, receipt.optimistic_value.expect("a saved write shows its row").id)),
        Err(DbError::Closed { .. }) => None,
        Err(error) => panic!("write {number} ended neither saved nor Closed: {error:?}"),
    }).collect();
    drop(database);
    let reopened = within_named(2, "the open after the close did not answer", local_notes_at(at())).await;
    let epoch = reopened.session_epoch();
    let written = within_named(2, "a write after the reopen did not answer", reopened.create(epoch, "Note".into(), r#"{"text":"16"}"#.into(), "{}".into())).await.unwrap();
    saved.push((16, written.optimistic_value.expect("a saved write shows its row").id));
    within_named(3, "the reads after the reopen did not answer", async {
        for (number, id) in saved {
            let row = reopened.read_row(epoch, "Note".into(), id).await.unwrap().unwrap_or_else(|| panic!("the saved write {number} is lost"));
            assert!(row.cells.contains(&Cell::Text { value: number.to_string() }), "write {number} reads {:?}", row.cells);
        }
    }).await;
}

pub(in super::super) async fn with_transport(clock: Arc<dyn Clock>) -> (Arc<Database>, Arc<MockTransport>) {
    let transport = Arc::new(MockTransport::new());
    let mut notice = ModelSpec::new("Notice", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    notice.listens.push(serde_json::from_value(json!({"subscription":"Signal"})).unwrap());
    let wired = transport.clone();
    let database = Database::start_with(config(), crate::ffi::specs(serde_json::to_string(&vec![notice]).unwrap()), clock, move |db, _| {
        super::signed_session_tests::signed_session(db);
        Ok(super::database::Wiring { transport: Some(wired), encrypted: None, cable: None, seal: None })
    }).unwrap();
    database.partial_operations.store(true, std::sync::atomic::Ordering::SeqCst);
    database.register_operations(r#"[{"name":"Signal","document":"subscription Signal { signal { id } }","rootPath":"signal"}]"#.into()).await.unwrap();
    (database, transport)
}

#[tokio::test]
async fn closing_the_database_ends_every_open_stream_with_closed_and_a_late_stream_too() {
    let database = local_notes().await;
    let rows = Arc::new(Rows::default());
    let _live = database.watch_query(r#"{"model":"Note"}"#, rows.clone());
    settled(&database, "the first snapshot of a local list", || rows.last().is_some()).await;
    database.close_now();
    settled(&database, "the list ended", || !rows.ended().is_empty()).await;
    assert_eq!(rows.ended(), vec![EndCause::Closed]);
    let late = Arc::new(Rows::default());
    database.watch_query(r#"{"model":"Note"}"#, late.clone());
    settled(&database, "a stream opened after the close ended", || !late.ended().is_empty()).await;
    assert_eq!(late.ended(), vec![EndCause::Closed]);
    assert_eq!(database.stream_census().open, 0);
}

#[tokio::test]
async fn close_releases_old_engine() {
    let clock = Arc::new(ManualClock::new(std::time::Duration::from_secs(1)));
    let (database, transport) = with_transport(clock.clone()).await;
    let slot = OpenSlot::new();
    database.hold(slot.acquire().unwrap());
    let sink = database.online_sink().unwrap();
    let owner = Arc::downgrade(&database.life);
    let owners = database.life.owners_handle();
    database.close_database().await.unwrap();
    sink.set_online(false);
    let reopened = slot.acquire();
    assert!(reopened.is_ok(), "the slot is free after the close");
    assert!(matches!(slot.acquire(), Err(DbError::Invalid { .. })), "and has exactly one owner after the reopen");
    drop(database);
    settled(&owners, "the old database has no owner while the platform still holds the sink", || owner.upgrade().is_none()).await;
    let requests = transport.call_count("Signal");
    clock.advance(std::time::Duration::from_secs(3600));
    assert_eq!(transport.call_count("Signal"), requests, "advancing the clock starts no old work");
    let upstream = Arc::downgrade(&transport);
    drop(transport);
    assert!(upstream.upgrade().is_none(), "the closed database retained the transport after its owners stopped");
    drop(sink);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_close_succeeds_and_the_slot_frees_once() {
    let database = local_notes().await;
    let slot = OpenSlot::new();
    database.hold(slot.acquire().unwrap());
    database.close_database().await.unwrap();
    database.close_database().await.unwrap();
    assert!(slot.acquire().is_ok(), "the slot stayed taken after the close finished");
}

#[tokio::test]
async fn life_closed_stream_releases_store() {
    let database = local_notes().await;
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Note"}"#) });
    let gate = Arc::downgrade(database.life.gate());
    let (store, life) = (Arc::downgrade(&database.db), Arc::downgrade(&database.life));
    let owners = database.life.owners_handle();
    database.close_database().await.unwrap();
    drop(database);
    settled(&owners, "a live stream keeps neither the store nor the life of a closed database", || store.upgrade().is_none() && life.upgrade().is_none()).await;
    assert!(gate.upgrade().is_none(), "a closed reader retained the epoch gate after its owners stopped");
    assert!(matches!(stream.refresh().await, Err(DbError::Closed { .. })));
    assert!(matches!(stream.load_more().await, Err(DbError::Closed { .. })));
    let mut last = None;
    while let Some(value) = stream.pull_next().await { last = Some(value); }
    assert!(matches!(last, Some(ReadValue::Ended { cause: EndCause::Closed })));
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_an_in_memory_database_removes_its_scratch_directory() {
    let database = local_notes().await;
    let stored = database.db.files().write("f1", b"bytes").unwrap();
    let scratch = stored.parent().unwrap().to_path_buf();
    assert!(stored.exists());
    database.close_database().await.unwrap();
    assert!(!scratch.exists(), "the scratch directory outlived the close");
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_an_on_disk_database_keeps_its_files_directory() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("kept.sqlite");
    let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    model.storage = Storage::Local;
    let config = Config { path: Some(path.to_string_lossy().into_owned()) };
    let database = Database::open(config, crate::ffi::specs(serde_json::to_string(&vec![model]).unwrap()), crate::ffi::OpenPorts::default()).await.unwrap();
    let stored = database.db.files().write("f1", b"bytes").unwrap();
    database.close_database().await.unwrap();
    assert!(stored.exists(), "an on-disk database lost its file at the close");
}
