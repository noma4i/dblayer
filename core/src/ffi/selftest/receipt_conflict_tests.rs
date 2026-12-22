//! Write receipts: a conflict answered with `none` renumbers the same write, at most 3 times in a row; `done` and `unknown` settle it.
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{json, Value};
use tokio::sync::oneshot;

use super::bridge_support_tests::group;
use super::rig_models::{plain_models, plain_operations};
use super::rig_tests::{bound, Gate, Switchable, World};
use crate::ffi::{Config, Database, DbError, EncryptedHttp, EncryptedSessionOperation, FetchPorts, OnlineSink, OpenDatabase, OpenOptions, OpenPorts, OperationInfo, OperationQueueStatus, PlatformObserver, ReadRequest, ReadValue, TestClock};
use crate::transport::encrypted::tests::bootstrap_tests::reply_with;
use crate::transport::encrypted::tests::fake_server_tests::{decrypt_request, seal_response};
use crate::test_wait::signalled;
use crate::transport::SessionCode;

const WRITE: &str = "UnregisterDevice";

struct Online;
impl PlatformObserver for Online {
    fn start(&self, sink: Arc<OnlineSink>) { sink.set_online(true); }
    fn stop(&self) {}
}

/// Announces receipts at bootstrap and refuses the first `conflicts` pairs of the write with a cursor 2 ahead of the pair.
/// The refusal carries `receipt` and the envelope sequence `outer`.
/// With `spent` set, a repeated pair is answered at its own sequence with that receipt, without data.
struct ConflictHttp {
    world: Arc<World>,
    conflicts: AtomicUsize,
    receipt: &'static str,
    outer: Option<i64>,
    spent: OnceLock<&'static str>,
    rejected_third: OnceLock<&'static str>,
    sent: Mutex<Vec<Value>>,
    refreshed: OnceLock<&'static str>,
    configs: Mutex<Vec<Value>>,
    fetched: tokio::sync::Notify,
    held_refresh: OnceLock<(Arc<Gate>, Mutex<Option<oneshot::Sender<()>>>)>,
    credentials: Arc<crate::ffi::tests::session_guards_tests::WatchedHeld>,
}

#[async_trait::async_trait]
impl EncryptedHttp for ConflictHttp {
    fn app_headers(&self) -> std::collections::HashMap<String, String> { Default::default() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: crate::transport::HttpRequest) -> crate::transport::RawOutcome {
        if request.author == crate::transport::Author::Bootstrap {
            let plain = decrypt_request(&request.body).unwrap();
            let earlier = {
                let mut configs = self.configs.lock().unwrap();
                configs.push(plain.clone());
                configs.len() - 1
            };
            let epoch = self.refreshed.get().copied().filter(|_| earlier > 0).unwrap_or("server-a");
            let answer = reply_with(&plain, move |response| {
                response["body"]["writeReceipts"] = json!(1);
                response["body"]["epoch"] = json!(epoch);
            });
            self.fetched.notify_waiters();
            if let Some((gate, alive)) = self.held_refresh.get().filter(|_| earlier == 1) {
                // The sender lives as long as this request future.
                let _alive = alive.lock().unwrap().take();
                gate.pass().await;
            }
            return crate::transport::RawOutcome::response(answer.status, answer.body);
        }
        let envelope = decrypt_request(&request.body).unwrap();
        if request.operation != WRITE && envelope["body"]["operationName"] != "CreateGroup" {
            return EncryptedHttp::send(self.world.as_ref(), request).await;
        }
        let pair = {
            let mut sent = self.sent.lock().unwrap();
            sent.push(envelope.clone());
            sent.len()
        };
        let sequence = envelope["sequence"].as_i64().unwrap();
        if let Some(marker) = self.rejected_third.get().filter(|_| pair == 3) {
            let body = json!({"errors": [{"message": marker, "extensions": {"code": "FORBIDDEN"}}]});
            return crate::transport::RawOutcome::response(200, seal_response(&envelope, Some(sequence), body));
        }
        let conflict = self.conflicts.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok();
        let answer = if conflict {
            let mut body = json!({"error": "SEQUENCE_CONFLICT", "serverSequence": sequence + 2, "receipt": self.receipt});
            if self.receipt == "done" { body["receiptIds"] = json!([]); }
            seal_response(&envelope, self.outer, body)
        } else if let Some(&receipt) = self.spent.get().filter(|_| envelope["body"]["receipt"]["repeat"] == true) {
            let mut body = json!({"receipt": receipt, "serverSequence": sequence});
            if receipt == "done" { body["receiptIds"] = json!(["row-1"]); }
            seal_response(&envelope, Some(sequence), body)
        } else {
            seal_response(&envelope, Some(sequence), json!({"data": {"unregisterDevice": {"ok": true}}}))
        };
        crate::transport::RawOutcome::response(200, answer)
    }
}

async fn signed_in(conflicts: usize) -> (Arc<Database>, Arc<ConflictHttp>) {
    answering(conflicts, "none", None).await
}

async fn answering(conflicts: usize, receipt: &'static str, outer: Option<i64>) -> (Arc<Database>, Arc<ConflictHttp>) {
    answering_on(None, conflicts, receipt, outer).await
}

async fn answering_on(path: Option<&Path>, conflicts: usize, receipt: &'static str, outer: Option<i64>) -> (Arc<Database>, Arc<ConflictHttp>) {
    let world = World::new("server", "A", true);
    let http = Arc::new(ConflictHttp { world, conflicts: conflicts.into(), receipt, outer, spent: Default::default(), rejected_third: Default::default(), sent: Default::default(), refreshed: Default::default(), configs: Default::default(), fetched: Default::default(), held_refresh: Default::default(), credentials: Default::default() });
    let database = launch(&http, path).await;
    bound(database.session_call("login_link".into(), json!({"account": "A"}).to_string())).await.unwrap();
    (database, http)
}

/// One application start: a fresh clock and config cache over the same server, credential store and database file.
async fn launch(http: &Arc<ConflictHttp>, path: Option<&Path>) -> Arc<Database> {
    let mut config = crate::transport::encrypted::tests::protocol_tests::config();
    config.endpoints.session_operations.insert("login_link".into(), EncryptedSessionOperation { path: "/api/auth/login_link".into(), class: crate::transport::EncryptedOperationClass::Authenticated });
    let clock = TestClock::new(1_000_000);
    let fetch = FetchPorts { http: http.clone(), retries: None, observers: Some(Arc::new(Online)) };
    bound(crate::ffi::fetch_server_config_with_clock(config.clone(), crate::transport::AppPlatform::Ios, "3.8.0".into(), Some("120".into()), fetch, clock.clone())).await.unwrap();
    let ports = OpenPorts { partial_operations: true, transport: Some(Switchable::new(Some(http.world.clone()), false)), encrypted: Some(config), credentials: Some(http.credentials.clone()), http: Some(http.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
    let opener = OpenDatabase::new();
    let path = path.map(|path| path.to_string_lossy().into_owned());
    let database = bound(opener.open_with_clock(Config { path }, crate::ffi::specs(plain_models()), ports, clock, OpenOptions::default(), None)).await.unwrap();
    bound(database.register_operations(plain_operations())).await.unwrap();
    bound(database.set_online(true)).await.unwrap();
    database
}

async fn write(database: &Database) -> Result<String, DbError> {
    bound(database.run(database.session_epoch(), WRITE.into(), "{}".into())).await
}

fn sent(http: &ConflictHttp) -> Vec<Value> { http.sent.lock().unwrap().clone() }

fn receipt_id(envelope: &Value) -> String {
    let id = envelope["body"]["receipt"]["id"].as_str().unwrap_or_else(|| panic!("the write carries no receipt: {}", envelope["body"]));
    assert_eq!(uuid::Uuid::parse_str(id).map(|uuid| uuid.get_version_num()), Ok(4), "{id}");
    id.into()
}

/// The next pair of the same write: number after the server cursor, new wire identity, same receipt id, epoch and body.
fn assert_renumbered(before: &Value, after: &Value) {
    assert_eq!(after["sequence"].as_i64(), before["sequence"].as_i64().map(|sequence| sequence + 3));
    assert_ne!(after["requestId"], before["requestId"]);
    let mut expected = before["body"].clone();
    expected["receipt"]["repeat"] = json!(true);
    assert_eq!(after["body"], expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_without_a_receipt_renumbers_the_same_write() {
    let (database, http) = signed_in(1).await;
    let first = write(&database).await;
    assert!(first.is_ok(), "{first:?}");
    let pairs = sent(&http);
    assert_eq!(pairs.len(), 2);
    let id = receipt_id(&pairs[0]);
    assert_eq!(pairs[0]["body"]["receipt"], json!({"id": id, "epoch": "server-a", "repeat": false}));
    assert_renumbered(&pairs[0], &pairs[1]);

    let next = write(&database).await;
    assert!(next.is_ok(), "{next:?}");
    let pairs = sent(&http);
    assert_eq!(pairs.len(), 3);
    assert_eq!(pairs[2]["sequence"].as_i64(), pairs[1]["sequence"].as_i64().map(|sequence| sequence + 1));
    let next_id = receipt_id(&pairs[2]);
    assert_ne!(next_id, id);
    assert_eq!(pairs[2]["body"]["receipt"], json!({"id": next_id, "epoch": "server-a", "repeat": false}));
    bound(database.close_database()).await.unwrap();
    assert_eq!(sent(&http).len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fourth_conflict_in_a_row_stops_the_writes() {
    let (database, http) = signed_in(usize::MAX).await;
    let stopped = write(&database).await;
    assert!(stopped.is_err(), "{stopped:?}");
    let pairs = sent(&http);
    assert_eq!(pairs.len(), 4, "the write and 3 renumberings: {stopped:?}");
    let id = receipt_id(&pairs[0]);
    assert_eq!(pairs[0]["body"]["receipt"], json!({"id": id, "epoch": "server-a", "repeat": false}));
    assert_renumbered(&pairs[0], &pairs[1]);
    for step in pairs[1..].windows(2) { assert_renumbered(&step[0], &step[1]); }

    let refused = write(&database).await;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(sent(&http).len(), 4);
    bound(database.close_database()).await.unwrap();
    assert_eq!(sent(&http).len(), 4);
}

/// `done` reports the returned ids, `unknown` reports an unconfirmed write.
fn assert_outcome(result: &Result<String, DbError>, receipt: &str, ids: &[&str]) {
    match (receipt, result) {
        ("done", Err(DbError::CompletedWithoutData { receipt_ids })) => assert_eq!(receipt_ids, ids),
        ("unknown", Err(DbError::Unconfirmed)) => {}
        _ => panic!("{receipt}: {result:?}"),
    }
}

/// The settled write fails without data, and the next action starts after the server cursor of the conflict.
async fn assert_settles(receipt: &'static str) {
    let (database, http) = answering(1, receipt, None).await;
    let settled = write(&database).await;
    assert_outcome(&settled, receipt, &[]);

    let next = write(&database).await;
    assert!(next.is_ok(), "{receipt}: {next:?}");
    let pairs = sent(&http);
    assert_eq!(pairs.len(), 2, "{receipt}");
    assert_eq!(pairs[1]["sequence"].as_i64(), pairs[0]["sequence"].as_i64().map(|sequence| sequence + 3), "{receipt}");
    let next_id = receipt_id(&pairs[1]);
    assert_ne!(next_id, receipt_id(&pairs[0]), "{receipt}");
    assert_eq!(pairs[1]["body"]["receipt"], json!({"id": next_id, "epoch": "server-a", "repeat": false}), "{receipt}");
    if receipt == "done" {
        bound(crate::ffi::settled(&database)).await.unwrap();
        assert_eq!(http.configs.lock().unwrap().len(), 1, "done asks for no config");
    }
    bound(database.close_database()).await.unwrap();
    assert_eq!(sent(&http).len(), 2, "{receipt}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_done_receipt_on_a_conflict_settles_the_write() {
    assert_settles("done").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_receipt_on_a_conflict_settles_the_write() {
    assert_settles("unknown").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_unknown_refresh_gives_the_next_write_the_new_epoch() {
    let (database, http) = answering(1, "unknown", None).await;
    http.refreshed.set("server-b").unwrap();
    let settled = write(&database).await;
    assert!(matches!(settled, Err(DbError::Unconfirmed)), "{settled:?}");

    bound(signalled(&http.fetched, "the config refresh after unknown", || http.configs.lock().unwrap().len() == 2)).await;
    bound(crate::ffi::settled(&database)).await.unwrap();
    let configs = http.configs.lock().unwrap().clone();
    let release = json!({"platform": "ios", "version": "3.8.0", "build": "120"});
    assert_eq!(configs[0]["body"], release);
    assert_eq!(configs[1]["body"], release);

    let next = write(&database).await;
    assert!(next.is_ok(), "{next:?}");
    let pairs = sent(&http);
    assert_eq!(pairs.len(), 2);
    let next_id = receipt_id(&pairs[1]);
    assert_eq!(pairs[1]["body"]["receipt"], json!({"id": next_id, "epoch": "server-b", "repeat": false}));
    bound(database.close_database()).await.unwrap();
    assert_eq!(http.configs.lock().unwrap().len(), 2);
}

async fn operations(database: &Database) -> Vec<OperationInfo> {
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
    let items = match bound(stream.pull_next()).await {
        Some(ReadValue::Operations { items, .. }) => items,
        other => panic!("the operation queue ended: {other:?}"),
    };
    bound(stream.cancel()).await;
    items
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_consent_repeats_the_original_key() {
    let (database, http) = answering(1, "unknown", None).await;
    http.refreshed.set("server-b").unwrap();
    http.spent.set("done").unwrap();
    let epoch = database.session_epoch();
    let (values, args) = group("g");
    let accepted = bound(database.create(epoch, "Group".into(), values, args)).await.unwrap();
    let unconfirmed = bound(database.confirmed(accepted.clone(), false)).await;
    assert!(matches!(unconfirmed, Err(DbError::Unconfirmed)), "{unconfirmed:?}");
    bound(signalled(&http.fetched, "the config refresh after unknown", || http.configs.lock().unwrap().len() == 2)).await;
    bound(crate::ffi::settled(&database)).await.unwrap();
    let items = operations(&database).await;
    assert_eq!(items.len(), 1, "{items:?}");
    let item = &items[0];
    assert_eq!(item.status, OperationQueueStatus::Unconfirmed);
    assert_eq!(sent(&http).len(), 1);

    let (one, other) = bound(async { tokio::join!(database.send_again(epoch, item.seq, item.key.clone()), database.send_again(epoch, item.seq, item.key.clone())) }).await;
    assert_ne!(one.is_ok(), other.is_ok(), "exactly one consent is accepted: {one:?} {other:?}");
    let repeat = one.or(other).unwrap();
    let done = bound(database.confirmed(repeat, false)).await;
    assert!(matches!(&done, Err(DbError::CompletedWithoutData { receipt_ids }) if receipt_ids == &["row-1"]), "{done:?}");
    let original = bound(database.confirmed(accepted, false)).await;
    assert!(matches!(original, Err(DbError::Unconfirmed)), "the receipt of the first cycle keeps its outcome: {original:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();
    assert!(operations(&database).await.is_empty());

    let pairs = sent(&http);
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[1]["body"]["variables"], pairs[0]["body"]["variables"]);
    assert_eq!(pairs[0]["body"]["receipt"], json!({"id": item.key, "epoch": "server-a", "repeat": false}));
    assert_eq!(pairs[1]["body"]["receipt"], json!({"id": item.key, "epoch": "server-a", "repeat": true}));

    let stale = bound(database.send_again(epoch, item.seq, item.key.clone())).await;
    assert!(stale.is_err(), "{stale:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();
    bound(database.close_database()).await.unwrap();
    assert_eq!(sent(&http).len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_consent_replaces_key_once() {
    assert_replaces_key_once(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_consent_after_reopen_replaces_key_once() {
    assert_replaces_key_once(true).await;
}

/// With `reopen` set, the application restarts between the first unknown and the consent.
async fn assert_replaces_key_once(reopen: bool) {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("receipts.sqlite");
    let path = reopen.then_some(file.as_path());
    let (mut database, http) = answering_on(path, 3, "unknown", None).await;
    http.refreshed.set("server-b").unwrap();
    let mut epoch = database.session_epoch();
    let (values, args) = group("g");
    let accepted = bound(database.create(epoch, "Group".into(), values, args)).await.unwrap();
    let unconfirmed = bound(database.confirmed(accepted.clone(), false)).await;
    assert!(matches!(unconfirmed, Err(DbError::Unconfirmed)), "{unconfirmed:?}");
    bound(signalled(&http.fetched, "the config refresh after unknown", || http.configs.lock().unwrap().len() == 2)).await;
    bound(crate::ffi::settled(&database)).await.unwrap();
    let original = operations(&database).await.remove(0);
    if reopen {
        bound(database.close_database()).await.unwrap();
        database = launch(&http, path).await;
        bound(crate::ffi::settled(&database)).await.unwrap();
        epoch = database.session_epoch();
        let kept = operations(&database).await;
        assert_eq!(kept.len(), 1, "{kept:?}");
        assert_eq!((kept[0].seq, &kept[0].key, &kept[0].row_id, kept[0].status), (original.seq, &original.key, &original.row_id, OperationQueueStatus::Unconfirmed));
        assert_eq!(sent(&http).len(), 1, "the restart sends nothing");
    }
    let repeat = bound(database.send_again(epoch, original.seq, original.key.clone())).await.unwrap();
    let replacement = bound(database.confirmed(repeat, false)).await;
    assert!(matches!(replacement, Err(DbError::Unconfirmed)), "the replacement ended unknown: {replacement:?}");
    if !reopen {
        let first = bound(database.confirmed(accepted, false)).await;
        assert!(matches!(first, Err(DbError::Unconfirmed)), "the receipt of the first cycle keeps its outcome: {first:?}");
    }
    bound(crate::ffi::settled(&database)).await.unwrap();

    let items = operations(&database).await;
    assert_eq!(items.len(), 1, "{items:?}");
    let item = &items[0];
    let pairs = sent(&http);
    let receipts: Vec<Value> = pairs.iter().map(|pair| pair["body"]["receipt"].clone()).collect();
    let expected = [(&original.key, "server-a", false), (&original.key, "server-a", true), (&item.key, "server-b", false)].map(|(id, epoch, repeat)| json!({"id": id, "epoch": epoch, "repeat": repeat}));
    assert_eq!(receipts, expected, "original key {}, key now {}", original.key, item.key);
    assert_ne!(item.key, original.key);
    assert_eq!((item.seq, &item.row_id, item.status), (original.seq, &original.row_id, OperationQueueStatus::Unconfirmed));
    assert!(pairs.iter().all(|pair| pair["body"]["variables"] == pairs[0]["body"]["variables"]), "{pairs:?}");

    let stale = bound(database.send_again(epoch, original.seq, original.key.clone())).await;
    assert!(stale.is_err(), "{stale:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!(operations(&database).await, items);
    bound(database.close_database()).await.unwrap();
    assert_eq!(sent(&http).len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_consent_replacement_refusal() {
    const MARKER: &str = "refused-marker-5c1e";
    let (database, http) = answering(2, "unknown", None).await;
    http.refreshed.set("server-b").unwrap();
    http.rejected_third.set(MARKER).unwrap();
    let epoch = database.session_epoch();
    let (values, args) = group("g");
    let accepted = bound(database.create(epoch, "Group".into(), values, args)).await.unwrap();
    let unconfirmed = bound(database.confirmed(accepted, false)).await;
    assert!(matches!(unconfirmed, Err(DbError::Unconfirmed)), "{unconfirmed:?}");
    bound(signalled(&http.fetched, "the config refresh after unknown", || http.configs.lock().unwrap().len() == 2)).await;
    bound(crate::ffi::settled(&database)).await.unwrap();
    let original = operations(&database).await.remove(0);
    assert_eq!(original.status, OperationQueueStatus::Unconfirmed);

    let repeat = bound(database.send_again(epoch, original.seq, original.key.clone())).await.unwrap();
    let outcome = bound(database.confirmed(repeat, false)).await;
    assert!(matches!(&outcome, Err(DbError::Rejected { failure, kept: false }) if failure.kind == "rejected" && failure.message == MARKER), "{outcome:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();
    assert!(operations(&database).await.is_empty());
    let receipts: Vec<Value> = sent(&http).iter().map(|pair| pair["body"]["receipt"].clone()).collect();
    let expected = [(&original.key, "server-a", false), (&original.key, "server-a", true)].map(|(id, epoch, repeat)| json!({"id": id, "epoch": epoch, "repeat": repeat}));
    assert_eq!(receipts.len(), 3, "{receipts:?}");
    assert_eq!(receipts[..2], expected, "{receipts:?}");
    assert_eq!((receipts[2]["epoch"].as_str(), receipts[2]["repeat"].as_bool()), (Some("server-b"), Some(false)), "{receipts:?}");
    assert_ne!(receipts[2]["id"], json!(original.key), "{receipts:?}");
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_config_refresh_holds_no_write_and_ends_with_close() {
    let (database, http) = answering(2, "unknown", None).await;
    let gate = Gate::new();
    let (alive, mut dropped) = oneshot::channel();
    assert!(http.held_refresh.set((gate.clone(), Mutex::new(Some(alive)))).is_ok());

    let first = write(&database).await;
    assert!(matches!(first, Err(DbError::Unconfirmed)), "{first:?}");
    bound(gate.entered()).await;
    let second = write(&database).await;
    assert!(matches!(second, Err(DbError::Unconfirmed)), "{second:?}");
    let third = write(&database).await;
    assert!(third.is_ok(), "{third:?}");
    let pairs = sent(&http);
    assert_eq!(pairs.len(), 3);
    assert_eq!(pairs[2]["body"]["receipt"], json!({"id": receipt_id(&pairs[2]), "epoch": "server-a", "repeat": false}));
    assert_eq!(dropped.try_recv(), Err(oneshot::error::TryRecvError::Empty), "the refresh is still in flight");

    bound(database.close_database()).await.unwrap();
    assert!(bound(dropped).await.is_err(), "close drops the held request");
    assert_eq!(http.configs.lock().unwrap().len(), 2);
    assert_eq!(sent(&http).len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_negative_sequence_on_a_conflict_is_not_an_unspent_receipt() {
    let (database, http) = answering(1, "none", Some(-1)).await;
    let refused = write(&database).await;
    assert!(matches!(refused, Err(DbError::Session { code: SessionCode::SequenceConflict, .. })), "{refused:?}");
    assert_eq!(sent(&http).len(), 1);

    let next = write(&database).await;
    assert!(matches!(next, Err(DbError::Session { code: SessionCode::SequenceConflict, .. })), "{next:?}");
    bound(database.close_database()).await.unwrap();
    assert_eq!(sent(&http).len(), 1);
}

/// The renumbered write is answered as already spent: no success is made up, and the next action takes the following number.
async fn assert_spent(receipt: &'static str) {
    let (database, http) = signed_in(1).await;
    http.spent.set(receipt).unwrap();
    let settled = write(&database).await;
    assert_outcome(&settled, receipt, &["row-1"]);

    let next = write(&database).await;
    assert!(next.is_ok(), "{receipt}: {next:?}");
    let pairs = sent(&http);
    assert_eq!(pairs.len(), 3, "{receipt}");
    assert_renumbered(&pairs[0], &pairs[1]);
    assert_eq!(pairs[2]["sequence"].as_i64(), pairs[1]["sequence"].as_i64().map(|sequence| sequence + 1), "{receipt}");
    let next_id = receipt_id(&pairs[2]);
    assert_ne!(next_id, receipt_id(&pairs[0]), "{receipt}");
    assert_eq!(pairs[2]["body"]["receipt"], json!({"id": next_id, "epoch": "server-a", "repeat": false}), "{receipt}");
    bound(database.close_database()).await.unwrap();
    assert_eq!(sent(&http).len(), 3, "{receipt}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_done_spent_receipt_settles_the_write_without_data() {
    assert_spent("done").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_spent_receipt_settles_the_write_without_data() {
    assert_spent("unknown").await;
}
