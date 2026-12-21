use std::sync::Arc;

use serde_json::{json, Value};

use super::rig_tests::bound;
use super::upload_stand::{clip, plain, request, Answer, OpenOrder, Stand, BLOB, CREATE_MOMENT, STEPS};
use crate::ffi::wire::{WireSyncState, WireUploadStatus};
use crate::ffi::tests::encrypted_tests::ThroughServer;
use crate::ffi::{Config, Database, DbError, EncryptedConfig, EncryptedHttp, FetchPorts, OnlineSink, OpenPorts, OperationInfo, OperationQueueStatus, PlatformObserver, ReadRequest, ReadValue, TestClock};
use crate::transport::encrypted::tests::bootstrap_tests::reply_with;
use crate::transport::encrypted::tests::fake_server_tests::decrypt_request;
use crate::transport::encrypted::tests::vectors_tests::{origin, pin, public_key_der_b64};

const ROW: &str = r#""__typename":"Moment","id":"m77","uuid":"u","likedByMe":false,"media":{},"createdAt":"2026-10-08T00:00:00.000Z""#;

struct Online;
impl PlatformObserver for Online {
    fn start(&self, sink: Arc<OnlineSink>) { sink.set_online(true); }
    fn stop(&self) {}
}

struct ReceiptBootstrap;

#[async_trait::async_trait]
impl EncryptedHttp for ReceiptBootstrap {
    fn app_headers(&self) -> std::collections::HashMap<String, String> { Default::default() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: crate::transport::HttpRequest) -> crate::transport::RawOutcome {
        assert_eq!(request.author, crate::transport::Author::Bootstrap);
        let answer = reply_with(&decrypt_request(&request.body).unwrap(), |response| {
            response["body"]["writeReceipts"] = json!(1);
            response["body"]["epoch"] = json!("server-a");
        });
        crate::transport::RawOutcome::response(answer.status, answer.body)
    }
}

fn receipt_id(receipt: &Value) -> String {
    let id = receipt["id"].as_str().unwrap_or_else(|| panic!("the request carries no receipt: {receipt}"));
    assert_eq!(uuid::Uuid::parse_str(id).map(|uuid| uuid.get_version_num()), Ok(4), "{id}");
    id.into()
}

/// The server of the process announces write receipts.
pub(super) async fn announce_receipts(clock: Arc<TestClock>) {
    let fetch = FetchPorts { http: Arc::new(ReceiptBootstrap), retries: None, observers: Some(Arc::new(Online)) };
    let config = crate::transport::encrypted::tests::protocol_tests::config();
    bound(crate::ffi::fetch_server_config_with_clock(config, crate::transport::AppPlatform::Ios, "3.8.0".into(), None, fetch, clock)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_upload_steps() {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
    let clock = TestClock::new(now);
    announce_receipts(clock.clone()).await;
    let stand = Stand::new();
    let database = stand.open_with(None, &[CREATE_MOMENT], Some(clock)).await;
    stand.script.forget_documents();
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("photo.jpg");
    std::fs::write(&source, b"image").unwrap();
    stand.script.data("CreateBlob", BLOB);
    let final_mutation = stand.script.hold("CreateMoment", &format!(r#"{{"data":{{"createMoment":{{{ROW}}}}}}}"#));

    let sent = bound(database.send(clip("Moment", r#"{"text":"group"}"#, "upload_clip", &source, database.session_epoch()))).await.unwrap();
    final_mutation.entered().await;
    let queued = crate::ffi::tests::queue_view_tests::queued(&database);
    let stored = queued.iter().find(|held| Some(held.id.0) == sent.operation).expect("the upload is in the queue").client_mutation_id.clone();
    final_mutation.release();
    assert!(bound(database.confirmed(sent, false)).await.is_ok());

    assert_eq!(stand.script.full_pairs("CreateBlob"), [false, true]);
    let blob = stand.script.receipts("CreateBlob");
    let blob_id = receipt_id(&blob[0]);
    let step = json!({"id": blob_id, "epoch": "server-a", "repeat": false});
    assert_eq!(blob, [step.clone(), step]);
    assert_ne!(blob_id, stored);
    let last = json!({"id": stored, "epoch": "server-a", "repeat": false});
    assert_eq!(stand.script.receipts("CreateMoment"), [last.clone(), last]);
    database.close_now();
}

/// The entry of the operation in the public queue.
pub(super) async fn queue_item(database: &Database, operation: Option<i64>, phase: &str) -> OperationInfo {
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
    let items = match bound(stream.pull_next()).await {
        Some(ReadValue::Operations { items, .. }) => items,
        other => panic!("{phase}: the operation queue ended: {other:?}"),
    };
    bound(stream.cancel()).await;
    items.into_iter().find(|item| Some(item.seq) == operation).unwrap_or_else(|| panic!("{phase}: the operation is not in the public queue"))
}

/// The public queue and the row show the kept write as unconfirmed under its stored key.
async fn assert_unconfirmed(database: &Database, operation: Option<i64>, key: &str, row_id: &str, phase: &str) {
    let shown = queue_item(database, operation, phase).await;
    assert_eq!((shown.key.as_str(), shown.status), (key, OperationQueueStatus::Unconfirmed), "{phase}");
    let row = bound(database.peek_row(database.session_epoch(), "Moment".into(), row_id.into())).await.unwrap().expect("the optimistic row stays");
    assert_eq!(row.sync.state, WireSyncState::Unconfirmed, "{phase}");
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_unknown_queued_write_survives_restart() {
    let (stand, clock) = super::crash_image_support::timed_stand();
    announce_receipts(clock.clone()).await;
    let directory = tempfile::tempdir().unwrap();
    let live = directory.path().join("live.sqlite");
    let database = stand.open_with(Some(&live), &[CREATE_MOMENT], Some(clock.clone())).await;
    stand.script.enqueue("CreateMoment", Answer::Unconfirmed(r#"{"error":"SEQUENCE_CONFLICT","serverSequence":4,"receipt":"unknown"}"#.into()));
    let epoch = database.session_epoch();

    let sent = bound(database.send(plain("Moment", r#"{"text":"intro"}"#, epoch))).await.unwrap();
    let temporary = sent.optimistic_value.as_ref().unwrap().id.clone();
    let operation = sent.operation;
    let outcome = bound(database.confirmed(sent, true)).await;
    assert!(matches!(outcome, Err(DbError::Unconfirmed)), "{outcome:?}");
    let retained = |database: &Database| crate::ffi::tests::queue_view_tests::queued(database).iter().any(|held| Some(held.id.0) == operation);
    assert!(retained(&database), "the operation stays in the queue");
    let key = crate::ffi::tests::queue_view_tests::queued(&database).into_iter().find(|held| Some(held.id.0) == operation).expect("the operation has a stored key").client_mutation_id;
    assert_unconfirmed(&database, operation, &key, &temporary, "before close").await;
    assert_eq!(stand.script.count("CreateMoment"), 1);
    bound(database.close_database()).await.unwrap();

    let requests = stand.rig.server.seen().len();
    let ports = OpenPorts { partial_operations: true, transport: Some(stand.puts.clone()), encrypted: Some(EncryptedConfig { origin: origin().into(), server_key: public_key_der_b64().into(), pin: pin().into(), ..crate::transport::encrypted::tests::protocol_tests::config() }), credentials: Some(stand.rig.credentials.clone()), http: Some(Arc::new(ThroughServer(stand.rig.server.clone()))), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
    let reopened = bound(Database::open_with_clock(Config { path: Some(live.to_string_lossy().into_owned()) }, crate::ffi::specs(include_str!("upload_wrapper_models.json").to_string()), ports, clock)).await.unwrap();
    bound(reopened.set_online(false)).await.unwrap();
    let declared: Vec<Value> = STEPS.iter().chain([&CREATE_MOMENT]).map(|(name, document)| json!({"name": name, "document": document})).collect();
    bound(reopened.register_operations(Value::Array(declared).to_string())).await.unwrap();
    crate::ffi::owners_drained(&reopened).await.unwrap();

    assert!(retained(&reopened), "the operation survives the restart");
    assert_unconfirmed(&reopened, operation, &key, &temporary, "after reopen").await;
    assert_eq!(stand.rig.server.seen().len(), requests, "the reopened database sends nothing");
    bound(reopened.close_database()).await.unwrap();
}

/// The row of an upload with an unknown final write: the row and its transfer are unconfirmed, without an error.
async fn assert_upload_unconfirmed(stand: &Stand, database: &Database, operation: Option<i64>, key: &str, row_id: &str, phase: &str) {
    assert_unconfirmed(database, operation, key, row_id, phase).await;
    let row = bound(database.read_row(database.session_epoch(), "Moment".into(), row_id.into())).await.unwrap().expect("the optimistic row stays");
    let upload = &row.uploads.iter().find(|entry| entry.action == "upload_clip").expect("the row shows the upload").upload;
    let OperationInfo { upload: queued, repeat_row_ids, .. } = queue_item(database, operation, phase).await;
    assert_eq!(repeat_row_ids, [row_id], "{phase}: repeat rows");
    assert_eq!((row.sync.state, upload.status, queued.as_ref().map(|upload| upload.status)), (WireSyncState::Unconfirmed, WireUploadStatus::Unconfirmed, Some(WireUploadStatus::Unconfirmed)), "{phase}: row state, row upload, queue upload");
    assert_eq!((&row.sync.error, &upload.error), (&None, &None), "{phase}");
    assert_eq!((Some((upload.sent_bytes, upload.total_bytes)), queued.as_ref().map(|upload| (upload.sent_bytes, upload.total_bytes))), (Some((5, 5)), Some((5, 5))), "{phase}: row bytes, queue bytes");
    assert_eq!((stand.script.count("CreateBlob"), stand.script.count("CreateMoment")), (1, 1), "{phase}");
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_unknown_upload_survives_cleanup() {
    const EIGHT_DAYS_MILLIS: u64 = 8 * 24 * 60 * 60 * 1000;
    const SERVER_SEQUENCE: i64 = 100;
    let (stand, clock) = super::crash_image_support::timed_stand();
    announce_receipts(clock.clone()).await;
    let directory = tempfile::tempdir().unwrap();
    let live = directory.path().join("live.sqlite");
    let source = directory.path().join("photo.jpg");
    std::fs::write(&source, b"image").unwrap();
    let database = stand.open_with(Some(&live), &[CREATE_MOMENT], Some(clock.clone())).await;
    stand.script.data("CreateBlob", BLOB);
    stand.script.enqueue("CreateMoment", Answer::Unconfirmed(format!(r#"{{"error":"SEQUENCE_CONFLICT","serverSequence":{SERVER_SEQUENCE},"receipt":"unknown"}}"#)));

    let sent = bound(database.send(clip("Moment", r#"{"text":"group"}"#, "upload_clip", &source, database.session_epoch()))).await.unwrap();
    let temporary = sent.optimistic_value.as_ref().unwrap().id.clone();
    let operation = sent.operation;
    let outcome = bound(database.confirmed(sent.clone(), true)).await;
    assert!(matches!(outcome, Err(DbError::Unconfirmed)), "{outcome:?}");
    let pairs = stand.script.operation_pairs("CreateMoment");
    assert!(pairs.iter().all(|(_, sequence)| sequence.is_some_and(|sequence| sequence <= SERVER_SEQUENCE)), "{pairs:?}");
    let key = crate::ffi::tests::queue_view_tests::queued(&database).into_iter().find(|held| Some(held.id.0) == operation).expect("the upload stays in the queue").client_mutation_id;
    assert_upload_unconfirmed(&stand, &database, operation, &key, &temporary, "before close").await;
    bound(database.close_database()).await.unwrap();

    for (phase, passed) in [("reopen on the same clock", 0), ("reopen after eight days", EIGHT_DAYS_MILLIS)] {
        clock.advance(passed);
        let reopened = stand.open_ordered(Some(&live), &[CREATE_MOMENT], Some(clock.clone()), OpenOrder::RegisterFirst).await;
        bound(crate::ffi::settled(&reopened)).await.unwrap();
        assert_upload_unconfirmed(&stand, &reopened, operation, &key, &temporary, phase).await;
        let outcome = bound(reopened.confirmed(sent.clone(), true)).await;
        assert!(matches!(outcome, Err(DbError::Invalid { .. })), "{phase}: {outcome:?}");
        bound(reopened.close_database()).await.unwrap();
    }
}

/// The number of the latest pair of `operation`.
pub(super) fn last_sequence(stand: &Stand, operation: &str) -> i64 {
    stand.script.operation_pairs(operation).into_iter().filter_map(|(_, sequence)| sequence).max().expect("the operation went out with a number")
}

/// The server cannot say whether the final write ran: the number after `sequence` is spent.
pub(super) fn unknown_answer(sequence: i64) -> Answer {
    Answer::Unconfirmed(format!(r#"{{"error":"SEQUENCE_CONFLICT","serverSequence":{},"receipt":"unknown"}}"#, sequence + 1))
}

pub(super) async fn open_operations(database: &Database) -> Vec<OperationInfo> {
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
    let items = match bound(stream.pull_next()).await {
        Some(ReadValue::Operations { items, .. }) => items,
        other => panic!("the operation queue ended: {other:?}"),
    };
    bound(stream.cancel()).await;
    items
}

/// The user consents to 1 repeat of the reopened unconfirmed write `action`; returns its entry and the receipt of the repeat.
async fn consented(database: &Database, action: &str) -> (OperationInfo, crate::ffi::WireOperationReceipt) {
    let mut items = open_operations(database).await;
    items.retain(|item| item.action == action);
    assert!(items.len() == 1 && items[0].status == OperationQueueStatus::Unconfirmed, "1 unconfirmed entry of {action}: {items:?}");
    let item = items.remove(0);
    let accepted = bound(database.send_again(database.session_epoch(), item.seq, item.key.clone())).await;
    let repeat = accepted.unwrap_or_else(|error| panic!("send_again of {action} after reopen: {error:?}"));
    (item, repeat)
}

/// Waits until the queue is empty and the database is settled.
async fn drained(database: &Database) {
    bound(super::crash_image_support::drained(database)).await;
    bound(crate::ffi::settled(database)).await.unwrap();
}

/// The consent on the reopened write `action`: the server gives `answers` to its next pairs and the queue empties.
/// The receipt of the repeat ends with `CompletedWithoutData` of the ids `done`, or `Ok` when `done` is `None`.
pub(super) async fn consent_reopened(stand: &Stand, database: &Database, action: &str, final_operation: &str, answers: &[String], done: Option<&[&str]>) {
    for answer in answers { stand.script.data(final_operation, answer); }
    let (item, repeat) = consented(database, action).await;
    drained(database).await;
    let outcome = bound(database.confirmed(repeat, false)).await;
    match done {
        Some(ids) => assert!(matches!(&outcome, Err(crate::ffi::DbError::CompletedWithoutData { receipt_ids }) if receipt_ids == ids), "{outcome:?}"),
        None => assert!(outcome.is_ok(), "{outcome:?}"),
    }
    let (receipts, key) = (stand.script.receipts(final_operation), json!(item.key));
    let pair = |id: &Value, repeat: bool| json!({"id": id, "epoch": "server-a", "repeat": repeat});
    let mut expected = vec![pair(&key, false), pair(&key, true)];
    if answers.len() == 2 { assert_ne!(receipts[2]["id"], key, "{receipts:?}"); expected.push(pair(&receipts[2]["id"], false)); }
    assert_eq!(receipts, expected);
}

/// The consent of the user repeats the final write of a single upload after a restart, without sending its file again.
/// When the answer of that repeat is lost with the process, the next start sends the saved pair, without a second consent.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_file_consent_single() {
    for lost in [false, true] {
        let (stand, clock) = super::crash_image_support::timed_stand();
        announce_receipts(clock.clone()).await;
        let directory = tempfile::tempdir().unwrap();
        let live = directory.path().join("live.sqlite");
        let source = directory.path().join("photo.jpg");
        std::fs::write(&source, b"image").unwrap();
        let database = stand.open_with(Some(&live), &[CREATE_MOMENT], Some(clock.clone())).await;
        let blob = stand.script.hold("CreateBlob", BLOB);

        let sent = bound(database.send(clip("Moment", r#"{"text":"group"}"#, "upload_clip", &source, database.session_epoch()))).await.unwrap();
        blob.entered().await;
        let sequence = last_sequence(&stand, "CreateBlob");
        stand.script.enqueue("CreateMoment", unknown_answer(sequence));
        blob.release();
        let outcome = bound(database.confirmed(sent, false)).await;
        assert!(matches!(outcome, Err(DbError::Unconfirmed)), "{outcome:?}");
        bound(crate::ffi::settled(&database)).await.unwrap();
        bound(database.close_database()).await.unwrap();

        let mut reopened = stand.open_ordered(Some(&live), &[CREATE_MOMENT], Some(clock.clone()), OpenOrder::RegisterFirst).await;
        bound(crate::ffi::settled(&reopened)).await.unwrap();
        let done = json!({"receipt": "done", "serverSequence": sequence + 2, "receiptIds": ["m77"]}).to_string();
        if lost {
            let held = stand.script.hold("CreateMoment", &done);
            let (item, _) = consented(&reopened, "upload_clip").await;
            held.entered().await;
            reopened.close_now();
            held.release();
            reopened = stand.open_ordered(Some(&live), &[CREATE_MOMENT], Some(clock), OpenOrder::RegisterFirst).await;
            drained(&reopened).await;
            let pairs = stand.script.operation_pairs("CreateMoment");
            assert!(pairs.len() == 3 && pairs[1] == pairs[2] && pairs[1].1 == Some(sequence + 2), "the replay carries the saved pair: {pairs:?}");
            let expected = [false, true, true].map(|repeat| json!({"id": item.key, "epoch": "server-a", "repeat": repeat}));
            assert_eq!(stand.script.receipts("CreateMoment"), expected);
        } else {
            consent_reopened(&stand, &reopened, "upload_clip", "CreateMoment", &[done], Some(&["m77"])).await;
        }

        assert_eq!((stand.script.count("CreateBlob"), stand.puts.seen.lock().unwrap().len(), stand.script.count("CreateMoment")), (1, 1, 2 + usize::from(lost)), "{:?}", stand.script.names());
        bound(reopened.close_database()).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_upload_reports_the_copied_file_size() {
    let stand = Stand::new();
    let database = stand.open(None, &[CREATE_MOMENT]).await;
    database.set_online(false).await.unwrap();
    let epoch = database.session_epoch();
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("intro.mp4");
    std::fs::write(&source, b"video").unwrap();
    let local = bound(database.send(plain("Moment", r#"{"text":"intro"}"#, epoch))).await.unwrap().optimistic_value.unwrap();

    bound(database.upload(epoch, "Moment".into(), local.id.clone(), "upload_clip".into(), request(&source))).await.unwrap();

    let row = bound(database.read_row(epoch, "Moment".into(), local.id)).await.unwrap().unwrap();
    let waiting = &row.uploads.iter().find(|entry| entry.action == "upload_clip").expect("the row shows the upload").upload;
    assert_eq!((waiting.status, waiting.total_bytes, waiting.sent_bytes), (WireUploadStatus::Waiting, 5, 0));
    assert!(stand.script.names().is_empty(), "{:?}", stand.script.names());
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_answers_with_the_server_text_and_null_when_the_server_left_it_out() {
    let stand = Stand::new();
    let document = ("CreateMoment", "mutation CreateMoment { createMoment { id uuid likedByMe media createdAt successMessage } }");
    let database = stand.open(None, &[document]).await;
    let epoch = database.session_epoch();
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("intro.mp4");
    std::fs::write(&source, b"video").unwrap();
    stand.script.data("CreateMoment", &format!(r#"{{"data":{{"createMoment":{{{ROW}}}}}}}"#));
    let created = bound(database.send(plain("Moment", r#"{"text":"intro"}"#, epoch))).await.unwrap();
    assert!(bound(database.confirmed(created, false)).await.is_ok());

    stand.script.data("CreateBlob", BLOB);
    for expected in [Some("Intro received"), None] {
        let field = expected.map(|text| format!(r#","successMessage":"{text}""#)).unwrap_or_default();
        stand.script.data("CreateMoment", &format!(r#"{{"data":{{"createMoment":{{{ROW}{field}}}}}}}"#));
        let uploaded = bound(database.upload(epoch, "Moment".into(), "m77".into(), "upload_clip".into(), request(&source))).await.unwrap();
        assert_eq!(uploaded.optimistic_value.as_ref().map(|row| row.id.as_str()), Some("m77"));
        let answer_json = bound(database.confirmed(uploaded, false)).await.unwrap().answer_json;
        let answer: Value = serde_json::from_str(&answer_json.expect("the upload carries its answer")).unwrap();
        assert_eq!(answer["successMessage"].as_str(), expected);
    }
    assert_eq!(stand.script.names(), ["CreateMoment", "CreateBlob", "CreateMoment", "CreateMoment"], "the second upload of the same content finds its blob in the cache");
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_with_a_file_confirms_through_the_declared_steps() {
    let stand = Stand::new();
    let database = stand.open(None, &[CREATE_MOMENT]).await;
    let epoch = database.session_epoch();
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("photo.jpg");
    std::fs::write(&source, b"image").unwrap();
    stand.script.data("CreateBlob", BLOB);
    stand.script.data("CreateMoment", &format!(r#"{{"data":{{"createMoment":{{{ROW}}}}}}}"#));

    let sent = bound(database.send(clip("Moment", r#"{"text":"group"}"#, "upload_clip", &source, epoch))).await.unwrap();

    assert!(bound(database.confirmed(sent, false)).await.is_ok());
    assert_eq!(stand.script.names(), ["CreateBlob", "CreateMoment"]);
    database.close_now();
}

/// D-466: the record of a transfer written by the landing batch names the landed row, so a receipt read after the transfer left the memory shows that row.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_with_a_file_shows_the_landed_row_on_every_read_of_its_receipt() {
    let stand = Stand::new();
    let database = stand.open(None, &[CREATE_MOMENT]).await;
    let epoch = database.session_epoch();
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("photo.jpg");
    std::fs::write(&source, b"image").unwrap();
    stand.script.data("CreateBlob", BLOB);
    stand.script.data("CreateMoment", &format!(r#"{{"data":{{"createMoment":{{{ROW}}}}}}}"#));

    let sent = bound(database.send(clip("Moment", r#"{"text":"group"}"#, "upload_clip", &source, epoch))).await.unwrap();

    for read in ["first", "second"] {
        let value = bound(database.confirmed(sent.clone(), false)).await.unwrap().value;
        assert_eq!(value.as_ref().map(|row| row.id.as_str()), Some("m77"), "{read} read");
    }
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn xfer_accept_check_order() {
    let stand = Stand::new();
    let database = stand.open(None, &[CREATE_MOMENT]).await;
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("intro.mp4");
    std::fs::write(&source, b"video").unwrap();
    let missing = directory.path().join("missing.mp4");
    for (action, file) in [("undeclared", &source), ("upload_clip", &missing)] {
        let refused = bound(database.upload(database.session_epoch(), "Moment".into(), "absent".into(), action.into(), request(file))).await;
        assert!(matches!(refused, Err(DbError::Invalid { .. })), "{action}: {refused:?}");
    }
    assert!(stand.script.names().is_empty(), "{:?}", stand.script.names());
    database.close_now();
}

/// K2.02 (outcome.md OUTCOME, xfer_removing_committed_confirmed): the answer of the upload lands no row because the row was destroyed while the final mutation was in the network; the receipt shows the optimistic row, both reads of the outcome carry no value.
#[tokio::test(flavor = "multi_thread")]
async fn a_confirmed_upload_without_a_landed_row_answers_no_value_on_both_reads() {
    let stand = Stand::new();
    let delete = ("DeleteMoment", "mutation DeleteMoment($id: ID!) { deleteMoment(id: $id) { id } }");
    let database = stand.open(None, &[CREATE_MOMENT, delete]).await;
    let epoch = database.session_epoch();
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("intro.mp4");
    std::fs::write(&source, b"video").unwrap();
    stand.script.data("CreateMoment", &format!(r#"{{"data":{{"createMoment":{{{ROW}}}}}}}"#));
    let created = bound(database.send(plain("Moment", r#"{"text":"intro"}"#, epoch))).await.unwrap();
    assert!(bound(database.confirmed(created, false)).await.is_ok());
    stand.script.data("CreateBlob", BLOB);
    let final_mutation = stand.script.hold("CreateMoment", &format!(r#"{{"data":{{"createMoment":{{{ROW}}}}}}}"#));
    stand.script.data("DeleteMoment", r#"{"data":{"deleteMoment":{"id":"m77"}}}"#);

    let uploaded = bound(database.upload(epoch, "Moment".into(), "m77".into(), "upload_clip".into(), request(&source))).await.unwrap();
    assert!(uploaded.optimistic_value.is_some(), "the receipt shows the optimistic row");
    final_mutation.entered().await;
    bound(database.destroy(epoch, "Moment".into(), "m77".into())).await.unwrap();
    final_mutation.release();

    for read in ["first", "second"] {
        let outcome = bound(database.confirmed(uploaded.clone(), false)).await.unwrap();
        assert!(outcome.value.is_none(), "{read} read: {outcome:?}");
    }
    database.close_now();
}
