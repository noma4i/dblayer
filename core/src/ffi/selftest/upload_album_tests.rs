use std::path::Path;

use serde_json::Value;

use super::crash_image_support::timed_stand;
use super::rig_tests::bound;
use super::upload_answer_tests::{announce_receipts, consent_reopened, last_sequence, open_operations, unknown_answer};
use super::upload_stand::{shows, watched, Answer, OpenOrder, Stand};
use crate::ffi::upload_wire::{WireUploadBatch, WireUploadItem};
use crate::ffi::wire::{WireSyncState, WireUploadStatus};
use crate::ffi::{Database, DbError, DiscardReason, OperationInfo, OperationQueueStatus, ReadRequest, ReadValue, WireBatchReceipt, WireOperationReceipt};
use crate::test_wait::settled_showing;
use crate::transport::{NetworkPurpose, TransferStep};

const ALBUM_OPERATIONS: [(&str, &str); 3] = [
    ("CreateBlob", "mutation CreateBlob { createBlob { url headers signedId blobId } }"),
    ("CreateAssets", "mutation CreateAssets { createAssets { assets { id clientKey size position } } }"),
    ("CreateAsset", "mutation CreateAsset { createAsset { asset { id clientKey size position } } }"),
];
const REFUSED_BLOB: &str = r#"{"errors":[{"message":"no storage","extensions":{"code":"FORBIDDEN"}}]}"#;

#[tokio::test(flavor = "multi_thread")]
async fn xfer_confirmed_group_member_exact_cycle() {
    let mut observed = Vec::new();
    for automatic in [false, true] {
        let stand = Stand::new();
        let database = stand.open(None, &ALBUM_OPERATIONS).await;
        let directory = tempfile::tempdir().unwrap();
        let files = album_files(directory.path(), &["0.jpg", "1.jpg"], "image");
        stand.script.data("CreateBlob", REFUSED_BLOB);
        stand.script.data("CreateBlob", &blob(1));
        stand.script.data("CreateAsset", r#"{"data":{"createAsset":{"asset":{"id":"a1","clientKey":"key-1","size":2,"position":1}}}}"#);
        let epoch = database.session_epoch();
        let receipt = upload_batch(&database, items(&[&files[0], &files[1]], &["key-0", "key-1"], 2)).await;
        let first = receipt.items[0].optimistic_value.id.clone();
        let rows = watched(&database, "Asset", &first);
        settled_showing(&database, "the refused file failed", || state_report(&stand, &database, &[first.as_str()]), || shows(&rows, WireSyncState::Failed)).await;
        if automatic {
            assert!(matches!(bound(database.confirmed(receipt.items[0].receipt.clone(), true)).await, Err(DbError::Rejected { kept: false, .. })));
        } else {
            bound(database.discard(epoch, "Asset".into(), first, Some("create_files".into()))).await.unwrap();
        }
        observed.push((outcomes(&database, &receipt).await, stand.script.count("CreateBlob"), stand.script.count("CreateAssets"), stand.script.variables("CreateAsset")));
        bound(database.close_database()).await.unwrap();
    }
    assert_eq!(observed[0], observed[1], "confirmed discards the same group member as explicit discard");
}

fn blob(index: usize) -> String { format!(r#"{{"data":{{"blobCreate":{{"url":"https://storage/file","headers":{{}},"signedId":"signed-{index}","blobId":"b{index}"}}}}}}"#) }

fn assets(rows: &[(&str, &str, usize)]) -> String {
    let listed: Vec<String> = rows.iter().map(|(id, key, position)| format!(r#"{{"id":"{id}","clientKey":"{key}","size":2,"position":{position}}}"#)).collect();
    format!(r#"{{"data":{{"createAssets":{{"assets":[{}]}}}}}}"#, listed.join(","))
}

fn items(paths: &[&Path], keys: &[&str], size: u32) -> Vec<WireUploadItem> {
    paths.iter().zip(keys).enumerate().map(|(position, (path, key))| WireUploadItem { values_json: format!(r#"{{"clientKey":"{key}","size":{size},"position":{position}}}"#), source: crate::ffi::upload_wire::WireSource::File { path: path.to_str().unwrap().into(), name: None, mime: None, prepare: None, max_bytes: None }, variables_json: "{}".into() }).collect()
}

fn batch() -> WireUploadBatch { WireUploadBatch { operation: "create_files".into(), variables_json: "{}".into() } }

async fn upload_batch(database: &Database, items: Vec<WireUploadItem>) -> WireBatchReceipt { bound(database.upload_create_batch(database.session_epoch(), "Asset".into(), items, batch())).await.unwrap() }

async fn outcome_of(database: &Database, receipt: &WireOperationReceipt) -> String {
    match bound(database.confirmed(receipt.clone(), false)).await {
        Ok(confirmed) => format!("confirmed {}", confirmed.value.map(|row| row.id).unwrap_or_default()),
        Err(DbError::Rejected { failure, .. }) => format!("rejected {}", failure.message),
        Err(DbError::NoSession { .. } | DbError::Interrupted { .. }) => "interrupted".into(),
        Err(error) => panic!("unexpected receipt error: {error:?}"),
    }
}

async fn interrupted_by(database: &Database, receipt: &WireOperationReceipt) -> (String, Option<DiscardReason>) {
    match bound(database.confirmed(receipt.clone(), false)).await {
        Err(DbError::Interrupted { detail, discard_reason }) => (detail, discard_reason),
        other => panic!("expected an interrupted receipt, got {other:?}"),
    }
}

async fn outcomes(database: &Database, receipt: &WireBatchReceipt) -> Vec<String> {
    let mut seen = Vec::new();
    for item in &receipt.items { seen.push(outcome_of(database, &item.receipt).await); }
    seen
}

fn album_files(directory: &Path, names: &[&str], body: &str) -> Vec<std::path::PathBuf> {
    names.iter().map(|name| { let path = directory.join(name); std::fs::write(&path, body).unwrap(); path }).collect()
}

fn sent_items(stand: &Stand) -> Vec<Value> { stand.script.variables("CreateAssets")[0]["items"].as_array().unwrap().clone() }

fn state_report(stand: &Stand, database: &Database, ids: &[&str]) -> String {
    let calls: Vec<String> = stand.script.names().into_iter().enumerate().map(|(index, name)| format!("{index}:{name}")).collect();
    let per_operation: Vec<String> = ["CreateBlob", "CreateAssets", "CreateAsset"].iter().map(|name| format!("{name}={}", stand.script.count(name))).collect();
    let files: Vec<Value> = stand.script.variables("CreateBlob").iter().map(|variables| variables["filename"].clone()).collect();
    let puts = stand.puts.seen.lock().unwrap().clone();
    let rows: Vec<String> = ids.iter().map(|id| match database.peek_row_now(database.session_epoch(), "Asset".into(), (*id).into()) {
        Ok(Some(row)) => format!("{id}: sync={:?} uploads={:?}", row.sync, row.uploads),
        other => format!("{id}: {other:?}"),
    }).collect();
    format!("\ncalls {calls:?}\nrequests {per_operation:?} blob files {files:?}\nputs {puts:?}\nrows {rows:#?}\nopen_report {:?}", database.open_report())
}

fn keys_of(sent: &[Value]) -> Vec<String> { sent.iter().map(|item| item["clientKey"].as_str().unwrap().to_string()).collect() }

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_owns_its_sources_and_confirms_every_member_with_one_request() {
    let stand = Stand::new();
    let database = stand.open(None, &ALBUM_OPERATIONS).await;
    database.set_online(false).await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("image.png");
    std::fs::write(&source, b"image").unwrap();

    let receipt = upload_batch(&database, items(&[&source, &source], &["key-0", "key-1"], 2)).await;

    let rows: Vec<_> = receipt.items.iter().map(|item| item.optimistic_value.clone()).collect();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.id.starts_with("temp-") && row.sync.state == WireSyncState::Sending && !row.uploads.is_empty()), "{rows:?}");
    std::fs::remove_file(&source).unwrap();
    for _ in 0..2 { stand.script.data("CreateBlob", &blob(0).replace("signed-0", "signed")); }
    stand.script.data("CreateAssets", &assets(&[("a1", "key-1", 1), ("a0", "key-0", 0)]));
    database.set_online(true).await.unwrap();

    assert_eq!(outcomes(&database, &receipt).await, ["confirmed a0", "confirmed a1"]);
    let landed = bound(database.confirmed(receipt.items[0].receipt.clone(), false)).await.unwrap().value.expect("the item is confirmed with its row");
    assert_eq!((landed.id, landed.sync.state), ("a0".to_string(), WireSyncState::Synced));
    assert_eq!(stand.script.count("CreateAssets"), 1);
    let sent = sent_items(&stand);
    assert_eq!(keys_of(&sent), ["key-0", "key-1"]);
    assert!(sent.iter().all(|item| item["signedId"] == "signed"));
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn discarding_a_refused_file_sends_the_remaining_file_as_single() {
    let stand = Stand::new();
    let database = stand.open(None, &ALBUM_OPERATIONS).await;
    let directory = tempfile::tempdir().unwrap();
    let files = album_files(directory.path(), &["0.jpg", "1.jpg"], "image");
    stand.script.data("CreateBlob", REFUSED_BLOB);
    stand.script.data("CreateBlob", &blob(1));
    stand.script.data("CreateAsset", r#"{"data":{"createAsset":{"asset":{"id":"a1","clientKey":"key-1","size":2,"position":1}}}}"#);
    let epoch = database.session_epoch();

    let receipt = upload_batch(&database, items(&[&files[0], &files[1]], &["key-0", "key-1"], 2)).await;
    let first = receipt.items[0].optimistic_value.id.clone();
    let rows = watched(&database, "Asset", &first);
    settled_showing(&database, "the refused file failed", || state_report(&stand, &database, &[first.as_str()]), || shows(&rows, WireSyncState::Failed)).await;
    bound(database.discard(epoch, "Asset".into(), first, Some("create_files".into()))).await.unwrap();

    assert_eq!(outcomes(&database, &receipt).await, ["rejected no storage", "confirmed a1"]);
    assert_eq!(stand.script.count("CreateBlob"), 2);
    assert_eq!(stand.script.count("CreateAssets"), 0);
    assert_eq!(stand.script.variables("CreateAsset")[0]["clientKey"], "key-1");
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn retrying_a_refused_file_keeps_the_other_album_files() {
    let stand = Stand::new();
    let database = stand.open(None, &ALBUM_OPERATIONS).await;
    let directory = tempfile::tempdir().unwrap();
    let files = album_files(directory.path(), &["0.jpg", "1.jpg", "2.jpg"], "image");
    stand.script.data("CreateBlob", REFUSED_BLOB);
    for index in 1..4 { stand.script.data("CreateBlob", &blob(index)); }
    stand.script.data("CreateAssets", &assets(&[("a2", "key-2", 2), ("a1", "key-1", 1), ("a0", "key-0", 0)]));
    let epoch = database.session_epoch();

    let receipt = upload_batch(&database, items(&[&files[0], &files[1], &files[2]], &["key-0", "key-1", "key-2"], 3)).await;
    let first = receipt.items[0].optimistic_value.id.clone();
    let rows = watched(&database, "Asset", &first);
    settled_showing(&database, "the refused file failed", || state_report(&stand, &database, &[first.as_str()]), || shows(&rows, WireSyncState::Failed)).await;
    let again = bound(database.retry(epoch, "Asset".into(), first, Some("create_files".into()), None)).await.unwrap();

    assert_eq!(again.operation, receipt.items[0].receipt.operation);
    assert_eq!(outcome_of(&database, &again).await, "confirmed a0");
    assert_eq!(&outcomes(&database, &receipt).await[1..], ["confirmed a1", "confirmed a2"]);
    assert_eq!(keys_of(&sent_items(&stand)), ["key-0", "key-1", "key-2"]);
    assert_eq!(stand.script.count("CreateBlob"), 4);
    let mut names: Vec<String> = stand.script.variables("CreateBlob").iter().map(|variables| variables["filename"].as_str().unwrap().to_string()).collect();
    names.sort();
    assert_eq!(names, ["0.jpg", "0.jpg", "1.jpg", "2.jpg"]);
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_the_middle_file_keeps_the_other_files_in_order() {
    let stand = Stand::new();
    let database = stand.open(None, &ALBUM_OPERATIONS).await;
    let directory = tempfile::tempdir().unwrap();
    let files = album_files(directory.path(), &["0.jpg", "1.jpg", "2.jpg"], "image");
    let first = stand.script.hold("CreateBlob", &blob(0));
    stand.script.data("CreateBlob", &blob(2));
    stand.script.data("CreateAssets", &assets(&[("a2", "key-2", 1), ("a0", "key-0", 0)]));
    let epoch = database.session_epoch();

    let receipt = upload_batch(&database, items(&[&files[0], &files[1], &files[2]], &["key-0", "key-1", "key-2"], 3)).await;
    first.entered().await;
    let middle = receipt.items[1].optimistic_value.id.clone();
    assert!(bound(database.cancel_upload(epoch, "Asset".into(), middle, "create_files".into())).await.unwrap());
    first.release();

    assert_eq!(outcomes(&database, &receipt).await, ["confirmed a0", "interrupted", "confirmed a2"]);
    let (detail, reason) = interrupted_by(&database, &receipt.items[1].receipt).await;
    assert_eq!(detail, "Discarded");
    assert_eq!(reason, Some(DiscardReason::UploadCancelled));
    assert_eq!(keys_of(&sent_items(&stand)), ["key-0", "key-2"]);
    assert_eq!(stand.script.count("CreateBlob"), 2);
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn shifting_a_batch_during_a_held_request_keeps_the_file_owner() {
    let stand = Stand::new();
    let database = stand.open(None, &ALBUM_OPERATIONS).await;
    let directory = tempfile::tempdir().unwrap();
    let files = album_files(directory.path(), &["0.jpg", "1.jpg", "2.jpg"], "image-x");
    stand.script.data("CreateBlob", &blob(0));
    let held = stand.script.hold("CreateBlob", &blob(1));
    stand.script.data("CreateBlob", &blob(2));
    stand.script.data("CreateAssets", &assets(&[("a2", "key-2", 1), ("a1", "key-1", 0)]));
    let epoch = database.session_epoch();

    let receipt = upload_batch(&database, items(&[&files[0], &files[1], &files[2]], &["key-0", "key-1", "key-2"], 3)).await;
    held.entered().await;
    bound(database.discard(epoch, "Asset".into(), receipt.items[0].optimistic_value.id.clone(), Some("create_files".into()))).await.unwrap();
    held.release();

    assert_eq!(outcomes(&database, &receipt).await, ["interrupted", "confirmed a1", "confirmed a2"]);
    assert_eq!(interrupted_by(&database, &receipt.items[0].receipt).await, ("Discarded".to_string(), None));
    let puts = stand.puts.seen.lock().unwrap().clone();
    let (second, third) = (puts.iter().find(|put| put.item == "key-1").expect("the second file"), puts.iter().find(|put| put.item == "key-2").expect("the third file"));
    assert_eq!(second.operation, third.operation);
    assert_eq!((&second.step, &third.step), (&TransferStep::Put, &TransferStep::Put));
    let sent = sent_items(&stand);
    assert_eq!(keys_of(&sent), ["key-1", "key-2"]);
    assert_eq!(sent.iter().map(|item| item["signedId"].as_str().unwrap()).collect::<Vec<_>>(), ["signed-1", "signed-2"]);
    assert!(stand.script.purposes("CreateBlob").iter().all(|purpose| *purpose == NetworkPurpose::Transfer));
    database.close_now();
}

/// D-415: every row of a batch shows the share of the whole batch, the files weighed by the size of their copies: a large failed file and a small file on the server give the weight of the small one, on both rows and after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn xfer_batch_progress_weighs_the_files_by_their_copies() {
    let stand = Stand::new();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db.sqlite");
    let database = stand.open(Some(&path), &ALBUM_OPERATIONS).await;
    let (large, small) = (directory.path().join("0.jpg"), directory.path().join("1.jpg"));
    std::fs::write(&large, b"bbb").unwrap();
    std::fs::write(&small, b"a").unwrap();
    stand.script.data("CreateBlob", REFUSED_BLOB);
    stand.script.data("CreateBlob", &blob(1));
    let receipt = upload_batch(&database, items(&[&large, &small], &["key-0", "key-1"], 2)).await;
    let ids: Vec<String> = receipt.items.iter().map(|item| item.optimistic_value.id.clone()).collect();
    let upload = |database: &Database, id: &str| database.peek_row_now(database.session_epoch(), "Asset".into(), id.into()).unwrap().and_then(|row| row.uploads.into_iter().next()).map(|entry| entry.upload);
    let shares = |database: &Database| ids.iter().map(|id| upload(database, id).map(|upload| (upload.progress, upload.batch_progress))).collect::<Vec<_>>();
    crate::test_wait::settled(&database, "the large file failed and the small file is on the server", || {
        upload(&database, &ids[0]).is_some_and(|upload| upload.status == crate::ffi::wire::WireUploadStatus::Failed) && upload(&database, &ids[1]).is_some_and(|upload| upload.progress == 1.0)
    }).await;
    let weighed = vec![Some((0.0, 0.25)), Some((1.0, 0.25))];
    assert_eq!(shares(&database), weighed, "{}", state_report(&stand, &database, &[&ids[0], &ids[1]]));
    database.close_now();
    let reopened = stand.open(Some(&path), &ALBUM_OPERATIONS).await;
    crate::test_wait::settled(&reopened, "the reopened base restored the small file on the server", || upload(&reopened, &ids[1]).is_some_and(|upload| upload.progress == 1.0)).await;
    assert_eq!(shares(&reopened), weighed, "the share of the batch after a restart");
    reopened.close_now();
}

/// The final mutation of a batch with an authenticated `unknown` or `done` receipt ends every member the same way and sends nothing again.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_batch_terminal() {
    const SERVER_IDS: [&str; 2] = ["a1", "a0"];
    for done in [true, false] {
        let (stand, clock) = timed_stand();
        announce_receipts(clock.clone()).await;
        let database = stand.open_with(None, &ALBUM_OPERATIONS, Some(clock)).await;
        let directory = tempfile::tempdir().unwrap();
        let files = album_files(directory.path(), &["0.jpg", "1.jpg"], "image");
        for index in 0..2 { stand.script.data("CreateBlob", &blob(index)); }
        let receipt_answer = if done { format!(r#""done","receiptIds":["{}","{}"]"#, SERVER_IDS[0], SERVER_IDS[1]) } else { r#""unknown""#.into() };
        stand.script.enqueue("CreateAssets", Answer::Unconfirmed(format!(r#"{{"error":"SEQUENCE_CONFLICT","serverSequence":100,"receipt":{receipt_answer}}}"#)));

        let receipt = upload_batch(&database, items(&[&files[0], &files[1]], &["key-0", "key-1"], 2)).await;

        for item in &receipt.items {
            let outcome = bound(database.confirmed(item.receipt.clone(), true)).await;
            if done {
                assert!(matches!(&outcome, Err(DbError::CompletedWithoutData { receipt_ids }) if receipt_ids == &SERVER_IDS), "{outcome:?}");
            } else {
                assert!(matches!(outcome, Err(DbError::Unconfirmed)), "{outcome:?}");
            }
        }
        bound(crate::ffi::settled(&database)).await.unwrap();

        let mut shown = Vec::new();
        for item in &receipt.items {
            let row = bound(database.read_row(database.session_epoch(), "Asset".into(), item.optimistic_value.id.clone())).await.unwrap();
            if done {
                assert!(row.iter().all(|row| row.uploads.is_empty()), "done keeps no upload: {row:?}");
            } else {
                let row = row.expect("the optimistic row stays");
                let statuses: Vec<_> = row.uploads.iter().map(|entry| entry.upload.status).collect();
                assert_eq!((row.sync.state, statuses), (WireSyncState::Unconfirmed, vec![WireUploadStatus::Unconfirmed]));
                shown.push((item.optimistic_value.id.clone(), row.uploads[0].upload.clone()));
            }
        }
        let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
        let queue = match bound(stream.pull_next()).await {
            Some(ReadValue::Operations { items, .. }) => items,
            other => panic!("the operation queue ended: {other:?}"),
        };
        bound(stream.cancel()).await;
        if done {
            assert!(queue.is_empty(), "done keeps no operation: {queue:?}");
        } else {
            let statuses: Vec<_> = queue.iter().map(|operation| operation.status).collect();
            assert_eq!(statuses, [OperationQueueStatus::Unconfirmed; 3], "{queue:?}");
            let (members, joint): (Vec<_>, Vec<_>) = queue.iter().partition(|operation| operation.action == "create_file");
            assert_eq!(members.len(), 2, "{queue:?}");
            for (row_id, upload) in &shown {
                let own: Vec<_> = members.iter().filter(|operation| &operation.row_id == row_id).map(|operation| (&operation.upload, operation.repeat_row_ids.len())).collect();
                assert_eq!(own, [(&Some(upload.clone()), 0)], "{queue:?}");
            }
            assert_eq!(joint.len(), 1, "{queue:?}");
            assert_eq!((joint[0].action.as_str(), &joint[0].upload, &joint[0].repeat_row_ids), ("create_files", &None, &shown.iter().map(|(row_id, _)| row_id.clone()).collect::<Vec<_>>()), "{queue:?}");
            assert!(!joint[0].key.is_empty() && members.iter().all(|member| member.key != joint[0].key), "{queue:?}");
        }
        assert_eq!((stand.script.count("CreateBlob"), stand.script.count("CreateAssets"), stand.puts.seen.lock().unwrap().len()), (2, 1, 2), "done {done}: {:?}", stand.script.names());
        database.close_now();
    }
}

/// The member entries of the queue: the shared entry lists the rows of both members in their order, a member entry lists none.
async fn member_entries(database: &Database, receipt: &WireBatchReceipt) -> Vec<OperationInfo> {
    let (joint, members): (Vec<_>, Vec<_>) = open_operations(database).await.into_iter().partition(|item| item.action == "create_files");
    let rows: Vec<String> = receipt.items.iter().map(|item| item.optimistic_value.id.clone()).collect();
    assert_eq!(joint.iter().map(|item| &item.repeat_row_ids).collect::<Vec<_>>(), [&rows], "{joint:?}");
    assert!(members.len() == 2 && members.iter().all(|item| item.action == "create_file" && item.repeat_row_ids.is_empty()), "{members:?}");
    members
}

/// The consent of the user repeats the joint final write of an album after a restart, without sending its files again.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_file_consent_album() {
    for second_unknown in [false, true] {
        let (stand, clock) = timed_stand();
        announce_receipts(clock.clone()).await;
        let directory = tempfile::tempdir().unwrap();
        let live = directory.path().join("live.sqlite");
        let files = album_files(directory.path(), &["0.jpg", "1.jpg"], "image");
        let database = stand.open_with(Some(&live), &ALBUM_OPERATIONS, Some(clock.clone())).await;
        stand.script.data("CreateBlob", &blob(0));
        let second = stand.script.hold("CreateBlob", &blob(1));

        let receipt = upload_batch(&database, items(&[&files[0], &files[1]], &["key-0", "key-1"], 2)).await;
        second.entered().await;
        let sequence = last_sequence(&stand, "CreateBlob");
        stand.script.enqueue("CreateAssets", unknown_answer(sequence));
        second.release();
        for item in &receipt.items {
            let outcome = bound(database.confirmed(item.receipt.clone(), false)).await;
            assert!(matches!(outcome, Err(DbError::Unconfirmed)), "{outcome:?}");
        }
        bound(crate::ffi::settled(&database)).await.unwrap();
        member_entries(&database, &receipt).await;
        bound(database.close_database()).await.unwrap();

        let reopened = stand.open_ordered(Some(&live), &ALBUM_OPERATIONS, Some(clock), OpenOrder::RegisterFirst).await;
        bound(crate::ffi::settled(&reopened)).await.unwrap();
        for member in member_entries(&reopened, &receipt).await {
            let refused = bound(reopened.send_again(reopened.session_epoch(), member.seq, member.key.clone())).await;
            assert!(refused.is_err(), "a member takes no consent: {member:?}");
        }
        let answers = if second_unknown {
            vec![format!(r#"{{"receipt":"unknown","serverSequence":{}}}"#, sequence + 2), assets(&[("a0", "key-0", 0), ("a1", "key-1", 1)])]
        } else {
            vec![format!(r#"{{"receipt":"done","serverSequence":{},"receiptIds":["a0","a1"]}}"#, sequence + 2)]
        };
        consent_reopened(&stand, &reopened, "create_files", "CreateAssets", &answers, (!second_unknown).then_some(&["a0", "a1"][..])).await;

        assert_eq!((stand.script.count("CreateBlob"), stand.puts.seen.lock().unwrap().len(), stand.script.count("CreateAssets"), stand.script.count("CreateAsset")), (2, 2, 1 + answers.len(), 0), "{:?}", stand.script.names());
        bound(reopened.close_database()).await.unwrap();
    }
}

/// The shared entries of `albums`, each found by its model and the rows it lists: 1 per album, a member entry lists none.
async fn album_entries(database: &Database, albums: &[Vec<String>]) -> Vec<OperationInfo> {
    let queue = open_operations(database).await;
    let (members, joint): (Vec<_>, Vec<_>) = queue.iter().partition(|item| item.action == "create_file");
    assert!(members.len() == 2 * albums.len() && members.iter().all(|item| item.repeat_row_ids.is_empty()), "{queue:?}");
    assert_eq!(joint.len(), albums.len(), "{queue:?}");
    assert!(queue.iter().all(|item| item.status == OperationQueueStatus::Unconfirmed), "{queue:?}");
    albums.iter().map(|ids| {
        let own: Vec<_> = joint.iter().filter(|item| item.model == "Asset" && item.repeat_row_ids == *ids).collect();
        assert_eq!(own.len(), 1, "1 entry of {ids:?}: {queue:?}");
        (*own[0]).clone()
    }).collect()
}

/// 2 albums of 1 model and action wait in 1 queue after a restart: the consent for 1 of them repeats only its final write.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_two_albums_after_reopen() {
    let (stand, clock) = timed_stand();
    announce_receipts(clock.clone()).await;
    let directory = tempfile::tempdir().unwrap();
    let live = directory.path().join("live.sqlite");
    let files: Vec<_> = (0..4).flat_map(|index| album_files(directory.path(), &[&format!("{index}.jpg")], &format!("image-{index}"))).collect();
    let database = stand.open_with(Some(&live), &ALBUM_OPERATIONS, Some(clock.clone())).await;

    let (mut albums, mut sequences) = (Vec::new(), Vec::new());
    for (first, keys) in [(0, ["key-0", "key-1"]), (2, ["key-2", "key-3"])] {
        stand.script.data("CreateBlob", &blob(first));
        let held = stand.script.hold("CreateBlob", &blob(first + 1));
        let receipt = upload_batch(&database, items(&[&files[first], &files[first + 1]], &keys, 2)).await;
        held.entered().await;
        let sequence = last_sequence(&stand, "CreateBlob");
        stand.script.enqueue("CreateAssets", unknown_answer(sequence));
        held.release();
        for item in &receipt.items {
            let outcome = bound(database.confirmed(item.receipt.clone(), false)).await;
            assert!(matches!(outcome, Err(DbError::Unconfirmed)), "{outcome:?}");
        }
        bound(crate::ffi::settled(&database)).await.unwrap();
        albums.push(receipt.items.iter().map(|item| item.optimistic_value.id.clone()).collect::<Vec<_>>());
        sequences.push(sequence);
    }
    let keys: Vec<String> = album_entries(&database, &albums).await.into_iter().map(|item| item.key).collect();
    assert_ne!(keys[0], keys[1]);
    bound(database.close_database()).await.unwrap();

    let reopened = stand.open_ordered(Some(&live), &ALBUM_OPERATIONS, Some(clock), OpenOrder::RegisterFirst).await;
    bound(crate::ffi::settled(&reopened)).await.unwrap();
    let restored = album_entries(&reopened, &albums).await;
    assert_eq!(restored.iter().map(|item| item.key.clone()).collect::<Vec<_>>(), keys);

    stand.script.data("CreateAssets", &format!(r#"{{"receipt":"done","serverSequence":{},"receiptIds":["a2","a3"]}}"#, sequences[1] + 2));
    let stream = reopened.subscribe_values(reopened.session_epoch(), ReadRequest::Operations);
    bound(reopened.send_again(reopened.session_epoch(), restored[1].seq, restored[1].key.clone())).await.unwrap();
    bound(async {
        loop {
            match stream.pull_next().await {
                Some(ReadValue::Operations { items, .. }) if items.len() == 3 => break,
                Some(ReadValue::Operations { .. }) => {}
                other => panic!("the operation queue ended: {other:?}"),
            }
        }
    }).await;
    bound(stream.cancel()).await;
    bound(crate::ffi::settled(&reopened)).await.unwrap();

    let left = album_entries(&reopened, &albums[..1]).await;
    assert_eq!((&left[0].key, &left[0].repeat_row_ids), (&keys[0], &albums[0]));
    let pair = |key: &String, repeat: bool| serde_json::json!({"id": key, "epoch": "server-a", "repeat": repeat});
    assert_eq!(stand.script.receipts("CreateAssets"), [pair(&keys[0], false), pair(&keys[1], false), pair(&keys[1], true)]);
    assert_eq!((stand.script.count("CreateBlob"), stand.puts.seen.lock().unwrap().len(), stand.script.count("CreateAssets"), stand.script.count("CreateAsset")), (4, 4, 3, 0), "{:?}", stand.script.names());
    bound(reopened.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn uid_access_batch_upload() {
    let stand = Stand::new();
    let database = stand.open(None, &ALBUM_OPERATIONS).await;
    let path = crate::ffi::NetworkPath { online: true, kind: crate::ffi::NetworkKind::Wifi, network: 1 };
    database.online_sink().unwrap().set_access_path(path, true);
    let directory = tempfile::tempdir().unwrap();
    let files = album_files(directory.path(), &["0.jpg", "1.jpg"], "image");
    for index in 0..2 { stand.script.data("CreateBlob", &blob(index)); }
    stand.script.data("CreateAssets", &assets(&[("a0", "key-0", 0), ("a1", "key-1", 1)]));
    let held = stand.puts.hold_next();
    let receipt = upload_batch(&database, items(&[&files[0], &files[1]], &["key-0", "key-1"], 2)).await;
    held.entered().await;
    database.online_sink().unwrap().set_access_path(path, false);
    bound(crate::ffi::owners_drained(&database)).await.unwrap();
    held.release();
    bound(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!(stand.script.count("CreateBlob"), 2, "calls {:?}", stand.script.names());
    assert_eq!(stand.puts.seen.lock().unwrap().len(), 2, "calls {:?}", stand.script.names());
    assert_eq!(stand.script.count("CreateAssets"), 1, "the final mutation goes out under a blocked UID: {:?}", stand.script.names());
    assert_eq!(stand.script.purposes("CreateAssets").last(), Some(&NetworkPurpose::Transfer));
    assert_eq!(outcomes(&database, &receipt).await, ["confirmed a0", "confirmed a1"]);
    database.online_sink().unwrap().set_access_path(path, true);
    bound(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!((stand.script.count("CreateBlob"), stand.puts.seen.lock().unwrap().len(), stand.script.count("CreateAssets")), (2, 2, 1), "restoring access repeats nothing: {:?}", stand.script.names());
    database.close_now();
}
