use std::future::Future;
use std::sync::Arc;

use serde_json::{json, Value};

use super::flow_fixtures::{add_chat, cell, chat_row, one_revision};
use crate::ffi::wire::Cell;
use super::rig_events::events;
use super::rig_tests::{bound, Fault, Rig, World};
use super::upload_fixtures::add_uploads;
use crate::ffi::tape::Rows;
use crate::ffi::upload_wire::WireUploadRequest;
use crate::ffi::wire::WireUploadStatus;
use crate::ffi::{ReadFetch, ReadRequest};
use crate::test_wait::settled;
use crate::owners::write::upload::UploadFile;

fn chat_photo_models(models: &mut Value) {
    add_chat(models);
    add_uploads(models);
}

async fn rig() -> Rig {
    let rig = Rig::signed_as(World::new("server", "A", true), false, events(chat_photo_models)).await;
    rig.land("Chat", chat_row("c1", 0)).await;
    rig
}

fn source(name: &str, bytes: &[u8]) -> (tempfile::TempDir, String) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(name);
    std::fs::write(&path, bytes).unwrap();
    let path = path.to_str().unwrap().to_string();
    (directory, path)
}

fn request(path: &str, variables: Value) -> WireUploadRequest {
    let mut file = UploadFile::new(path);
    file.variables = variables.as_object().unwrap().clone();
    WireUploadRequest::of(&file)
}

fn entity(rig: &Rig, model: &str, id: &str) -> Arc<Rows> {
    let rows = Arc::new(Rows::default());
    drop(rig.database.watch(ReadRequest::Entity { model: model.into(), id: id.into(), fetch: ReadFetch::Never }, rows.clone()));
    rows
}

/// The status of `uploads[action]` of a row the places show.
fn status(rows: &Rows, id: &str, action: &str) -> Option<WireUploadStatus> {
    rows.0.lock().unwrap().iter().find(|row| row.id == id).and_then(|row| row.uploads.iter().find(|entry| entry.action == action).map(|entry| entry.upload.status))
}

/// The file URL of the copy of the library `uploads[action]` of a row shows.
fn local_url(rows: &Rows, id: &str, action: &str) -> Option<String> {
    rows.0.lock().unwrap().iter().find(|row| row.id == id).and_then(|row| row.uploads.iter().find(|entry| entry.action == action).and_then(|entry| entry.upload.local_url.clone()))
}

fn puts(rig: &Rig) -> usize { rig.world.log().iter().filter(|entry| entry.operation == "PUT").count() }

fn singleton_photo_model(models: &mut Value) {
    let user = models.as_array_mut().unwrap().iter_mut().find(|model| model["key"] == "User").unwrap();
    let mut action = crate::schema_fixtures::upload_declared("photo");
    action.mutation = Some("ChatUpdatePhoto".into());
    user["actions"].as_array_mut().unwrap().push(serde_json::to_value(action).unwrap());
    user["upload_steps"] = serde_json::to_value(crate::owners::write::upload::UploadOperations::test_steps()).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_singleton_upload_is_visible_on_its_current_row() {
    let rig = Rig::signed_as(World::new("server", "A", true), false, singleton_photo_model).await;
    let epoch = rig.database.session_epoch();
    let rows = Arc::new(Rows::default());
    let stream = rig.database.watch_query(r#"{"model":"User","relation":"profile","params":{}}"#, rows.clone());
    bound(stream.wait_for_initial_load()).await.unwrap();
    settled(&rig, "the singleton row is visible", || rows.len() == 1).await;
    assert!(status(&rows, "user", "photo").is_none());
    rig.database.set_online(false).await.unwrap();
    let (_directory, path) = source("photo.jpg", b"jpeg");

    bound(rig.database.upload(epoch, "User".into(), crate::schema::SINGLETON.into(), "photo".into(), request(&path, json!({})))).await.unwrap();
    bound(crate::ffi::settled(&rig.database)).await.unwrap();

    assert_eq!(status(&rows, "user", "photo"), Some(WireUploadStatus::Queued));
    assert_eq!(puts(&rig), 0);
    rig.database.close_now();
}

/// PUT, CreateBlob and ChatUpdatePhoto requests the stand saw.
fn blob_requests(rig: &Rig) -> (usize, usize, usize) {
    (puts(rig), rig.world.count("CreateBlob"), rig.world.count("ChatUpdatePhoto"))
}

/// P-XFER cancel of a single upload whose bytes the server already holds: the final request has not been handed to the transport.
#[tokio::test(flavor = "multi_thread")]
async fn offline_cached_cancel_before_transport() {
    let world = World::new("server", "A", true);
    let (directory, first_path) = source("first.jpg", b"jpeg");
    let database_path = directory.path().join("test.sqlite");
    let (rig, credentials) = Rig::signed_on_file(&database_path, world.clone(), singleton_photo_model).await;
    let database = &rig.database;
    let epoch = database.session_epoch();
    bound(database.refresh(epoch, "User".into(), Some("profile".into()), "{}".into())).await.unwrap();
    let upload = |path: &str| database.upload(epoch, "User".into(), crate::schema::SINGLETON.into(), "photo".into(), request(path, json!({})));
    let prime = bound(upload(&first_path)).await.unwrap();
    bound(database.confirmed(prime, false)).await.unwrap();
    bound(crate::ffi::settled(database)).await.unwrap();
    assert_eq!(blob_requests(&rig), (1, 1, 1));

    database.set_online(false).await.unwrap();
    let (_second_directory, second_path) = source("second.jpg", b"jpeg");
    let receipt = bound(upload(&second_path)).await.unwrap();
    bound(crate::ffi::settled(database)).await.unwrap();
    assert!(bound(database.cancel_upload(epoch, "User".into(), crate::schema::SINGLETON.into(), "photo".into())).await.unwrap(), "no final request was handed to the transport");
    assert!(matches!(bound(database.confirmed(receipt, false)).await, Err(crate::ffi::DbError::Interrupted { .. })));

    database.set_online(true).await.unwrap();
    bound(crate::ffi::settled(database)).await.unwrap();
    assert_eq!(blob_requests(&rig), (1, 1, 1), "no final request after reconnect");

    let secret = credentials.inner.value().unwrap();
    bound(database.close_database()).await.unwrap();
    drop(rig);
    let reopened = Rig::reopened_on_file(&database_path, &secret, world, singleton_photo_model).await;
    bound(crate::ffi::settled(&reopened.database)).await.unwrap();
    assert_eq!(blob_requests(&reopened), (1, 1, 1), "no final request after reopen");
    reopened.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn offline_reopen_withdraws_only_unsent_photo() {
    for sent in [false, true] {
        let world = World::new("server", "A", true);
        world.answer_with("ChatUpdatePhoto", json!({"data": {"chatUpdatePhoto": {"__typename": "User", "id": "user", "name": "after-photo"}}}));
        let (directory, photo) = source("photo.jpg", b"jpeg");
        let database_path = directory.path().join("test.sqlite");
        let (rig, credentials) = Rig::signed_on_file(&database_path, world.clone(), singleton_photo_model).await;
        let database = &rig.database;
        bound(database.refresh(database.session_epoch(), "User".into(), Some("profile".into()), "{}".into())).await.unwrap();
        let upload = || database.upload(database.session_epoch(), "User".into(), crate::schema::SINGLETON.into(), "photo".into(), request(&photo, json!({})));
        let held = super::rig_tests::Gate::new();
        if sent {
            world.fail_next("ChatUpdatePhoto", Fault::HoldCommitted(held.clone()));
            bound(upload()).await.unwrap();
            held.entered().await;
        } else {
            let prime = bound(upload()).await.unwrap();
            bound(database.confirmed(prime, false)).await.unwrap();
            database.set_online(false).await.unwrap();
            bound(upload()).await.unwrap();
        }
        bound(crate::ffi::owners_drained(database)).await.unwrap();
        assert_eq!(blob_requests(&rig), (1, 1, 1), "sent {sent}");
        bound(database.close_database()).await.unwrap();
        drop(rig);
        let file = || rusqlite::Connection::open_with_flags(&database_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let ready = "SELECT count(*), max(upload.transfer_id), max(coalesce(upload.cycle_id, op.cycle_id)) FROM op JOIN sync_upload AS upload ON upload.transfer_id = op.transfer_id WHERE op.origin_kind = 'transfer' AND op.intent_state = 'ready'";
        let (operations, transfer, cycle): (i64, Option<i64>, Option<i64>) = file().query_row(ready, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap();
        assert_eq!(operations, 1, "sent {sent}: one ready final operation before the reopen");
        let pair = super::crash_image_support::saved_pair(&database_path);
        assert_eq!(pair.is_some(), sent, "only a sent request holds a pair");
        let wire = world.log().len();
        let reopened = Rig::reopened(&database_path, &credentials.inner.value().expect("the saved credential"), world.clone(), singleton_photo_model, super::rig_tests::Start::SavedOffline).await;
        let database = &reopened.database;
        let named = || async {
            let row = bound(database.peek_row(database.session_epoch(), "User".into(), "user".into())).await.unwrap().expect("the singleton row");
            cell(&reopened, "User", &row, "name") == super::flow_fixtures::text("after-photo")
        };
        bound(crate::ffi::owners_drained(database)).await.unwrap();
        assert_eq!(super::crash_image_support::queue_now(database).await, 1, "sent {sent}: queued before cancel");
        assert_eq!(named().await, !sent, "sent {sent}: the row before cancel");
        assert_eq!(bound(database.cancel_upload(database.session_epoch(), "User".into(), crate::schema::SINGLETON.into(), "photo".into())).await.unwrap(), !sent, "sent {sent}");
        bound(crate::ffi::owners_drained(database)).await.unwrap();
        assert_eq!(super::crash_image_support::queue_now(database).await, usize::from(sent), "sent {sent}: queued after cancel");
        assert_eq!(world.log().len(), wire, "sent {sent}: no wire request while offline");
        database.set_online(true).await.unwrap();
        reopened.settle().await;
        assert_eq!(super::crash_image_support::queue_now(database).await, 0, "sent {sent}");
        assert_eq!(blob_requests(&reopened), (1, 1, 1), "sent {sent}: no new PUT, blob or application");
        assert!(named().await, "sent {sent}: the applied photo is on the row");
        let attempts: Vec<_> = world.log().into_iter().filter(|entry| entry.operation == "ChatUpdatePhoto").map(|entry| (entry.request_id, entry.sequence, entry.body)).collect();
        assert_eq!(attempts, vec![attempts[0].clone(); 1 + usize::from(sent)], "sent {sent}: only a sent request is replayed, unchanged");
        assert!(!sent || (attempts[0].0 == pair && attempts[0].1.is_some()), "{attempts:?}");
        bound(database.close_database()).await.unwrap();
        let outcome: String = file().query_row("SELECT iif(kind = 'confirmed', kind, kind || ':' || coalesce(value, '')) FROM outcome WHERE owner = 'transfer' AND id = ?1 AND cycle_id = ?2", [transfer, cycle], |row| row.get(0)).unwrap();
        assert_eq!(outcome, if sent { "confirmed" } else { "discarded:upload_cancelled" });
    }
}

/// P-XFER and D-479: a single upload held by the rate pause of its epoch is still unsent: cancel takes it back, and a second identical upload that is not cancelled goes out once when the pause ends.
#[tokio::test(flavor = "multi_thread")]
async fn rate_pause_cached_withdraw() {
    let rig = Rig::signed_as(World::new("server", "A", true), false, singleton_photo_model).await;
    let database = &rig.database;
    let epoch = database.session_epoch();
    bound(database.refresh(epoch, "User".into(), Some("profile".into()), "{}".into())).await.unwrap();
    let upload = |path: &str| database.upload(epoch, "User".into(), crate::schema::SINGLETON.into(), "photo".into(), request(path, json!({})));
    let (_first_directory, first_path) = source("first.jpg", b"jpeg");
    let prime = bound(upload(&first_path)).await.unwrap();
    bound(database.confirmed(prime, false)).await.unwrap();
    rig.settle().await;
    assert_eq!(blob_requests(&rig), (1, 1, 1));

    rig.world.fail_next("Thread", Fault::Answer(json!({"error": "RATE_LIMITED", "retryAfter": 120})));
    let refused = bound(database.load(epoch, "Message".into(), "thread".into(), json!({"chatId": "c1"}).to_string())).await;
    assert!(matches!(refused, Err(crate::ffi::DbError::Session { code: crate::ffi::SessionCode::RateLimited, .. })), "rate refusal: {refused:?}");

    let (_second_directory, second_path) = source("second.jpg", b"jpeg");
    let armed = rig.clock.armed();
    let receipt = bound(upload(&second_path)).await.unwrap();
    let mut pending = std::pin::pin!(database.confirmed(receipt, false));
    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(pending.as_mut().poll(cx).is_pending())).await);
    bound(rig.clock.await_armed(armed)).await;
    rig.clock.advance(60_000);
    // The writes are not quiet while the pause holds one, so only the owners are drained here.
    bound(crate::ffi::owners_drained(database)).await.unwrap();
    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(pending.as_mut().poll(cx).is_pending())).await, "the receipt is pending during the pause");
    assert_eq!(blob_requests(&rig), (1, 1, 1), "no request during the pause");

    assert!(bound(database.cancel_upload(epoch, "User".into(), crate::schema::SINGLETON.into(), "photo".into())).await.unwrap(), "no final request was handed to the transport");
    assert!(matches!(bound(pending).await, Err(crate::ffi::DbError::Interrupted { .. })));

    let (_third_directory, third_path) = source("third.jpg", b"jpeg");
    let armed = rig.clock.armed();
    let fresh = bound(upload(&third_path)).await.unwrap();
    let mut held = std::pin::pin!(database.confirmed(fresh, false));
    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(held.as_mut().poll(cx).is_pending())).await);
    bound(rig.clock.await_armed(armed)).await;
    bound(crate::ffi::owners_drained(database)).await.unwrap();
    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(held.as_mut().poll(cx).is_pending())).await, "the new upload is held until the pause ends");
    assert_eq!(blob_requests(&rig), (1, 1, 1), "no request before the pause ends");

    rig.clock.advance(61_000);
    bound(held).await.unwrap();
    rig.settle().await;
    assert_eq!(blob_requests(&rig), (1, 1, 2), "only the new upload is sent");
    database.close_now();
}

/// A singleton upload that failed on its PUT, then `discard` or `retry` by `row_id`: the answer is accepted, the status after, the PUTs sent after the failure.
async fn singleton_row_recovery(discard: bool, row_id: &str) -> (bool, Option<WireUploadStatus>, usize) {
    let rig = Rig::signed_as(World::new("server", "A", true), false, singleton_photo_model).await;
    let epoch = rig.database.session_epoch();
    let rows = Arc::new(Rows::default());
    let stream = rig.database.watch_query(r#"{"model":"User","relation":"profile","params":{}}"#, rows.clone());
    bound(stream.wait_for_initial_load()).await.unwrap();
    settled(&rig, "the singleton row is visible", || rows.len() == 1).await;
    let (_directory, path) = source("photo.jpg", b"jpeg");
    rig.world.fail_next("PUT", Fault::Http(400));
    bound(rig.database.upload(epoch, "User".into(), crate::schema::SINGLETON.into(), "photo".into(), request(&path, json!({})))).await.unwrap();
    settled(&rig, "the singleton upload failed on the row", || status(&rows, "user", "photo") == Some(WireUploadStatus::Failed)).await;
    let before = puts(&rig);
    let accepted = if discard {
        bound(rig.database.discard(epoch, "User".into(), row_id.into(), Some("photo".into()))).await.is_ok()
    } else {
        bound(rig.database.retry(epoch, "User".into(), row_id.into(), Some("photo".into()), None)).await.is_ok()
    };
    if accepted { bound(crate::ffi::settled(&rig.database)).await.unwrap(); }
    let outcome = (accepted, status(&rows, "user", "photo"), puts(&rig) - before);
    rig.database.close_now();
    outcome
}

#[tokio::test(flavor = "multi_thread")]
async fn singleton_row_recovery_discards_by_the_visible_row_and_the_literal_singleton() {
    for row_id in ["user", crate::schema::SINGLETON] {
        assert_eq!(singleton_row_recovery(true, row_id).await, (true, None, 0), "{row_id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn singleton_row_recovery_retries_by_the_visible_row_and_the_literal_singleton() {
    for row_id in ["user", crate::schema::SINGLETON] {
        let (accepted, _, sent) = singleton_row_recovery(false, row_id).await;
        assert_eq!((accepted, sent), (true, 1), "{row_id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_current_row_cancels_a_restored_singleton_upload() {
    let world = World::new("server", "A", true);
    let (directory, path) = source("photo.jpg", b"jpeg");
    let database_path = directory.path().join("test.sqlite");
    let (first, credentials) = Rig::signed_on_file(&database_path, world.clone(), singleton_photo_model).await;
    let first_epoch = first.database.session_epoch();
    bound(first.database.refresh(first_epoch, "User".into(), Some("profile".into()), "{}".into())).await.unwrap();
    first.database.set_online(false).await.unwrap();
    let send = |path: &str| request(path, json!({}));
    bound(first.database.upload(first_epoch, "User".into(), crate::schema::SINGLETON.into(), "photo".into(), send(&path))).await.unwrap();
    let secret = credentials.inner.value().unwrap();
    bound(first.database.close_database()).await.unwrap();
    drop(first);

    world.fail_next("CreateBlob", Fault::Down);
    let reopened = Rig::reopened_on_file(&database_path, &secret, world, singleton_photo_model).await;
    let database = &reopened.database;
    let epoch = database.session_epoch();
    database.set_online(false).await.unwrap();
    let row = bound(database.peek_row(epoch, "User".into(), "user".into())).await.unwrap().unwrap();
    let shown = row.uploads.iter().find(|entry| entry.action == "photo").expect("the current row shows the saved upload");
    let status = database.subscribe_values(epoch, ReadRequest::RowUpload { model: "User".into(), id: row.id.clone(), action: "photo".into() });
    let seen = status_until(&status, "the saved singleton upload", |value| {
        matches!(value, crate::ffi::ReadValue::Status { upload, .. } if upload.status != WireUploadStatus::Done)
    }).await;
    assert!(shown.upload.local_url.is_some(), "the restored upload holds its durable copy");
    assert!(matches!(&seen, crate::ffi::ReadValue::Status { upload, .. } if upload.local_url == shown.upload.local_url), "row upload: {:?}, status delivery: {seen:?}", shown.upload);
    let queue = database.subscribe_values(epoch, ReadRequest::Operations);
    let Some(crate::ffi::ReadValue::Operations { items, .. }) = bound(queue.pull_next()).await else {
        panic!("the operation queue did not publish its snapshot");
    };
    assert!(items.iter().any(|item| item.row_id == crate::schema::SINGLETON && item.action == "photo" && item.upload.as_ref().is_some_and(|upload| upload.local_url == shown.upload.local_url)), "the queue keeps the exact transfer and its durable copy");
    assert!(matches!(bound(database.cancel_upload(epoch, "User".into(), "other".into(), "photo".into())).await, Err(crate::ffi::DbError::NotFound { .. })));
    assert!(bound(database.cancel_upload(epoch, "User".into(), row.id.clone(), "photo".into())).await.unwrap());
    status_until(&status, "completion of the cancelled singleton upload", |value| {
        matches!(value, crate::ffi::ReadValue::Status { upload, .. } if upload.status == WireUploadStatus::Done)
    }).await;
    let after = bound(database.peek_row(epoch, "User".into(), row.id)).await.unwrap().unwrap();
    assert!(after.uploads.is_empty(), "the committed cancellation removes the upload");
    bound(database.upload(epoch, "User".into(), crate::schema::SINGLETON.into(), "photo".into(), send(&path))).await.unwrap();
    assert_eq!(puts(&reopened), 0);
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_upload_replaces_a_queued_upload_for_the_same_target() {
    for singleton in [false, true] {
        let (rig, model, type_id, row_id, action, variables) = if singleton {
            let rig = Rig::signed_as(World::new("server", "A", true), false, singleton_photo_model).await;
            let epoch = rig.database.session_epoch();
            bound(rig.database.refresh(epoch, "User".into(), Some("profile".into()), "{}".into())).await.unwrap();
            (rig, "User", crate::schema::SINGLETON, "user", "photo", json!({}))
        } else {
            (rig().await, "Chat", "c1", "c1", "update_photo", json!({"id": "c1"}))
        };
        let database = &rig.database;
        let epoch = database.session_epoch();
        database.set_online(false).await.unwrap();
        let (_old_directory, old_path) = source("old.jpg", b"old image");
        let (_new_directory, new_path) = source("new.jpg", b"new image");
        let first = bound(database.upload(epoch, model.into(), type_id.into(), action.into(), request(&old_path, variables.clone()))).await.unwrap();

        let second = bound(database.upload(epoch, model.into(), row_id.into(), action.into(), request(&new_path, variables))).await.expect("replace a queued upload");
        assert!(matches!(bound(database.confirmed(first, false)).await, Err(crate::ffi::DbError::Interrupted { .. })));
        let queue = database.subscribe_values(epoch, ReadRequest::Operations);
        let Some(crate::ffi::ReadValue::Operations { items, .. }) = bound(queue.pull_next()).await else {
            panic!("the operation queue did not publish its snapshot");
        };
        let rows: Vec<_> = items.iter().filter(|item| item.action == action && item.upload.is_some()).map(|item| item.row_id.as_str()).collect();
        assert_eq!(rows, [row_id]);
        if singleton {
            let type_cancel = bound(database.cancel_upload(epoch, model.into(), type_id.into(), action.into())).await;
            assert!(matches!(type_cancel, Err(crate::ffi::DbError::NotFound { .. })));
        }
        bound(database.discard(epoch, model.into(), row_id.into(), Some(action.into()))).await.unwrap();
        assert!(matches!(bound(database.confirmed(second, false)).await, Err(crate::ffi::DbError::Interrupted { .. })));
        assert_eq!(puts(&rig), 0);
        database.close_now();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_upload_is_refused_while_the_previous_final_mutation_is_with_the_server() {
    let rig = rig().await;
    let database = &rig.database;
    let epoch = database.session_epoch();
    let (_directory, path) = source("photo.jpg", b"photo");
    let (_replacement_directory, replacement_path) = source("next.jpg", b"next photo");
    let upload = || database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})));
    let final_mutation = rig.world.hold_next("ChatUpdatePhoto");
    let first = bound(upload()).await.unwrap();
    final_mutation.entered().await;

    let second = bound(upload()).await;
    assert!(matches!(second, Err(crate::ffi::DbError::PreviousUploadRunning { .. })), "{second:?}");
    assert!(!bound(database.cancel_upload(epoch, "Chat".into(), "c1".into(), "update_photo".into())).await.unwrap(), "the final request is with the transport");
    let queue = database.subscribe_values(epoch, ReadRequest::Operations);
    let has_photo = |value: &crate::ffi::ReadValue| matches!(value, crate::ffi::ReadValue::Operations { items, .. } if items.iter().any(|item| item.model == "Chat" && item.row_id == "c1" && item.action == "update_photo"));
    status_until(&queue, "the previous upload in the queue", has_photo).await;
    final_mutation.release();
    let empty = status_until(&queue, "the previous upload leaving the queue", |value| matches!(value, crate::ffi::ReadValue::Operations { .. }) && !has_photo(value)).await;
    let replacement = bound(database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&replacement_path, json!({"id": "c1"})))).await;
    let replacement = replacement.unwrap_or_else(|error| panic!("replacement refused after {empty:?}: {error:?}"));
    bound(database.confirmed(replacement, false)).await.unwrap();
    bound(database.confirmed(first, false)).await.unwrap();
    let signed_ids: Vec<Value> = rig.world.log().into_iter().filter(|entry| entry.operation == "ChatUpdatePhoto").map(|entry| serde_json::from_str::<Value>(&entry.body).unwrap()["variables"]["signedId"].clone()).collect();
    assert_eq!(signed_ids.len(), 2);
    assert!(signed_ids.iter().all(Value::is_string));
    assert_ne!(signed_ids[0], signed_ids[1]);
    assert_eq!(puts(&rig), 2);
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_upload_replaces_an_active_file_step_before_the_final_mutation() {
    for step in ["CreateBlob", "PUT", "InitMultipart"] {
        let (old_directory, old_path) = source("old.jpg", b"old image");
        let database_path = old_directory.path().join("test.sqlite");
        let (rig, secret) = if step == "InitMultipart" {
            std::fs::OpenOptions::new().write(true).open(&old_path).unwrap()
                .set_len(11 * crate::owners::write::upload::MEBIBYTE).unwrap();
            let (rig, credentials) = Rig::signed_on_file(&database_path, World::new("server", "A", true), events(chat_photo_models)).await;
            rig.land("Chat", chat_row("c1", 0)).await;
            (rig, Some(credentials.inner.value().unwrap()))
        } else {
            (rig().await, None)
        };
        let database = &rig.database;
        let epoch = database.session_epoch();
        let (_new_directory, new_path) = source("new.jpg", b"new image");
        let upload = |path: &str| database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(path, json!({"id": "c1"})));
        let active_step = rig.world.hold_next(step);
        let first = bound(upload(&old_path)).await.unwrap();
        active_step.entered().await;

        let second = bound(upload(&new_path)).await.expect("replace the active file step");
        active_step.release();
        assert!(matches!(bound(database.confirmed(first, false)).await, Err(crate::ffi::DbError::Interrupted { .. })));
        bound(database.confirmed(second, false)).await.unwrap();
        if step == "InitMultipart" {
            settled(&rig, "the replaced multipart is aborted", || rig.world.count("AbortMultipart") == 1).await;
            assert_eq!(rig.world.count("PresignParts"), 0);
            assert_eq!(puts(&rig), 1);
        }
        bound(crate::ffi::settled(database)).await.unwrap();
        assert_eq!(rig.world.count("ChatUpdatePhoto"), 1, "{step}: only the replacement sends its final mutation");
        if let Some(secret) = secret {
            let world = rig.world.clone();
            bound(database.close_database()).await.unwrap();
            drop(rig);
            let reopened = Rig::reopened_on_file(&database_path, &secret, world, events(chat_photo_models)).await;
            bound(crate::ffi::settled(&reopened.database)).await.unwrap();
            assert_eq!(reopened.world.count("AbortMultipart"), 1, "restart does not repeat cleanup");
            assert_eq!(reopened.world.count("ChatUpdatePhoto"), 1, "restart does not repeat the mutation");
            reopened.database.close_now();
        } else {
            database.close_now();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn confirmed_after_discard_same_as_explicit_discard() {
    let mut observed = Vec::new();
    for automatic in [false, true] {
        let rig = rig().await;
        let chat = entity(&rig, "Chat", "c1");
        settled(&rig, "the chat is visible", || chat.len() == 1).await;
        let (_directory, path) = source("logo.jpg", b"jpeg");
        let epoch = rig.database.session_epoch();
        rig.world.fail_next("PUT", Fault::Http(400));
        let receipt = bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
        settled(&rig, "the upload failed", || status(&chat, "c1", "update_photo") == Some(WireUploadStatus::Failed)).await;
        let url = local_url(&chat, "c1", "update_photo").unwrap();
        let copy = std::path::PathBuf::from(url.strip_prefix("file://").unwrap());
        assert!(copy.exists());
        if automatic {
            assert!(matches!(bound(rig.database.confirmed(receipt.clone(), true)).await, Err(crate::ffi::DbError::Rejected { kept: false, .. })));
        } else {
            bound(rig.database.discard(epoch, "Chat".into(), "c1".into(), Some("update_photo".into()))).await.unwrap();
        }
        settled(&rig, "the discarded upload is gone", || status(&chat, "c1", "update_photo").is_none()).await;
        let repeated = bound(rig.database.confirmed(receipt, false)).await.map(|confirmed| confirmed.value.map(|row| row.id)).map_err(|error| super::cases::error_kind(&error));
        let queue = crate::ffi::tests::queue_view_tests::queued(&rig.database).len();
        let visible = status(&chat, "c1", "update_photo");
        observed.push((queue, copy.exists(), visible, repeated));
        let discarded_again = bound(rig.database.discard(epoch, "Chat".into(), "c1".into(), Some("update_photo".into()))).await;
        assert!(matches!(discarded_again, Err(crate::ffi::DbError::NotFound { .. })), "{discarded_again:?}");
        bound(rig.database.close_database()).await.unwrap();
    }
    assert_eq!(observed[0], observed[1], "the two discard paths leave the same public state");
}

#[tokio::test(flavor = "multi_thread")]
async fn xfer_put_response_limit() {
    let rig = rig().await;
    let chat = entity(&rig, "Chat", "c1");
    settled(&rig, "the chat is visible", || chat.len() == 1).await;
    let (_directory, path) = source("logo.jpg", b"jpeg");
    let epoch = rig.database.session_epoch();
    let limit = crate::transport::MAX_PUT_RESPONSE_BYTES;
    rig.world.fail_next("PUT", Fault::ResponseTooLarge(limit));
    let receipt = bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
    let result = bound(rig.database.confirmed(receipt, false)).await;
    assert!(matches!(result, Err(crate::ffi::DbError::Rejected { failure, kept: true }) if failure.kind == "response_too_large" && failure.response_limit == Some(limit)), "the upload keeps the typed response limit");
    settled(&rig, "the upload failed", || status(&chat, "c1", "update_photo") == Some(WireUploadStatus::Failed)).await;
    assert_eq!(puts(&rig), 1);
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn xfer_confirmed_discard_exact_op() {
    let rig = rig().await;
    rig.land("Chat", chat_row("c2", 0)).await;
    let chat = entity(&rig, "Chat", "c1");
    settled(&rig, "the chat is visible", || chat.len() == 1).await;
    let (_directory, path) = source("logo.jpg", b"jpeg");
    let epoch = rig.database.session_epoch();
    rig.database.set_online(false).await.unwrap();
    let upload = bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
    let put = rig.world.hold_then("PUT", Fault::Http(400));
    let held = rig.world.hold_next("ChatPin");
    rig.database.set_online(true).await.unwrap();
    put.entered().await;
    let other = bound(rig.database.act(epoch, "Chat".into(), "c2".into(), "pin".into(), "{}".into(), json!({"pinned": true}).to_string())).await.unwrap();
    held.entered().await;
    put.release();
    settled(&rig, "the upload fails while the other operation is held", || status(&chat, "c1", "update_photo") == Some(WireUploadStatus::Failed)).await;
    let copy = local_url(&chat, "c1", "update_photo").unwrap();
    let before = bound(rig.database.read_row(epoch, "Chat".into(), "c1".into())).await.unwrap().unwrap();
    assert!(matches!(bound(rig.database.confirmed(upload, true)).await, Err(crate::ffi::DbError::Rejected { kept: false, .. })));
    let after = bound(rig.database.read_row(epoch, "Chat".into(), "c1".into())).await.unwrap().unwrap();
    assert_eq!(after.cells, before.cells);
    assert!(!std::path::Path::new(copy.strip_prefix("file://").unwrap()).exists());
    assert!(crate::ffi::tests::queue_view_tests::queued(&rig.database).iter().any(|entry| Some(entry.id.0) == other.operation));
    held.release();
    assert!(bound(rig.database.confirmed(other, false)).await.is_ok());
    assert_eq!(rig.world.count("ChatPin"), 1);
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn xfer_confirmed_parallel_discard() {
    let rig = rig().await;
    let chat = entity(&rig, "Chat", "c1");
    settled(&rig, "the chat is visible", || chat.len() == 1).await;
    let (_directory, path) = source("logo.jpg", b"jpeg");
    let epoch = rig.database.session_epoch();
    let held = rig.world.hold_then("PUT", Fault::Http(400));
    let receipt = bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
    let operation = receipt.operation.unwrap();
    held.entered().await;
    let before = rig.database.life.waiting_calls();
    let first = { let db = rig.database.clone(); let receipt = receipt.clone(); rig.spawn(async move { db.confirmed(receipt, true).await }) };
    let second = { let db = rig.database.clone(); rig.spawn(async move { db.confirmed(receipt, false).await }) };
    settled(&rig, "both receipts wait for failure", || rig.database.life.waiting_calls() >= before + 2).await;
    let shared = rig.database.db.clone();
    let entered = Arc::new(crate::test_wait::Flag::default());
    let release = Arc::new(crate::test_wait::Flag::default());
    let commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (probe, done, count) = (entered.clone(), release.clone(), commits.clone());
    *shared.after_commit.lock().unwrap() = Some(Box::new(move |result| {
        if !result.queue_operations.get(&operation).is_some_and(Option::is_none) { return; }
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        probe.set();
        done.wait_blocking("release the rollback announcement");
    }));
    held.release();
    entered.wait("the rollback commits").await;
    assert!(!first.is_finished() && !second.is_finished());
    release.set();
    let first = bound(first).await.unwrap();
    let second = bound(second).await.unwrap();
    match (first, second) {
        (Err(crate::ffi::DbError::Rejected { failure: a, kept: false }), Err(crate::ffi::DbError::Rejected { failure: b, kept: false })) => {
            assert_eq!((a.kind, a.message), (b.kind, b.message));
        }
        pair => panic!("both waiters must receive the discarded failure: {pair:?}"),
    }
    settled(&rig, "the discarded upload is gone", || status(&chat, "c1", "update_photo").is_none()).await;
    assert_eq!(commits.load(std::sync::atomic::Ordering::SeqCst), 1);
    *shared.after_commit.lock().unwrap() = None;
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn xfer_confirmed_old_failed_cycle_does_not_discard_retry() {
    let rig = rig().await;
    let chat = entity(&rig, "Chat", "c1");
    settled(&rig, "the chat is visible", || chat.len() == 1).await;
    let (_directory, path) = source("logo.jpg", b"jpeg");
    let epoch = rig.database.session_epoch();
    rig.world.fail_next("PUT", Fault::Http(400));
    let first = bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
    settled(&rig, "the first cycle failed", || status(&chat, "c1", "update_photo") == Some(WireUploadStatus::Failed)).await;
    let copy = local_url(&chat, "c1", "update_photo").unwrap();
    let held = rig.world.hold_next("PUT");
    let retry = bound(rig.database.retry(epoch, "Chat".into(), "c1".into(), Some("update_photo".into()), None)).await.unwrap();
    held.entered().await;
    assert!(matches!(bound(rig.database.confirmed(first, true)).await, Err(crate::ffi::DbError::Rejected { kept: true, .. })));
    assert!(std::path::Path::new(copy.strip_prefix("file://").unwrap()).exists());
    assert!(local_url(&chat, "c1", "update_photo").is_some());
    held.release();
    assert!(bound(rig.database.confirmed(retry, false)).await.is_ok());
    rig.database.close_now();
}

/// P-APP-08: the photo of a group goes through the steps of the project, the chat shows `uploads["update_photo"]` from the commit that queued it until the commit that ends it, and the logo of the answer after it.
#[tokio::test(flavor = "multi_thread")]
async fn flow_chat_photo_upload() {
    let rig = rig().await;
    let chat = entity(&rig, "Chat", "c1");
    settled(&rig, "the chat shows", || chat.len() == 1).await;
    let (_directory, path) = source("logo.jpg", b"jpeg");
    let epoch = rig.database.session_epoch();
    let hold = rig.world.hold_next("PUT");

    let receipt = bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
    hold.entered().await;
    settled(&rig, "the chat shows the upload while the file is in the network", || status(&chat, "c1", "update_photo") == Some(WireUploadStatus::Uploading)).await;
    hold.release();
    bound(rig.database.confirmed(receipt, false)).await.unwrap();
    settled(&rig, "the logo of the answer stands and the upload is gone", || cell(&rig, "Chat", &chat.0.lock().unwrap()[0], "logoUrl") == super::flow_fixtures::text("https://cdn/logo-sig1") && status(&chat, "c1", "update_photo").is_none()).await;
    assert_eq!((rig.world.count("CreateBlob"), puts(&rig), rig.world.count("ChatUpdatePhoto")), (1, 1, 1), "one blob, one PUT, one mutation");
    rig.database.close_now();
}

/// P-APP-14, P-APP-08: a refused file fails its upload on the row with the error, `retry` sends it again, a second refusal is removed by `discard`.
#[tokio::test(flavor = "multi_thread")]
async fn flow_chat_photo_retry_and_discard() {
    let rig = rig().await;
    let chat = entity(&rig, "Chat", "c1");
    settled(&rig, "the chat shows", || chat.len() == 1).await;
    let (_directory, path) = source("logo.jpg", b"jpeg");
    let epoch = rig.database.session_epoch();

    rig.world.fail_next("PUT", Fault::Http(400));
    bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
    settled(&rig, "the upload failed on the row", || status(&chat, "c1", "update_photo") == Some(WireUploadStatus::Failed)).await;

    let again = bound(rig.database.retry(epoch, "Chat".into(), "c1".into(), Some("update_photo".into()), None)).await.unwrap();
    bound(rig.database.confirmed(again, false)).await.unwrap();
    settled(&rig, "the retry delivered the logo", || cell(&rig, "Chat", &chat.0.lock().unwrap()[0], "logoUrl") != Cell::Null && status(&chat, "c1", "update_photo").is_none()).await;

    let (_other_directory, other) = source("logo2.jpg", b"another jpeg");
    rig.world.fail_next("PUT", Fault::Http(400));
    bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&other, json!({"id": "c1"})))).await.unwrap();
    settled(&rig, "the second upload failed", || status(&chat, "c1", "update_photo") == Some(WireUploadStatus::Failed)).await;
    bound(rig.database.discard(epoch, "Chat".into(), "c1".into(), Some("update_photo".into()))).await.unwrap();
    settled(&rig, "the discard removed the upload", || status(&chat, "c1", "update_photo").is_none()).await;
    assert_eq!(rig.world.count("ChatUpdatePhoto"), 1, "only the retry reached the server");
    rig.database.close_now();
}

/// P-XFER-29 xfer_prop_upload_state_reaches_row_streams: the commit of the `sync_upload` row of X gives every stream of X the new `uploads[action]` at one revision.
#[tokio::test(flavor = "multi_thread")]
async fn xfer_prop_upload_state_reaches_row_streams() {
    let rig = rig().await;
    let chat = entity(&rig, "Chat", "c1");
    let list = Arc::new(Rows::default());
    let stream = rig.database.watch_query(r#"{"model":"Chat","relation":"all","params":{}}"#, list.clone());
    bound(stream.wait_for_initial_load()).await.unwrap();
    settled(&rig, "both places show the chat", || chat.len() == 1 && list.len() == 1).await;
    let (_directory, path) = source("logo.jpg", b"jpeg");
    let epoch = rig.database.session_epoch();
    let hold = rig.world.hold_next("PUT");

    let receipt = bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
    hold.entered().await;
    settled(&rig, "both places show the uploading upload", || [&chat, &list].iter().all(|rows| status(rows, "c1", "update_photo") == Some(WireUploadStatus::Uploading))).await;
    let first = |rows: &Rows| rows.1.lock().unwrap().iter().find(|seen| seen.rows.iter().any(|row| row.uploads.iter().any(|entry| entry.action == "update_photo"))).map(|seen| seen.revision);
    assert!(first(&chat).is_some() && first(&list).is_some(), "a place never showed the upload {:?} {:?}", first(&chat), first(&list));
    one_revision(&rig, &[&chat, &list]).await;
    hold.release();
    bound(rig.database.confirmed(receipt, false)).await.unwrap();
    settled(&rig, "both places end the upload", || [&chat, &list].iter().all(|rows| status(rows, "c1", "update_photo").is_none())).await;
    rig.database.close_now();
}

async fn status_until(stream: &crate::ffi::ReadStream, what: &str, wanted: impl Fn(&crate::ffi::ReadValue) -> bool) -> crate::ffi::ReadValue {
    loop {
        let value = crate::test_wait::within(stream.pull_next()).await.unwrap_or_else(|| panic!("the stream ended before {what}"));
        if wanted(&value) { return value; }
    }
}

fn blob_stream(rig: &Rig, action: &str) -> Arc<crate::ffi::ReadStream> {
    rig.database.subscribe_values(rig.database.session_epoch(), ReadRequest::Blob { model: "Chat".into(), id: "c1".into(), action: action.into() })
}

/// P-XFER-23 through the stream `Blob`: the status carries the file URL of the copy from the end of the copy until the transfer is removed.
#[tokio::test(flavor = "multi_thread")]
async fn xfer_status_local_url() {
    use crate::ffi::ReadValue;
    let rig = rig().await;
    let chat = entity(&rig, "Chat", "c1");
    settled(&rig, "the chat shows", || chat.len() == 1).await;
    let stream = blob_stream(&rig, "update_photo");
    let (_directory, path) = source("logo.jpg", b"jpeg");
    let epoch = rig.database.session_epoch();
    let hold = rig.world.hold_next("PUT");
    let receipt = bound(rig.database.upload(epoch, "Chat".into(), "c1".into(), "update_photo".into(), request(&path, json!({"id": "c1"})))).await.unwrap();
    hold.entered().await;
    let ReadValue::Status { upload: crate::ffi::WireUpload { local_url: Some(url), .. }, .. } = status_until(&stream, "the copy has a URL", |value| matches!(value, ReadValue::Status { upload: crate::ffi::WireUpload { local_url: Some(_), .. }, .. })).await else { unreachable!() };
    assert!(url.starts_with("file://") && std::path::Path::new(&url["file://".len()..]).exists(), "{url}");
    hold.release();
    bound(rig.database.confirmed(receipt, false)).await.unwrap();
    status_until(&stream, "the URL goes with the transfer", |value| matches!(value, ReadValue::Status { upload: crate::ffi::WireUpload { local_url: None, .. }, .. })).await;
    rig.database.close_now();
}


async fn operation_pairs(rig: &Rig, epoch: u64) -> Vec<(String, String)> {
    let queue = rig.database.subscribe_values(epoch, ReadRequest::Operations);
    let Some(crate::ffi::ReadValue::Operations { items, .. }) = bound(queue.pull_next()).await else {
        panic!("the operation queue did not publish its snapshot");
    };
    items.iter().map(|item| (item.row_id.clone(), item.action.clone())).collect()
}

async fn row_shapes(rig: &Rig, epoch: u64) -> (Vec<String>, Vec<String>, Vec<(String, String)>) {
    let actions = |row: Option<crate::ffi::WireRow>| row.map(|row| row.uploads.into_iter().map(|entry| entry.action).collect::<Vec<_>>()).unwrap_or_default();
    let parent = bound(rig.database.peek_row(epoch, "Chat".into(), "c1".into())).await.unwrap();
    let child = bound(rig.database.peek_row(epoch, "Chat".into(), "c1:child".into())).await.unwrap();
    (actions(parent), actions(child), operation_pairs(rig, epoch).await)
}

#[tokio::test(flavor = "multi_thread")]
async fn transfer_row_identity_selection() {
    for target in ["c1:child", "c1-child"] {
        let rig = rig().await;
        rig.land("Chat", chat_row(target, 0)).await;
        let database = &rig.database;
        let epoch = database.session_epoch();
        database.set_online(false).await.unwrap();
        let (_directory, path) = source("photo.jpg", b"photo");
        bound(database.upload(epoch, "Chat".into(), target.into(), "update_photo".into(), request(&path, json!({"id": target})))).await.unwrap();
        bound(crate::ffi::settled(database)).await.unwrap();
        let expected = vec![(target.to_string(), "update_photo".to_string())];
        assert_eq!(operation_pairs(&rig, epoch).await, expected, "{target}");
        let discarded = bound(database.discard(epoch, "Chat".into(), "c1".into(), None)).await;
        assert!(matches!(discarded, Err(crate::ffi::DbError::NotFound { .. })), "{target}: {discarded:?}");
        bound(crate::ffi::settled(database)).await.unwrap();
        assert_eq!(operation_pairs(&rig, epoch).await, expected, "{target}");
        assert!(matches!(bound(database.cancel_upload(epoch, "Chat".into(), target.into(), "update_photo".into())).await, Ok(true)), "{target}");
        assert_eq!(puts(&rig), 0, "{target}");
        database.close_now();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn transfer_row_identity_reopen() {
    let world = World::new("server", "A", true);
    let (directory, path) = source("photo.jpg", b"jpeg");
    let database_path = directory.path().join("test.sqlite");
    let (first, credentials) = Rig::signed_on_file(&database_path, world.clone(), events(chat_photo_models)).await;
    first.land("Chat", chat_row("c1", 0)).await;
    first.land("Chat", chat_row("c1:child", 0)).await;
    let first_epoch = first.database.session_epoch();
    first.database.set_online(false).await.unwrap();
    bound(first.database.upload(first_epoch, "Chat".into(), "c1:child".into(), "update_photo".into(), request(&path, json!({"id": "c1:child"})))).await.unwrap();
    bound(crate::ffi::settled(&first.database)).await.unwrap();
    let before = row_shapes(&first, first_epoch).await;
    let secret = credentials.inner.value().unwrap();
    bound(first.database.close_database()).await.unwrap();
    drop(first);

    world.fail_next("CreateBlob", Fault::Down);
    let reopened = Rig::reopened_on_file(&database_path, &secret, world, events(chat_photo_models)).await;
    let database = &reopened.database;
    let epoch = database.session_epoch();
    database.set_online(false).await.unwrap();
    bound(crate::ffi::settled(database)).await.unwrap();
    let after = row_shapes(&reopened, epoch).await;
    let cancelled = bound(database.cancel_upload(epoch, "Chat".into(), "c1:child".into(), "update_photo".into())).await;
    let sent = puts(&reopened);
    database.close_now();
    let shape = (Vec::<String>::new(), vec!["update_photo".to_string()], vec![("c1:child".to_string(), "update_photo".to_string())]);
    assert_eq!(before, shape);
    assert_eq!(after, shape);
    assert!(matches!(cancelled, Ok(true)), "{cancelled:?}");
    assert_eq!(sent, 0);
}
