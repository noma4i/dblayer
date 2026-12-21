use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use serde_json::json;
use super::rig_tests::{bound, Rig};
use crate::ffi::tests::lifecycle_tests::named;
use crate::ffi::tape::StreamDelivery;
use crate::ffi::{DbError, ReadRequest, ReadValue, WireSyncState};
use crate::test_wait::settled;
use super::bridge_support_tests::*;

/// K02 (B2, old lines ffi/database.rs update, destroy, read_query, read_row): a command or a one-off read that carries the epoch of A is refused after the session ended, also when it waited for the writer while the session ended, and it changes nothing for B.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_and_a_read_of_a_left_account_are_refused_and_change_nothing() {
    let rig = Rig::encrypted().await;
    rig.world.seed_message("B", "b1", "hello", 1);
    rig.login_ios("A").await;
    let old = rig.database.session_epoch();
    bound(rig.database.session_reset()).await.unwrap();
    rig.login_ios("B").await;
    let current = rig.database.session_epoch();
    assert_ne!(old, current);
    let users = r#"{"model":"User","relation":"all","params":{}}"#;
    let refused = |result: Result<(), DbError>| matches!(result, Err(DbError::Interrupted { .. } | DbError::NoSession { .. }));
    assert!(refused(bound(rig.database.read_query(old, crate::ffi::QuerySpec::json(users))).await.map(|_| ())), "a read of A returned rows in the epoch of B");
    assert!(refused(bound(rig.database.read_row(old, "User".into(), "user".into())).await.map(|_| ())));
    assert!(refused(bound(rig.database.update(old, "User".into(), "user".into(), json!({"name":"hijacked"}).to_string(), "{}".into())).await.map(|_| ())));
    assert!(refused(bound(rig.database.destroy(old, "User".into(), "user".into())).await.map(|_| ())));
    assert!(refused(bound(rig.database.set_local(old, "User".into(), "user".into(), "name".into(), "\"x\"".into())).await));
    assert!(refused(bound(rig.database.upload(old, "User".into(), "user".into(), "n".into(), crate::ffi::upload_wire::WireUploadRequest { source: crate::ffi::upload_wire::WireSource::File { path: "/nowhere".into(), name: None, mime: None, prepare: None, max_bytes: None }, variables_json: "{}".into() })).await.map(|_| ())));
    let seen = bound(rig.database.read_row(current, "User".into(), "user".into())).await.unwrap().expect("the row of B");
    assert!(named(&seen, "B"), "the row of B changed");

    rig.database.close_now();
}

/// K03 a send needs a session, and a plain action written while the network is away is queued with its optimistic row and goes out once when the network returns.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_needs_a_session_and_a_plain_action_waits_for_the_network() {
    let rig = Rig::encrypted().await;
    let epoch = rig.database.session_epoch();
    let sent = bound(rig.database.send(message(epoch, "anonymous", 1))).await;
    assert!(matches!(sent, Err(DbError::NoSession { .. })), "a send without a session was accepted: {sent:?}");
    assert!(crate::ffi::tests::queue_view_tests::queued(&rig.database).is_empty(), "a send without a session left an operation");
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let (values, args) = group("g");
    rig.database.set_online(false).await.unwrap();
    settle(&rig).await;
    let plain = bound(rig.database.create(epoch, "Group".into(), values, args)).await.unwrap();
    assert_eq!(plain.optimistic_value.as_ref().unwrap().sync.state, WireSyncState::Pending);
    settle(&rig).await;
    assert_eq!(crate::ffi::tests::queue_view_tests::queued(&rig.database).len(), 1, "a plain action was not queued while the network was away");
    assert_eq!(rig.world.count("CreateGroup"), 0, "a plain action went out without the network");
    rig.database.set_online(true).await.unwrap();
    assert!(bound(rig.database.confirmed(plain, false)).await.is_ok());
    assert_eq!(rig.world.count("CreateGroup"), 1, "a plain action went out more or less than once after the network returned");
    let receipt = bound(rig.database.send(message(epoch, "offline", 2))).await.unwrap();
    assert_eq!(receipt.optimistic_value.as_ref().unwrap().sync.state, WireSyncState::Pending);
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn server_calls_without_a_transport_report_no_session() {
    let rig = Rig::encrypted().await;
    bound(rig.database.close_database()).await.unwrap();
    let database = rig.open_again(None).await.unwrap();
    let epoch = database.session_epoch();
    let (values, args) = group("friends");
    let create = bound(database.create(epoch, "Group".into(), values, args)).await;
    let load = bound(database.load(epoch, "User".into(), "profile".into(), "{}".into())).await;
    let send = bound(database.send(message(epoch, "hello", 1))).await;
    assert!(matches!(create, Err(DbError::NoSession { .. })), "create: {create:?}");
    assert!(matches!(load, Err(DbError::NoSession { .. })), "load: {load:?}");
    let act = bound(database.act(epoch, "Group".into(), "g1".into(), "add_member".into(), "{}".into(), json!({"userIds":["u9"]}).to_string())).await;
    assert!(matches!(send, Err(DbError::NoSession { .. })), "send: {send:?}");
    assert!(matches!(act, Err(DbError::NoSession { .. })), "act: {act:?}");
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn reset_clears_ephemeral_values_before_the_next_account_reads_the_same_id() {
    let rig = Rig::encrypted_edited(false, false, false, |_| {}).await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    bound(rig.database.set_ephemeral(epoch, "User".into(), "user".into(), r#"{"typing":true}"#.into())).await.unwrap();
    let old = bound(rig.database.read_row(epoch, "User".into(), "user".into())).await.unwrap().unwrap();
    assert!(matches!(old.cells.last(), Some(crate::ffi::Cell::Bool { value: true })));

    bound(rig.database.session_reset()).await.unwrap();
    rig.world.set_account("B");
    rig.login_ios("B").await;
    let current = bound(rig.database.read_row(rig.database.session_epoch(), "User".into(), "user".into())).await.unwrap().unwrap();

    assert!(named(&current, "B"));
    assert!(matches!(current.cells.last(), Some(crate::ffi::Cell::Bool { value: false })));
    rig.database.close_now();
}

/// K04 (B4, old line ffi/database.rs create): a create the server answers goes through `create` with the epoch of the caller and returns the row the server confirmed.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_create_returns_the_confirmed_row() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let (values, args) = group("friends");
    let row = confirmed_group(&rig, epoch, values.clone(), args.clone()).await;
    assert!(!row.id.starts_with("tmp") && !row.id.contains("temp"), "the created row still has a temporary id: {}", row.id);
    assert!(named(&row, "friends"));
    assert_eq!(rig.world.count("CreateGroup"), 1);
    rig.database.close_now();
}

/// D-466: a receipt confirmed after its operation landed and left the owner is answered from the record: the row read from the Store, each time.
#[tokio::test(flavor = "multi_thread")]
async fn a_receipt_of_a_landed_create_is_answered_from_the_record_after_the_owner_forgot_it() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let mut receipts = Vec::new();
    for name in ["first", "second", "third"] {
        let (values, args) = group(name);
        receipts.push((name, bound(rig.database.create(epoch, "Group".into(), values, args)).await.unwrap()));
    }
    settle(&rig).await;
    for (_, receipt) in receipts.into_iter().rev() {
        let row = bound(rig.database.confirmed(receipt.clone(), false)).await.unwrap().value.expect("the confirmed row");
        let again = bound(rig.database.confirmed(receipt, false)).await.unwrap().value.expect("the same receipt answers again");
        assert_eq!(again.id, row.id);
    }
    rig.database.close_now();
}

/// A reader whose last reference decides where the platform object dies.
struct DropProbe { held: Arc<Mutex<Vec<String>>>, dropped: Arc<std::sync::atomic::AtomicUsize> }

impl crate::ffi::tape::Reader for DropProbe {
    fn delivered(&self, _: StreamDelivery) {}
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.held.lock().unwrap().extend(crate::lock::held_classes().into_iter().map(str::to_string));
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

/// K05 (B5, old line stream/owner.rs cancelled): the reader object is released after every library lock, also when the cancel drops the last reference.
#[tokio::test(flavor = "multi_thread")]
async fn the_cancel_of_a_reader_releases_its_object_outside_every_library_lock() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let held = Arc::new(Mutex::new(Vec::new()));
    let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stream = rig.database.subscribe_reading(epoch, users(), Arc::new(DropProbe { held: held.clone(), dropped: dropped.clone() }));
    bound(rig.database.loaded(stream)).await.unwrap();
    rig.database.cancel_stream(stream);
    settled(&rig, "the stream left the census", || rig.database.stream_census().open == 0).await;
    settled(&rig, "the reader object was released", || dropped.load(Ordering::SeqCst) == 1).await;
    assert_eq!(dropped.load(Ordering::SeqCst), 1, "the reader object was released more than once");
    assert!(held.lock().unwrap().is_empty(), "the reader object was released under {:?}", held.lock().unwrap());
    rig.database.close_now();
}

/// K06 (B6): the row of a command shows in the stream of its reader as pending before the server answers, and the server has not been asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_queued_message_shows_as_pending_in_the_thread_before_the_server_answers() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let reader = Reader::open();
    let stream = rig.database.subscribe_reading(epoch, thread(), reader.clone());
    bound(rig.database.loaded(stream)).await.unwrap();
    rig.database.set_online(false).await.unwrap();
    bound(rig.database.send(message(epoch, "queued", 2))).await.unwrap();
    settled(&rig, "the thread shows the queued message", || reader.rows().iter().any(|row| row.sync.state == WireSyncState::Pending)).await;
    assert_eq!(rig.world.count("SendMessage"), 0, "the message was shown only after the server answered");
    assert_eq!(reader.texts().len(), 1);
    rig.database.close_now();
}

/// K07 a stream that ended leaves no observer and no work behind: a write after it reads nothing and no retained observer is counted.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_list_stream_leaves_no_observer_and_a_later_write_does_no_reading() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let reader = Reader::open();
    let stream = rig.database.subscribe_reading(epoch, thread(), reader.clone());
    bound(rig.database.loaded(stream)).await.unwrap();
    rig.database.cancel_stream(stream);
    rig.database.release_stream(stream);
    crate::test_wait::Quiet::quiet(&rig).await;
    let census = rig.database.subscription_census().await.unwrap();
    assert_eq!((census.subscriptions, census.observed_queries, census.retained_observers), (0, 0, 0), "a left list stream kept an observer");
    let reads = rig.database.db.counters().observation_reads;
    rig.database.set_online(false).await.unwrap();
    bound(rig.database.send(message(epoch, "after", 3))).await.unwrap();
    settle(&rig).await;
    assert_eq!(rig.database.db.counters().observation_reads, reads, "a write after the last reader left woke an observer");
    rig.database.close_now();
}

/// K11 (offline finding B): a call that always goes to the server fails at once with `Network` while the network is away, sends nothing, and the entity stream shows the error in its state.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_and_a_load_more_fail_at_once_offline_and_the_entity_stream_shows_the_error() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let entity = Reader::open();
    let stream = rig.database.subscribe_reading(epoch, ReadRequest::Entity { model: "User".into(), id: "user".into(), fetch: crate::ffi::ReadFetch::Force }, entity.clone());
    bound(rig.database.loaded(stream)).await.unwrap();
    let hits = rig.world.log().len();
    rig.clock.advance(1_000);
    rig.database.set_online(false).await.unwrap();
    let refreshed = bound(rig.database.refresh_stream(stream)).await;
    assert!(matches!(refreshed, Err(DbError::Offline { .. })), "refresh of a stream offline: {refreshed:?}");
    let refreshed = bound(rig.database.refresh(rig.database.session_epoch(), "User".into(), Some("all".into()), "{}".into())).await;
    assert!(matches!(refreshed, Err(DbError::Offline { .. })), "refresh offline: {refreshed:?}");
    let more = bound(rig.database.load_more(rig.database.session_epoch(), "User".into(), Some("all".into()), "{}".into())).await;
    assert!(matches!(more, Err(DbError::Offline { .. })), "load more offline: {more:?}");
    settled(&rig, "the entity stream shows the error", || entity.deliveries().iter().any(|delivery| match &delivery.value {
        ReadValue::State { state, .. } | ReadValue::Snapshot { state, .. } => state.error.is_some(),
        _ => false,
    })).await;
    assert_eq!(rig.world.log().len(), hits, "a call offline reached the server");
    rig.database.close_now();
}

/// D-101: after `open` the transport makes no attempt and waits for no network: a `run` offline fails at once with `Network` and the server sees nothing, and the first `run` online goes out once.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_offline_after_open_fails_at_once_and_the_transport_makes_no_attempt() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let hits = rig.world.log().len();
    rig.database.set_online(false).await.unwrap();
    let run = bound(rig.database.run(epoch, "SessionProfile".into(), "{}".into())).await;
    assert!(matches!(run, Err(DbError::Offline { .. })), "run offline: {run:?}");
    assert_eq!(rig.world.log().len(), hits, "a run offline reached the server");
    rig.database.set_online(true).await.unwrap();
    bound(rig.database.run(epoch, "SessionProfile".into(), "{}".into())).await.unwrap();
    assert_eq!(rig.world.log().len(), hits + 1, "the run online made another number of attempts than 1");
    rig.database.close_now();
}

/// K12 (consumer finding forward; old line ffi/database.rs act returned the receiver row): a forward into the same chat and into another chat leaves the source row unchanged, upserts the answer row with its own id in the target chat, and the call returns the answer row. The answer has the shape of the mutation of the app: `messageForward.message` with the id `forwarded-1`.
#[tokio::test(flavor = "multi_thread")]
async fn a_forward_leaves_the_source_unchanged_upserts_the_answer_row_and_returns_it() {
    for (case, target) in [("same chat", "c1"), ("other chat", "c2")] {
        let rig = Rig::encrypted().await;
        rig.world.seed_message("A", "m1", "hello", 1);
        rig.login_ios("A").await;
        let epoch = rig.database.session_epoch();
        let reader = Reader::open();
        let stream = rig.database.subscribe_reading(epoch, thread(), reader.clone());
        bound(rig.database.loaded(stream)).await.unwrap();
        settled(&rig, "the thread shows the source", || reader.texts().iter().any(|text| text.contains("hello"))).await;
        let before = bound(rig.database.read_row(epoch, "Message".into(), "m1".into())).await.unwrap().expect("the source row");
        let acted = bound(rig.database.act(epoch, "Message".into(), "m1".into(), "forward".into(), "{}".into(), json!({"targetChatId": target}).to_string())).await.unwrap();
        let outcome = bound(rig.database.confirmed(acted, false)).await.unwrap();
        assert!(matches!(outcome.value, Some(row) if row.id == "forwarded-1"), "{case}: the confirmed row differs");
        let after = bound(rig.database.read_row(epoch, "Message".into(), "m1".into())).await.unwrap().expect("the source row");
        assert_eq!(after.cells, before.cells, "{case}: the answer was written onto the source row");
        let forwarded = bound(rig.database.read_row(epoch, "Message".into(), "forwarded-1".into())).await.unwrap().expect("the answer row");
        assert!(forwarded.cells.contains(&crate::ffi::Cell::Text { value: target.into() }), "{case}: the answer row is not in the target chat");
        if target == "c1" {
            settled(&rig, "the thread shows the source and the answer", || reader.rows().len() == 2).await;
        }
        rig.database.close_now();
    }
}

struct EntityScreen;
impl crate::ffi::EntityMirror for EntityScreen {}

#[tokio::test(flavor = "multi_thread")]
async fn projected_entity_readers_share_one_source_until_the_last_release() {
    use crate::ffi::{ReadClaim, ReadFetch};
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let db = &rig.database;
    let epoch = db.session_epoch();
    let acquire = |id: &str, fetch| db.projected_entity(epoch, "User".into(), id.into(), fetch, "User".into(), Arc::new(EntityScreen));
    let baseline = bound(db.subscription_census()).await.unwrap().observed_queries;
    let mut opens = Vec::new();
    for _ in 0..3 {
        let database = db.clone();
        opens.push(tokio::spawn(async move {
            database.projected_entity(epoch, "User".into(), "user".into(), ReadFetch::Force, "User".into(), Arc::new(EntityScreen))
        }));
    }
    let mut readers = Vec::new();
    for open in opens { readers.push(bound(open).await.unwrap()); }
    assert_eq!(readers.iter().filter(|r| r.source.is_some()).count(), 1);
    let first = readers.swap_remove(readers.iter().position(|r| r.source.is_some()).unwrap());
    assert!(readers.iter().all(|r| Arc::ptr_eq(&r.mirror, &first.mirror)));
    let source = first.source.unwrap();
    first.lease.release();
    first.lease.release();
    let ReadClaim::Claimed { reader } = bound(source.claim_reader()).await else { panic!("the surviving readers lost their source") };
    assert!(matches!(bound(source.pull(reader)).await, Some(ReadValue::Snapshot { .. })));
    assert_eq!(bound(db.subscription_census()).await.unwrap().observed_queries, baseline + 1);
    for other in [acquire("other", ReadFetch::Never), acquire("user", ReadFetch::Never)] {
        assert!(other.source.is_some() && !Arc::ptr_eq(&other.mirror, &first.mirror));
    }
    let peek = || db.peek_projected_entities(epoch, "User".into(), vec!["user".into()], ReadFetch::Force, "User".into());
    let observed = peek();
    assert_eq!(observed.len(), 1);
    drop(readers);
    assert!(peek().is_empty());
    assert!(Arc::ptr_eq(&observed[0], &first.mirror));
    settle(&rig).await;
    assert_eq!(bound(db.subscription_census()).await.unwrap().observed_queries, baseline);
    let fresh = acquire("user", ReadFetch::Force);
    assert!(fresh.source.is_some() && !Arc::ptr_eq(&fresh.mirror, &first.mirror));
    drop(source);
    first.lease.release();
    assert!(acquire("user", ReadFetch::Force).source.is_none());
    bound(db.session_reset()).await.unwrap();
    rig.login_ios("B").await;
    let next = db.projected_entity(db.session_epoch(), "User".into(), "user".into(), ReadFetch::Force, "User".into(), Arc::new(EntityScreen));
    assert!(next.source.is_some() && !Arc::ptr_eq(&fresh.mirror, &next.mirror));
    let stale = acquire("user", ReadFetch::Force);
    assert!(!Arc::ptr_eq(&stale.mirror, &fresh.mirror) && !Arc::ptr_eq(&stale.mirror, &next.mirror));
    let refused = stale.source.unwrap();
    assert!(matches!(bound(refused.pull_next()).await, Some(ReadValue::Ended { cause: crate::ffi::EndCause::SessionEnded })));
    db.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn projected_entity_shares_a_pending_node_load_after_the_first_reader_leaves() {
    use crate::ffi::ReadFetch;
    for fetch in [ReadFetch::IfMissing, ReadFetch::Stale] {
        let rig = Rig::encrypted().await;
        rig.login_ios("A").await;
        let db = &rig.database;
        let epoch = db.session_epoch();
        let open = || db.projected_entity(epoch, "User".into(), "other".into(), fetch, "User".into(), Arc::new(EntityScreen));
        rig.world.answer_with("UserNode", json!({"data":{"node":{"__typename":"User","id":"other","name":"shared"}}}));
        let before = rig.world.count("UserNode");
        let gate = rig.world.hold_next("UserNode");
        let first = open();
        let source = first.source.unwrap();
        gate.entered().await;
        let second = open();
        assert!(second.source.is_none() && Arc::ptr_eq(&first.mirror, &second.mirror));
        first.lease.release();
        gate.release();
        settle(&rig).await;
        let value = bound(db.read_row(epoch, "User".into(), "other".into())).await.unwrap().unwrap();
        assert!(named(&value, "shared"));
        assert!(matches!(bound(source.pull_next()).await, Some(ReadValue::Snapshot { .. })));
        assert_eq!(rig.world.count("UserNode") - before, 1, "{fetch:?}");
        second.lease.release();
        db.close_now();
    }
}

pub(super) struct ReceiptHttp {
    pub(super) world: Arc<super::rig_tests::World>,
    creates: Mutex<Vec<serde_json::Value>>,
    pub(super) announced: Mutex<Vec<serde_json::Value>>,
    done_conflict: Option<&'static [&'static str]>,
    done_gate: Option<Arc<super::rig_tests::Gate>>,
    /// Holds the answer of the next announce request only.
    pub(super) announce_gate: Mutex<Option<Arc<super::rig_tests::Gate>>>,
}

#[async_trait::async_trait]
impl crate::ffi::EncryptedHttp for ReceiptHttp {
    fn app_headers(&self) -> std::collections::HashMap<String, String> { Default::default() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: crate::transport::HttpRequest) -> crate::transport::RawOutcome {
        let envelope = crate::transport::encrypted::tests::fake_server_tests::decrypt_request(&request.body).unwrap();
        if request.author == crate::transport::Author::Bootstrap {
            let answer = crate::transport::encrypted::tests::bootstrap_tests::reply_with(&envelope, |response| {
                response["body"]["writeReceipts"] = json!(1);
                response["body"]["epoch"] = json!("server-a");
            });
            return crate::transport::RawOutcome::response(answer.status, answer.body);
        }
        if envelope["body"]["operationName"] == "CreateGroup" {
            self.creates.lock().unwrap().push(envelope["body"].clone());
            if let Some(ids) = self.done_conflict {
                let sequence = envelope["sequence"].as_i64().unwrap();
                let body = json!({"error": "SEQUENCE_CONFLICT", "serverSequence": sequence + 2, "receipt": "done", "receiptIds": ids});
                let answer = crate::transport::encrypted::tests::fake_server_tests::seal_response(&envelope, None, body);
                if let Some(gate) = &self.done_gate { gate.pass().await; }
                return crate::transport::RawOutcome::response(200, answer);
            }
        }
        if envelope["body"]["operationName"].as_str().is_some_and(|name| name.starts_with("AnnounceGroup")) {
            self.announced.lock().unwrap().push(envelope["body"]["variables"].clone());
            let sequence = envelope["sequence"].as_i64().unwrap();
            let body = json!({"error": "SEQUENCE_CONFLICT", "serverSequence": sequence + 2, "receipt": "unknown"});
            let answer = crate::transport::encrypted::tests::fake_server_tests::seal_response(&envelope, None, body);
            let gate = self.announce_gate.lock().unwrap().take();
            if let Some(gate) = gate { gate.pass().await; }
            return crate::transport::RawOutcome::response(200, answer);
        }
        crate::ffi::EncryptedHttp::send(self.world.as_ref(), request).await
    }
}

/// Declares queued actions without an optimistic value, each with an optional parameter. `announce` sends its parameters by name, `announce_to` renames them inside a wrapper and takes an id.
fn with_group_announce(models: &mut serde_json::Value) {
    let mut announce = crate::schema::ActionDeclaration::new("announce", crate::schema::RootShape::Upsert);
    announce.mutation = Some("AnnounceGroup".into());
    announce.args.insert("note".into(), "string".into());
    announce.args.insert("tone".into(), "string?".into());
    announce.variables.insert("groupId".into(), "id".into());
    announce.variables.insert("note".into(), "note".into());
    announce.variables.insert("tone".into(), "tone".into());
    announce.ignore_response = true;
    let mut announce_to = crate::schema::ActionDeclaration::new("announce_to", crate::schema::RootShape::Upsert);
    announce_to.mutation = Some("AnnounceGroupTo".into());
    announce_to.args.insert("targetId".into(), "id".into());
    announce_to.args.insert("note".into(), "string".into());
    announce_to.args.insert("tone".into(), "string?".into());
    announce_to.variables.insert("groupId".into(), "id".into());
    announce_to.variables.insert("recipient".into(), "targetId".into());
    announce_to.variables.insert("text".into(), "note".into());
    announce_to.variables.insert("mood".into(), "tone".into());
    announce_to.wrap = Some("input".into());
    announce_to.ignore_response = true;
    let group = models.as_array_mut().unwrap().iter_mut().find(|model| model["key"] == "Group").unwrap();
    for action in [announce, announce_to] {
        group["actions"].as_array_mut().unwrap().push(serde_json::to_value(action).unwrap());
    }
}

fn with_announce_operation(operations: String) -> String {
    let mut operations: Vec<serde_json::Value> = serde_json::from_str(&operations).unwrap();
    operations.push(json!({"name": "AnnounceGroup", "document": "mutation AnnounceGroup($groupId: ID!, $note: String!, $tone: String) { announceGroup(groupId: $groupId, note: $note, tone: $tone) { id name } }"}));
    operations.push(json!({"name": "AnnounceGroupTo", "document": "mutation AnnounceGroupTo($input: AnnounceGroupToInput!) { announceGroupTo(input: $input) { id name } }"}));
    serde_json::to_string(&operations).unwrap()
}

/// What one installation keeps between launches: the file, the credential store, the models and the declared operations.
pub(super) struct Launch {
    path: String,
    models: String,
    operations: String,
    config: crate::ffi::EncryptedConfig,
    credentials: Arc<crate::ffi::tests::session_guards_tests::WatchedHeld>,
    http: Arc<ReceiptHttp>,
    pub(super) clock: Arc<crate::ffi::TestClock>,
}

impl Launch {
    pub(super) async fn open(&self) -> Arc<crate::ffi::Database> {
        use crate::ffi::{Config, OpenDatabase, OpenOptions, OpenPorts};
        let transport = super::rig_tests::Switchable::new(Some(self.http.world.clone()), false);
        let ports = OpenPorts { partial_operations: true, transport: Some(transport), encrypted: Some(self.config.clone()), credentials: Some(self.credentials.clone()), http: Some(self.http.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
        let database = bound(OpenDatabase::new().open_with_clock(Config { path: Some(self.path.clone()) }, crate::ffi::specs(self.models.clone()), ports, self.clock.clone(), OpenOptions::default(), None)).await.unwrap();
        bound(database.register_operations(self.operations.clone())).await.unwrap();
        bound(database.set_online(true)).await.unwrap();
        database
    }
}

pub(super) struct AnnouncedCreate {
    pub(super) launch: Launch,
    pub(super) _directory: tempfile::TempDir,
    pub(super) database: Arc<crate::ffi::Database>,
    pub(super) http: Arc<ReceiptHttp>,
    pub(super) accepted: crate::ffi::WireOperationReceipt,
    id: String,
    key: String,
    clock: Arc<crate::ffi::TestClock>,
    node: Option<(Arc<crate::ffi::tape::Rows>, Arc<crate::ffi::tape::Watched>)>,
}

/// Queues `Group.create` offline, then announces write receipts and returns online.
/// With `node`, the `node` read of that model and server id is open and loaded before the network goes, and the `done` answer waits at its gate.
async fn announced_offline_create(done_conflict: Option<&'static [&'static str]>, node: Option<(&'static str, &'static str)>) -> AnnouncedCreate {
    announced_offline_create_declared(done_conflict, node, |_, _| {}).await
}

/// The same stand with `declare` applied to the models and the registered operations before the first open.
pub(super) async fn announced_offline_create_declared(done_conflict: Option<&'static [&'static str]>, node: Option<(&'static str, &'static str)>, declare: impl FnOnce(&mut serde_json::Value, &mut Vec<serde_json::Value>)) -> AnnouncedCreate {
    use super::rig_models::{plain_models, plain_operations};
    use super::rig_tests::World;
    use crate::ffi::{EncryptedSessionOperation, FetchPorts, OnlineSink, PlatformObserver, TestClock};
    struct Online;
    impl PlatformObserver for Online {
        fn start(&self, sink: Arc<OnlineSink>) { sink.set_online(true); }
        fn stop(&self) {}
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("receipts.sqlite").to_string_lossy().into_owned();
    let world = World::new("server", "A", true);
    let done_gate = node.map(|_| super::rig_tests::Gate::new());
    let http = Arc::new(ReceiptHttp { world: world.clone(), creates: Default::default(), announced: Default::default(), done_conflict, done_gate, announce_gate: Default::default() });
    let mut models: serde_json::Value = serde_json::from_str(&plain_models()).unwrap();
    if node.is_some() { super::standalone_refetch_tests::with_group_node(&mut models); }
    with_group_announce(&mut models);
    if let Some((landed, _)) = node.filter(|(model, _)| *model != "Group") {
        let group_model = models.as_array_mut().unwrap().iter_mut().find(|model| model["key"] == "Group").unwrap();
        let create = group_model["actions"].as_array_mut().unwrap().iter_mut().find(|action| action["name"] == "create").unwrap();
        create["lands"] = json!([{"model": landed, "root": "createGroup.owner"}]);
    }
    let mut config = crate::transport::encrypted::tests::protocol_tests::config();
    config.endpoints.session_operations.insert("login_link".into(), EncryptedSessionOperation { path: "/api/auth/login_link".into(), class: crate::transport::EncryptedOperationClass::Authenticated });
    let clock = TestClock::new(1_000_000);
    let operations = if node.is_some() { super::standalone_refetch_tests::group_node_operations() } else { plain_operations() };
    let mut registered: Vec<serde_json::Value> = serde_json::from_str(&with_announce_operation(operations)).unwrap();
    declare(&mut models, &mut registered);
    let launch = Launch { path, models: models.to_string(), operations: serde_json::to_string(&registered).unwrap(), config: config.clone(), credentials: Default::default(), http: http.clone(), clock: clock.clone() };
    let database = launch.open().await;
    bound(database.session_call("login_link".into(), json!({"account": "A"}).to_string())).await.unwrap();
    let node = match node {
        Some((model, id)) => {
            world.answer_with(&format!("{model}Node"), json!({"data": {"node": {"__typename": model, "id": id, "name": "friends"}}}));
            let rows = Arc::new(crate::ffi::tape::Rows::default());
            let watch = database.watch_query(&json!({"model": model, "relation": "node", "params": {crate::schema::NODE_PARAM: id}}).to_string(), rows.clone());
            settled(&database, "the node is read", || rows.len() == 1).await;
            clock.advance(1_000);
            Some((rows, watch))
        }
        None => None,
    };
    bound(database.set_online(false)).await.unwrap();
    bound(crate::ffi::settled(&database)).await.unwrap();

    let (values, args) = group("g");
    let accepted = bound(database.create(database.session_epoch(), "Group".into(), values, args)).await.unwrap();
    bound(crate::ffi::settled(&database)).await.unwrap();
    let queued = crate::ffi::tests::queue_view_tests::queued(&database);
    let operation = queued.iter().find(|held| Some(held.id.0) == accepted.operation).expect("the accepted create is in the queue");
    let id = operation.client_mutation_id.clone();
    assert!(!id.is_empty());
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
    let items = match bound(stream.pull_next()).await {
        Some(ReadValue::Operations { items, .. }) => items,
        other => panic!("the operation queue ended: {other:?}"),
    };
    bound(stream.cancel()).await;
    let shown = items.iter().find(|item| Some(item.seq) == accepted.operation).expect("the accepted create is in the public queue");
    let key = shown.key.clone();
    assert_eq!(key, id, "the public queue shows another key than the stored one");
    assert!(http.creates.lock().unwrap().is_empty(), "the create went out without the network");

    let fetch = crate::ffi::fetch_server_config_with_clock(config, crate::transport::AppPlatform::Ios, "3.8.0".into(), None, FetchPorts { http: http.clone(), retries: None, observers: Some(Arc::new(Online)) }, clock.clone());
    bound(fetch).await.unwrap();
    bound(database.set_online(true)).await.unwrap();
    AnnouncedCreate { launch, _directory: directory, database, http, accepted, id, key, clock, node }
}

/// A create queued before the server announced write receipts carries the receipt of the announcement when it is first sent.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_for_offline_outbox_create_follows_the_config_announced_before_the_send() {
    let AnnouncedCreate { _directory, database, http, accepted, id, key, .. } = announced_offline_create(None, None).await;
    bound(database.confirmed(accepted, false)).await.expect("the queued create succeeds");

    let sent = http.creates.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].get("receipt"), Some(&json!({"id": id, "epoch": "server-a", "repeat": false})), "the queued create was sent without its receipt");
    assert_eq!(sent[0]["receipt"]["id"], json!(key), "the receipt carries another key than the public queue showed");
    bound(database.close_database()).await.unwrap();
}

/// A queued create answered with a `done` receipt on a conflict completed without data: it is neither rejected nor kept.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_done_queued_create_is_not_rejected() {
    let AnnouncedCreate { _directory, database, http, accepted, .. } = announced_offline_create(Some(&[]), None).await;
    let outcome = bound(database.confirmed(accepted, true)).await;
    assert!(matches!(&outcome, Err(DbError::CompletedWithoutData { receipt_ids }) if receipt_ids.is_empty()), "{outcome:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();

    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
    let items = match bound(stream.pull_next()).await {
        Some(ReadValue::Operations { items, .. }) => items,
        other => panic!("the operation queue ended: {other:?}"),
    };
    bound(stream.cancel()).await;
    assert!(items.is_empty(), "the completed create kept an intent: {items:?}");
    assert_eq!(http.creates.lock().unwrap().len(), 1, "the completed create was sent again");
    bound(database.close_database()).await.unwrap();
}

/// The one entry of the queue.
async fn only_queued(database: &crate::ffi::Database) -> crate::ffi::OperationInfo {
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
    let mut items = match bound(stream.pull_next()).await {
        Some(ReadValue::Operations { items, .. }) => items,
        other => panic!("the operation queue ended: {other:?}"),
    };
    bound(stream.cancel()).await;
    assert_eq!(items.len(), 1, "{items:?}");
    items.remove(0)
}

/// A queued action without a new row shows its declared parameters only once its result is unknown: the present ones by name, never the receiver id or a row value. The entry stays the same over a restart, also when the caller asked to discard a failure.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_queue_arguments_of_an_unconfirmed_action_without_a_new_row() {
    let text = |key: &str, value: &str| crate::ffi::CellEntry { key: key.into(), value: crate::ffi::Cell::Text { value: value.into() } };
    let cases = [
        ("announce", json!({"note": "hello"}), ("/note", json!("hello")), vec![text("note", "hello")]),
        ("announce_to", json!({"targetId": "42", "note": "hello"}), ("/input/recipient", json!(42)), vec![text("note", "hello"), text("targetId", "42")]),
    ];
    for ((action, args, (sent_at, sent), expected), discard_on_failure) in cases.iter().flat_map(|case| [(case.clone(), false), (case.clone(), true)]) {
        let AnnouncedCreate { launch, _directory, database, http, accepted, .. } = announced_offline_create(None, None).await;
        let receiver = bound(database.confirmed(accepted, false)).await.unwrap().value.expect("the stored receiver").id;
        bound(database.set_online(false)).await.unwrap();
        bound(crate::ffi::settled(&database)).await.unwrap();
        let acted = bound(database.act(database.session_epoch(), "Group".into(), receiver.clone(), action.into(), "{}".into(), args.to_string())).await.unwrap();
        bound(crate::ffi::settled(&database)).await.unwrap();
        let waiting = only_queued(&database).await;
        assert_eq!((waiting.action.as_str(), waiting.row_id.as_str(), waiting.status), (action, receiver.as_str(), crate::ffi::OperationQueueStatus::Pending));
        assert_eq!(waiting.arguments, Vec::<crate::ffi::CellEntry>::new(), "{action}: a waiting entry carries parameters");
        assert_eq!(waiting.repeat_row_ids, Vec::<String>::new(), "{action}: a waiting entry names rows to repeat");

        bound(database.set_online(true)).await.unwrap();
        let outcome = bound(database.confirmed(acted, discard_on_failure)).await;
        assert!(matches!(outcome, Err(DbError::Unconfirmed)), "{action} {discard_on_failure}: {outcome:?}");
        bound(crate::ffi::settled(&database)).await.unwrap();
        assert_eq!(http.announced.lock().unwrap()[0].pointer(sent_at), Some(&sent), "{action}: the sent variable");
        let unknown = only_queued(&database).await;
        assert_eq!((unknown.action.as_str(), unknown.row_id.as_str(), unknown.status), (action, receiver.as_str(), crate::ffi::OperationQueueStatus::Unconfirmed));
        assert_eq!(unknown.arguments, expected, "{action}");
        assert_eq!(unknown.repeat_row_ids, std::slice::from_ref(&receiver), "{action} {discard_on_failure}");
        bound(database.close_database()).await.unwrap();

        let reopened = launch.open().await;
        bound(crate::ffi::settled(&reopened)).await.unwrap();
        let restored = only_queued(&reopened).await;
        assert_eq!((&restored.key, &restored.row_id, restored.status, &restored.arguments), (&unknown.key, &unknown.row_id, unknown.status, &expected), "{action} {discard_on_failure}: after a restart");
        assert_eq!(restored.repeat_row_ids, std::slice::from_ref(&receiver), "{action} {discard_on_failure}: after a restart");
        assert_eq!(http.announced.lock().unwrap().len(), 1, "{action} {discard_on_failure}: the write was sent again");
        bound(reopened.close_database()).await.unwrap();
    }
}

/// The ids of a `done` receipt reach every read of the ticket in the server order, the saved outcome included.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_done_visible_queued_ids() {
    let AnnouncedCreate { _directory, database, http, accepted, .. } = announced_offline_create(Some(&["row-2", "row-1"]), None).await;
    for discard_on_failure in [false, true] {
        let outcome = bound(database.confirmed(accepted.clone(), discard_on_failure)).await;
        assert!(matches!(&outcome, Err(DbError::CompletedWithoutData { receipt_ids }) if receipt_ids == &["row-2", "row-1"]), "discard {discard_on_failure}: {outcome:?}");
        bound(crate::ffi::settled(&database)).await.unwrap();
    }
    assert_eq!(http.creates.lock().unwrap().len(), 1, "the completed create was sent again");
    bound(database.close_database()).await.unwrap();
}

/// The visible id of a `done` receipt makes the open node read of that row ask the server once more.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_done_reloads_visible_node() {
    done_reloads("Group", &["g-visible"]).await;
}

/// The visible id can name a row that a landing of the action writes, not a row of the model of the action.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_done_reloads_secondary_landing_node() {
    done_reloads("User", &["u-visible"]).await;
}

/// A `done` receipt with the one id of `ids`, a stored row of `model` under an open node read: that read alone asks again.
async fn done_reloads(model: &'static str, ids: &'static [&'static str]) {
    let visible = ids[0];
    let AnnouncedCreate { _directory, database, http, accepted, clock, node, .. } = announced_offline_create(Some(ids), Some((model, visible))).await;
    let (rows, _watch) = node.expect("the node reader");
    let gate = http.done_gate.clone().expect("the done gate");
    let operation = format!("{model}Node");
    let read = |name: &str| (http.world.count(&operation), rows.0.lock().unwrap().iter().any(|row| named(row, name)));
    gate.entered().await;
    settled(&database, "the create waits for its done answer", || true).await;
    assert_eq!(read("friends"), (1, true), "before done: node reads and the old name");

    http.world.answer_with(&operation, json!({"data": {"node": {"__typename": model, "id": visible, "name": "renamed"}}}));
    gate.release();
    let outcome = bound(database.confirmed(accepted, false)).await;
    assert!(matches!(&outcome, Err(DbError::CompletedWithoutData { receipt_ids }) if receipt_ids == ids), "{outcome:?}");
    clock.advance(1_000);
    bound(crate::ffi::settled(&database)).await.unwrap();

    assert_eq!(read("renamed"), (2, true), "after done: node reads and the new name");
    assert_eq!(http.world.count("GroupNode"), if model == "Group" { 2 } else { 0 }, "a node read of the action model asked for the id");
    assert_eq!(http.creates.lock().unwrap().len(), 1, "the completed create was sent again");
    bound(database.close_database()).await.unwrap();
}
