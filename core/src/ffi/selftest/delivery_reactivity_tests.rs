use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::json;

use super::flow_fixtures::{add_chat, add_moment, add_profile, add_reactor_user, cell, texts};
use super::rig_events::events;
use super::rig_tests::{bound, Fault, Rig, World};
use super::rig_models::add_reactions;
use crate::ffi::{Database, DbError, ReadFetch, ReadRequest, ReadStream, ReadValue};
use crate::ffi::wire::Cell;

pub(super) struct FeedTransport {
    pub(super) cable: crate::transport::encrypted::cable::tests::peer_tests::CablePeer,
    pub(super) token: Arc<Mutex<Option<String>>>,
    pub(super) opened: Arc<tokio::sync::Notify>,
    pub(super) clock: Arc<crate::ffi::TestClock>,
}

impl FeedTransport {
    #[track_caller]
    pub(super) fn subscribed<'a>(&'a self, database: &'a Database) -> impl std::future::Future<Output = ()> + 'a {
        crate::test_wait::settled_showing(database, "the cable subscription is confirmed", || self.cable.counters(), || self.token.lock().unwrap().is_some())
    }
}

#[async_trait::async_trait]
impl crate::ffi::FakeTransport for FeedTransport {
    fn cable(&self) -> Option<&crate::transport::encrypted::cable::tests::peer_tests::CablePeer> { Some(&self.cable) }
    async fn query(&self, _: crate::ffi::TransportRequest) -> Result<String, DbError> { unreachable!() }
    async fn mutate(&self, _: crate::ffi::TransportRequest) -> Result<String, DbError> { unreachable!() }
    async fn put(&self, _: String, _: HashMap<String, String>, _: crate::transport::PutFile, _: crate::transport::TransferIdentity, _: Arc<crate::ffi::ByteProgress>) -> Result<crate::ffi::PutReply, DbError> { unreachable!() }
}

async fn feed_database() -> (Arc<Database>, Arc<FeedTransport>) {
    feed_database_with_listen(None).await
}

async fn feed_database_with_listen(listen: Option<serde_json::Value>) -> (Arc<Database>, Arc<FeedTransport>) {
    feed_database_with_models(listen, false, false).await
}

async fn feed_database_with_models(listen: Option<serde_json::Value>, fanout: bool, memory: bool) -> (Arc<Database>, Arc<FeedTransport>) {
    feed_database_in(World::new("server", "A", true), listen, fanout, memory).await
}

pub(super) async fn feed_database_in(world: Arc<World>, listen: Option<serde_json::Value>, fanout: bool, memory: bool) -> (Arc<Database>, Arc<FeedTransport>) {
    feed_database_changed_by(world, listen, fanout.then_some("chat"), memory, vec![json!({"area":"MESSAGE","relation":"node","payload":"chat","removes_on":["DELETED"]})]).await
}

async fn feed_database_changed_by(world: Arc<World>, listen: Option<serde_json::Value>, fanout: Option<&str>, memory: bool, changes: Vec<serde_json::Value>) -> (Arc<Database>, Arc<FeedTransport>) {
    feed_database_joining(world, listen, fanout, memory, changes, (true, true)).await
}

pub(super) async fn feed_database_joining(world: Arc<World>, listen: Option<serde_json::Value>, fanout: Option<&str>, memory: bool, changes: Vec<serde_json::Value>, joins: (bool, bool)) -> (Arc<Database>, Arc<FeedTransport>) {
    feed_database_at(None, Arc::default(), world, listen, fanout, memory, changes, joins).await
}

/// The database in the file `path` (or in memory) with the credentials `held`: a second call with the same path and credentials is the restart of the app.
#[allow(clippy::too_many_arguments)]
pub(super) async fn feed_database_at(path: Option<String>, held: Arc<crate::ffi::tests::session_guards_tests::WatchedHeld>, world: Arc<World>, listen: Option<serde_json::Value>, fanout: Option<&str>, memory: bool, changes: Vec<serde_json::Value>, joins: (bool, bool)) -> (Arc<Database>, Arc<FeedTransport>) {
    use crate::schema::{Coverage, FieldSpec, Membership, ModelSpec, NodeRead, RelationSpec, RemoteShape, VariableSource, NODE_PARAM};
    use crate::value::ScalarKind;
    let mut revision = FieldSpec::scalar("serverRevision", ScalarKind::Int);
    revision.from = Some("revision".into());
    let mut chat = ModelSpec::new("Chat", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("title", ScalarKind::Str), revision, FieldSpec::list("lists", ScalarKind::Str)]);
    if memory { chat.storage = crate::schema::Storage::Memory; }
    chat.ephemeral.push(crate::schema::EphemeralSpec::new(FieldSpec::scalar("typing", ScalarKind::Bool).with_default(json!(false))));
    chat.server_revision = Some("serverRevision".into());
    let mut node = RelationSpec::new("node", &[]);
    node.text_params = vec![NODE_PARAM.into()];
    node.node = Some(NodeRead::One);
    let mut remote = crate::schema_fixtures::remote("ChatNode", RemoteShape::Single, "5.minutes");
    remote.variables.insert("id".into(), VariableSource::Param { name: NODE_PARAM.into() });
    node.remote = Some(remote);
    let mut list = RelationSpec::new("list", &[]);
    list.text_params.push("list".into());
    list.membership.insert("list".into(), Membership::Contains("lists".into()));
    list.joins_node = joins.0;
    list.joins_events = joins.1;
    let mut remote = crate::schema_fixtures::remote("ChatList", RemoteShape::List { coverage: Coverage::Complete }, "5.minutes");
    remote.variables.insert("list".into(), VariableSource::Param { name: "list".into() });
    list.remote = Some(remote);
    let mut pinned = list.clone();
    pinned.name = "pinned".into();
    pinned.keep_on_gap = true;
    let mut foreground = list.clone();
    foreground.name = "foreground".into();
    foreground.refresh_on_foreground = true;
    chat.relations.extend([node, list, pinned, foreground]);
    chat.changes = changes.into_iter().map(|read| serde_json::from_value(read).unwrap()).collect();
    if let Some(listen) = listen { chat.listens.push(serde_json::from_value(listen).unwrap()); }
    chat.change_feed = Some(crate::schema::ChangeFeed { subscription: "RecordEvents".into(), root: "recordEvents.entries".into(), area: "topic".into(), kind: "action".into(), id: "recordId".into() });
    let models = if let Some(room_payload) = fanout {
        let mut room = chat.clone();
        room.key = crate::identity::ModelKey::new("Room");
        for read in &mut room.changes { read.payload = read.payload.as_ref().map(|_| room_payload.to_string()); }
        if room_payload != "chat" { room.server_revision = None; }
        vec![chat, room]
    } else { vec![chat] };
    feed_database_over(path, held, world, serde_json::to_string(&models).unwrap(), json!([
        {"name":"ChatList","document":"query ChatList($list: String) { chats(list: $list) { id title revision lists } }"},
        {"name":"ChatNode","document":"query ChatNode($id: ID!) { node(id: $id) { ... on Chat { id title revision lists } } }"},
        {"name":"RecordEvents","document":"subscription RecordEvents { recordEvents { entries { topic action recordId chat { id title revision lists } } } }"}
    ])).await
}

/// The database over the models `models` (JSON) and the operations `operations` with the cable of the change feed and the session of account A.
pub(super) async fn feed_database_over(path: Option<String>, held: Arc<crate::ffi::tests::session_guards_tests::WatchedHeld>, world: Arc<World>, models: String, operations: serde_json::Value) -> (Arc<Database>, Arc<FeedTransport>) {
    let mut encrypted = crate::transport::encrypted::tests::protocol_tests::config();
    encrypted.endpoints.session_operations.insert("login_link".into(), crate::ffi::EncryptedSessionOperation { path: "/api/auth/login_link".into(), class: crate::ffi::EncryptedOperationClass::Authenticated });
    let (token, opened) = (Arc::new(Mutex::new(None)), Arc::new(tokio::sync::Notify::new()));
    let observed = (token.clone(), opened.clone());
    let cable = crate::transport::encrypted::cable::tests::peer_tests::CablePeer::observed(encrypted.clone(), move |event| {
        if let crate::transport::encrypted::cable::tests::peer_tests::PeerEvent::Subscribed(subscribed) = event { *observed.0.lock().unwrap() = Some(subscribed); observed.1.notify_one(); }
    }).answering_close();
    let clock = crate::ffi::TestClock::new(1_000_000);
    let transport = Arc::new(FeedTransport { cable, token, opened, clock: clock.clone() });
    let database = bound(Database::open_with_clock(crate::ffi::Config { path }, crate::ffi::specs(models), crate::ffi::OpenPorts { partial_operations: true, transport: Some(transport.clone()), encrypted: Some(encrypted), credentials: Some(held.clone()), http: Some(world), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }, clock)).await.unwrap();
    database.register_operations(operations.to_string()).await.unwrap();
    database.set_online(true).await.unwrap();
    if crate::transport::CredentialSlot::get(&held.inner).unwrap().is_none() { bound(database.session_call("login_link".into(), json!({"account":"A"}).to_string())).await.unwrap(); }
    (database, transport)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_change_rereads_only_the_bound_windows_and_their_saved_orders() {
    use crate::schema::{Coverage, FieldSpec, ModelSpec, RelationSpec, RemoteShape, VariableSource};
    use crate::value::ScalarKind;
    let mut model = ModelSpec::new("Record", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    let mut members = RelationSpec::global("members");
    members.text_params = vec!["groupId".into(), "order".into()];
    members.text_defaults.insert("order".into(), "FIRST".into());
    let mut remote = crate::schema_fixtures::remote("Members", RemoteShape::List { coverage: Coverage::Complete }, "5.minutes");
    for name in ["groupId", "order"] { remote.variables.insert(name.into(), VariableSource::Param { name: name.into() }); }
    members.remote = Some(remote);
    model.relations.push(members);
    model.change_feed = Some(serde_json::from_value(json!({"subscription":"Changes","root":"changes","area":"area","kind":"kind","id":"id"})).unwrap());
    model.changes = vec![serde_json::from_value(json!({"area":"GROUP","relation":"members","parameter":"groupId"})).unwrap()];
    let operations = json!([
        {"name":"Members","document":"query Members($groupId: String!, $order: String) { members(groupId: $groupId, order: $order) { id } }"},
        {"name":"Changes","document":"subscription Changes { changes { area kind id } }"}
    ]);
    let world = World::new("server", "A", true);
    world.answer_with("Members", json!({"data":{"members":[{"id":"r1"}]}}));
    let (database, transport) = feed_database_over(None, Arc::default(), world.clone(), serde_json::to_string(&vec![model]).unwrap(), operations).await;
    let query = |params| json!({"model":"Record", "relation":"members", "params":params}).to_string();
    let observed = [json!({"groupId":"g1"}), json!({"groupId":"g1","order":"RECENT"}), json!({"groupId":"g2"})];
    let mut readers = Vec::new();
    for params in observed {
        let rows = Arc::new(crate::ffi::tape::Rows::default());
        let reader = database.watch_query(&query(params), rows.clone());
        bound(reader.wait_for_initial_load()).await.unwrap();
        readers.push((reader, rows));
    }
    let saved = json!({"groupId":"g1","order":"NAME"});
    let epoch = database.session_epoch();
    bound(database.refresh(epoch, "Record".into(), Some("members".into()), saved.to_string())).await.unwrap();
    let events = database.subscribe_values(epoch, ReadRequest::Events { model: "Record".into() });
    assert!(matches!(bound(events.pull_next()).await, Some(ReadValue::Ready)));
    transport.subscribed(&database).await;
    let token = transport.token.lock().unwrap().clone().unwrap();
    let requests = || world.log().iter().filter(|entry| entry.operation == "Members").count();
    let before = requests();
    world.answer_with("Members", json!({"data":{"members":[{"id":"r1"},{"id":"r2"}]}}));
    transport.clock.advance(1_000);
    assert!(transport.cable.event(&token, json!({"data":{"changes":[{"area":"GROUP","kind":"UPDATED","id":"g1"}]}})));
    assert!(matches!(bound(events.pull_next()).await, Some(ReadValue::Event { id, .. }) if id == "g1"));
    crate::test_wait::settled(&database, "both observed orders get the new member", || readers[..2].iter().all(|(_, rows)| rows.len() == 2)).await;
    assert_eq!((readers[2].1.len(), requests() - before), (1, 2));
    let rows = Arc::new(crate::ffi::tape::Rows::default());
    let _reader = database.watch_query(&query(saved), rows.clone());
    crate::test_wait::settled(&database, "the saved order rereads when opened", || rows.len() == 2).await;
    assert_eq!(requests() - before, 3);
    bound(database.close_database()).await.unwrap();
}

async fn feed_events() -> (Arc<Database>, Arc<FeedTransport>, Arc<ReadStream>, String) {
    let (database, transport) = feed_database().await;
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Chat".into() });
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Ready)));
    let token = transport.token.lock().unwrap().clone().unwrap();
    (database, transport, stream, token)
}

async fn feed_listen_events(listen: serde_json::Value) -> (Arc<Database>, Arc<FeedTransport>, Arc<ReadStream>, String) {
    let (database, transport) = feed_database_with_listen(Some(listen)).await;
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Chat".into() });
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Ready)));
    let token = transport.token.lock().unwrap().clone().unwrap();
    (database, transport, stream, token)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_payload_lands_then_a_delete_removes_it() {
    let (database, transport, stream, token) = feed_events().await;
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","action":"UPDATED","recordId":"c1","chat":{"id":"c1","title":"after","revision":2,"lists":["PRIMARY"]}}]}}})));
    let value = bound(stream.pull_next()).await.unwrap();
    assert!(matches!(value, ReadValue::Event { position: 1, area, kind, id, before: None, after: Some(row) } if area == "MESSAGE" && kind == "UPDATED" && id == "c1" && crate::ffi::tests::lifecycle_tests::named(&row, "after")));
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","action":"DELETED","recordId":"c1"}]}}})));
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { id, before: Some(_), after: None, .. }) if id == "c1"));
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn feed_changes_entry_incomplete() {
    let (database, transport, stream, token) = feed_events().await;
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","recordId":"c1"},{"topic":"MESSAGE","action":"UPDATED","recordId":"c2","chat":{"id":"c2","title":"after","revision":2,"lists":["PRIMARY"]}}]}}})));
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { position: 1, id, .. }) if id == "c2"));
    assert_eq!(bound(database.subscription_census()).await.unwrap().refused_events, 1);
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn feed_changes_area_fanout() {
    let (database, transport) = feed_database_with_models(None, true, false).await;
    let chat = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Chat".into() });
    let room = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Room".into() });
    assert!(matches!(bound(chat.pull_next()).await, Some(ReadValue::Ready)));
    assert!(matches!(bound(room.pull_next()).await, Some(ReadValue::Ready)));
    let token = transport.token.lock().unwrap().clone().unwrap();
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","action":"UPDATED","recordId":"c1","chat":{"id":"c1","title":"after","revision":2,"lists":[]}}]}}})));
    for stream in [&chat, &room] {
        assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { position: 1, id, after: Some(row), .. }) if id == "c1" && crate::ffi::tests::lifecycle_tests::named(&row, "after")));
    }
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn feed_composite_id() {
    let (database, transport, stream, token) = feed_listen_events(json!({"subscription":"RecordEvents", "root":"recordEvents.item", "id":["group", "entry"]})).await;
    for (revision, title) in [(1, "first"), (2, "second")] {
        assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"item":{"group":"g1","entry":"e1","title":title,"revision":revision,"lists":[]}}}})));
        assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { id, after: Some(row), .. }) if id == "g1:e1" && crate::ffi::tests::lifecycle_tests::named(&row, title)));
    }
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn feed_live_event_memory_no_id() {
    let listen = json!({"subscription":"RecordEvents", "root":"recordEvents.item"});
    let (database, transport) = feed_database_with_models(Some(listen), false, true).await;
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Chat".into() });
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Ready)));
    let token = transport.token.lock().unwrap().clone().unwrap();
    let mut ids = Vec::new();
    for title in ["first", "second"] {
        assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"item":{"title":title,"revision":1,"lists":[]}}}})));
        let Some(ReadValue::Event { id, after: Some(row), .. }) = bound(stream.pull_next()).await else { panic!("the event was not delivered") };
        assert!(crate::ffi::tests::lifecycle_tests::named(&row, title));
        assert_eq!(uuid::Uuid::parse_str(&id).unwrap().get_version_num(), 4);
        ids.push(id);
    }
    assert_ne!(ids[0], ids[1]);
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn feed_apply_values() {
    let listen = json!({"subscription":"RecordEvents", "root":"recordEvents.item", "set":{"typing":true}, "apply":{"effect":"upsert"}});
    let (database, transport, stream, token) = feed_listen_events(listen).await;
    let entity = database.subscribe_values(database.session_epoch(), ReadRequest::Entity { model: "Chat".into(), id: "c1".into(), fetch: ReadFetch::Never });
    assert!(matches!(bound(entity.pull_next()).await, Some(ReadValue::Snapshot { rows, .. }) if rows.is_empty()));
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"item":{"id":"c1","title":"after","revision":1,"lists":[]}}}})));
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { id, .. }) if id == "c1"));
    assert!(matches!(bound(entity.pull_next()).await, Some(ReadValue::Delta { edits, .. }) if matches!(crate::ffi::RowEdit::carried(&edits).as_slice(), [row] if row.cells.contains(&Cell::Bool { value: true }))));
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn feed_apply_values_on_delete() {
    let listen = json!({"subscription":"RecordEvents", "root":"recordEvents.item", "set":{"typing":true}, "deleted_by":"deleted", "apply":{"effect":"upsert"}});
    let (database, transport, stream, token) = feed_listen_events(listen).await;
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"item":{"id":"c1","deleted":true}}}})));
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { id, after: None, .. }) if id == "c1"));
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","action":"UPDATED","recordId":"c1","chat":{"id":"c1","title":"after","revision":1,"lists":[]}}]}}})));
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { after: Some(_), .. })));
    let entity = database.subscribe_values(database.session_epoch(), ReadRequest::Entity { model: "Chat".into(), id: "c1".into(), fetch: ReadFetch::Never });
    assert!(matches!(bound(entity.pull_next()).await, Some(ReadValue::Snapshot { rows, .. }) if rows.len() == 1 && rows[0].cells.contains(&Cell::Bool { value: false })));
    bound(database.close_database()).await.unwrap();
}

async fn feed_conditional_delete(listen: serde_json::Value, field: &'static str, value: serde_json::Value) {
    let (database, transport, stream, token) = feed_listen_events(listen).await;
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","action":"UPDATED","recordId":"c1","chat":{"id":"c1","title":"before","revision":1,"lists":[]}}]}}})));
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { after: Some(_), .. })));
    let mut item = json!({"id":"c1"});
    item[field] = value;
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"item":item}}})));
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { id, before: Some(_), after: None, .. }) if id == "c1"));
    bound(database.close_database()).await.unwrap();
}

/// An event whose payload cannot be turned into a record is lost for the reader and counted as refused; nothing is delivered for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_event_is_lost_to_the_reader_and_counted_refused() {
    let item = json!({"subscription":"RecordEvents", "root":"recordEvents.item"});
    let cases = [
        (None, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","action":"UPDATED","recordId":"c1","chat":{"id":"c1"}}]}}})),
        (None, json!({"data":{"recordEvents":{"entries":{}}}})),
        (Some(item.clone()), json!({"data":{"recordEvents":{"item":{"title":"missing","revision":1,"lists":[]}}}})),
        (Some(json!({"subscription":"RecordEvents", "root":"recordEvents.item", "id":["group", "entry"]})), json!({"data":{"recordEvents":{"item":{"group":"g1","title":"missing","revision":1,"lists":[]}}}})),
        (Some(json!({"subscription":"RecordEvents", "root":"recordEvents.item", "apply":{"effect":"ephemeral", "fields":{"typing":"active"}}})), json!({"data":{"recordEvents":{"item":{"id":"c1"}}}})),
    ];
    for (index, (listen, payload)) in cases.into_iter().enumerate() {
        let (database, transport, stream, token) = match listen { Some(listen) => feed_listen_events(listen).await, None => feed_events().await };
        assert!(transport.cable.event(&token, payload));
        assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Lost { first: 1, last: 1 })), "case {index}");
        assert_eq!(bound(database.subscription_census()).await.unwrap().refused_events, 1, "case {index}");
        bound(database.close_database()).await.unwrap();
    }
}

/// A record the listener's condition marks as deleted (`deleted_by` a true field, `deleted_unless` a false one) removes the stored row.
#[tokio::test(flavor = "multi_thread")]
async fn a_conditional_delete_event_removes_the_row() {
    let cases = [
        (json!({"subscription":"RecordEvents", "root":"recordEvents.item", "deleted_by":"gone", "apply":{"effect":"upsert"}}), "gone", json!(true)),
        (json!({"subscription":"RecordEvents", "root":"recordEvents.item", "deleted_unless":"active", "apply":{"effect":"upsert"}}), "active", json!(false)),
    ];
    for (listen, field, value) in cases { feed_conditional_delete(listen, field, value).await; }
}


async fn next_rows(rig: &Rig, stream: &ReadStream, expected: i64) -> i64 {
    let value = bound(stream.pull_next()).await.unwrap();
    let (revision, rows) = match value {
        ReadValue::Snapshot { revision, rows, .. } => (revision, rows),
        ReadValue::Delta { revision, edits, .. } => (revision, crate::ffi::RowEdit::carried(&edits)),
        other => panic!("unexpected value: {other:?}"),
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(cell(rig, "Moment", &rows[0], "visitsCount"), Cell::Int { value: expected });
    revision
}

async fn settled_after_rows(name: &str, stream: &Arc<ReadStream>, state: crate::ffi::ReadState) {
    if state.settled {
        assert_eq!(state.phase, crate::ffi::ReadPhase::Loaded, "{name}: {state:?}");
        return;
    }
    match crate::test_wait::within_named(8, name, stream.pull_next()).await {
        Some(ReadValue::State { state, .. }) => assert!(state.settled && state.phase == crate::ffi::ReadPhase::Loaded, "{name}: {state:?}"),
        other => panic!("{name}: expected one State frame, got {other:?}"),
    }
}

async fn assert_quiet(db: &Database, streams: &[&Arc<ReadStream>]) {
    let mut pulls: Vec<_> = streams.iter().map(|stream| Box::pin(stream.pull_next())).collect();
    for pull in &mut pulls {
        let seen = std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(pull.as_mut(), cx))).await;
        assert!(seen.is_pending(), "unexpected delivery before the barrier: {seen:?}");
    }
    let life = db.life_handle();
    bound(tokio::task::spawn_blocking(move || life.barrier())).await.unwrap();
    for pull in &mut pulls {
        let seen = std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(pull.as_mut(), cx))).await;
        assert!(seen.is_pending(), "unexpected delivery after the barrier: {seen:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_prop_one_change_every_view_response_and_rejection() {
    let rig = Rig::encrypted_edited(false, false, false, events(|models| { add_chat(models); add_profile(models); add_moment(models); })).await;
    rig.login_ios("A").await;
    rig.land("Moment", json!({"id":"m1", "userId":"u1", "visitsCount":2, "reacted":false})).await;
    let db = &rig.database;
    let floor = db.db.revision_seq().unwrap();
    let epoch = db.session_epoch();
    let list = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Moment"}"#) });
    let entity = db.subscribe_values(epoch, ReadRequest::Entity { model: "Moment".into(), id: "m1".into(), fetch: ReadFetch::Never });
    let count = db.subscribe_values(epoch, ReadRequest::Count { query: crate::ffi::QuerySpec::json(r#"{"model":"Moment"}"#) });
    let (first_list, first_entity) = (next_rows(&rig, &list, 2).await, next_rows(&rig, &entity, 2).await);
    assert!(first_list >= floor && first_entity >= floor, "the landing value is not older than its commit: {first_list} {first_entity} floor {floor}");
    assert!(matches!(bound(count.pull_next()).await, Some(ReadValue::Count { count: 1, .. })));
    let hold = rig.world.hold_then("MomentReact", Fault::Answer(json!({"data":{"momentReact":{"__typename":"Moment","id":"m1","visitsCount":4,"reacted":true}}})));
    let receipt = bound(db.act(epoch, "Moment".into(), "m1".into(), "react".into(), json!({"visitsCount":3,"reacted":true}).to_string(), "{}".into())).await.unwrap();
    hold.entered().await;
    let (local_list, local_entity) = (next_rows(&rig, &list, 3).await, next_rows(&rig, &entity, 3).await);
    assert!(local_list >= receipt.revision && local_entity >= receipt.revision, "the first value shows the optimistic row or the sending status that follows it: {local_list} {local_entity}");
    hold.release();
    assert!(bound(db.confirmed(receipt, false)).await.is_ok());
    let (server_list, server_entity) = (next_rows(&rig, &list, 4).await, next_rows(&rig, &entity, 4).await);
    assert!(server_list > local_list && server_entity > local_entity, "the server value follows the optimistic one on each stream");
    let refused = rig.world.hold_then("MomentReact", Fault::Business);
    let receipt = bound(db.act(epoch, "Moment".into(), "m1".into(), "react".into(), json!({"visitsCount":5}).to_string(), "{}".into())).await.unwrap();
    refused.entered().await;
    let (draft_list, draft_entity) = (next_rows(&rig, &list, 5).await, next_rows(&rig, &entity, 5).await);
    assert!(draft_list >= receipt.revision && draft_entity >= receipt.revision, "the first value shows the optimistic row or the sending status that follows it: {draft_list} {draft_entity}");
    refused.release();
    assert!(matches!(bound(db.confirmed(receipt, false)).await, Err(crate::ffi::DbError::Rejected { kept: false, .. })));
    let (rollback_list, rollback_entity) = (next_rows(&rig, &list, 4).await, next_rows(&rig, &entity, 4).await);
    assert!(rollback_list > draft_list && rollback_entity > draft_entity, "the rollback follows the draft on each stream");
    assert_quiet(db, &[&list, &entity, &count]).await;
    assert_eq!(rollback_list, rollback_entity, "both streams end on one revision once settled (P-DLV-17)");
    db.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_prop_one_change_every_view_feed() {
    let (db, transport) = feed_database().await;
    let epoch = db.session_epoch();
    bound(db.node(epoch, "Chat".into(), "node".into(), "c1".into(), true)).await.unwrap().unwrap();
    let events = db.subscribe_values(epoch, ReadRequest::Events { model: "Chat".into() });
    assert!(matches!(bound(events.pull_next()).await, Some(ReadValue::Ready)));
    let list = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Chat"}"#) });
    let entity = db.subscribe_values(epoch, ReadRequest::Entity { model: "Chat".into(), id: "c1".into(), fetch: ReadFetch::Never });
    let count = db.subscribe_values(epoch, ReadRequest::Count { query: crate::ffi::QuerySpec::json(r#"{"model":"Chat"}"#) });
    for stream in [&list, &entity, &count] { bound(stream.pull_next()).await.unwrap(); }
    loop {
        let notified = transport.opened.notified();
        if transport.token.lock().unwrap().is_some() { break; }
        bound(notified).await;
    }
    let token = transport.token.lock().unwrap().clone().unwrap();
    let floor = db.db.revision_seq().unwrap();
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","action":"UPDATED","recordId":"m1","chat":{"id":"c1","title":"after","revision":2,"lists":["PRIMARY"]}}]}}})));
    let mut revisions = Vec::new();
    for stream in [&list, &entity] {
        let value = bound(stream.pull_next()).await.unwrap();
        let (revision, rows) = match value { ReadValue::Delta { revision, edits, .. } => (revision, crate::ffi::RowEdit::carried(&edits)), ReadValue::Snapshot { revision, rows, .. } => (revision, rows), other => panic!("{other:?}") };
        assert_eq!(rows.len(), 1);
        assert!(crate::ffi::tests::lifecycle_tests::named(&rows[0], "after"));
        revisions.push(revision);
    }
    assert!(revisions.iter().all(|revision| *revision > floor), "a stream showed the event before its commit: {revisions:?}, floor {floor}");
    assert_quiet(&db, &[&list, &entity, &count]).await;
    assert_eq!(revisions[0], revisions[1], "both streams end on one revision once settled (P-DLV-17)");
    db.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_prop_one_change_every_view_related_row() {
    let rig = Rig::signed_as(World::new("server", "A", true), false, events(|models| { add_chat(models); add_profile(models); add_reactions(models); add_reactor_user(models); })).await;
    rig.land("User", json!({"id":"u2","name":"Bob"})).await;
    rig.land("Message", json!({"id":"m1","chatId":"c1","text":"hello","at":1,"reactions":[{"body":"B","userId":"u2","user":{"name":"Old"}}]})).await;
    let db = &rig.database;
    let epoch = db.session_epoch();
    let list = db.subscribe_values(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Message"}"#) });
    let entity = db.subscribe_values(epoch, ReadRequest::Entity { model: "Message".into(), id: "m1".into(), fetch: ReadFetch::Never });
    let count = db.subscribe_values(epoch, ReadRequest::Count { query: crate::ffi::QuerySpec::json(r#"{"model":"Message"}"#) });
    for stream in [&list, &entity, &count] { bound(stream.pull_next()).await.unwrap(); }
    rig.world.answer_with("UserNode", json!({"data":{"node":{"__typename":"User","id":"u2","name":"Bob"}}}));
    let nodes = rig.world.count("UserNode");
    let hold = rig.world.hold_then("ProfileUpdate", Fault::Business);
    let receipt = bound(db.act(epoch, "User".into(), "u2".into(), "update".into(), json!({"name":"Robert"}).to_string(), json!({"name":"Robert"}).to_string())).await.unwrap();
    hold.entered().await;
    let mut revisions = Vec::new();
    for stream in [&list, &entity] {
        let value = bound(stream.pull_next()).await.unwrap();
        let (revision, rows) = match value { ReadValue::Delta { revision, edits, .. } => (revision, crate::ffi::RowEdit::carried(&edits)), ReadValue::Snapshot { revision, rows, .. } => (revision, rows), other => panic!("{other:?}") };
        assert_eq!(rows.len(), 1);
        assert!(texts(&cell(&rig, "Message", &rows[0], "reactions")).contains(&"Robert".to_string()));
        revisions.push(revision);
    }
    assert!(revisions.iter().all(|revision| *revision >= receipt.revision), "a stream showed the overlay before the receipt: {revisions:?}, receipt {}", receipt.revision);
    hold.release();
    assert!(matches!(bound(db.confirmed(receipt, false)).await, Err(crate::ffi::DbError::Rejected { kept: false, .. })));
    let mut restored = Vec::new();
    let mut restored_states = Vec::new();
    for stream in [&list, &entity] {
        let value = bound(stream.pull_next()).await.unwrap();
        let (revision, rows, state) = match value { ReadValue::Delta { revision, edits, state, .. } => (revision, crate::ffi::RowEdit::carried(&edits), state), ReadValue::Snapshot { revision, rows, state, .. } => (revision, rows, state), other => panic!("{other:?}") };
        assert!(texts(&cell(&rig, "Message", &rows[0], "reactions")).contains(&"Bob".to_string()));
        restored.push(revision);
        restored_states.push(state);
    }
    assert!(restored[0] > revisions[0] && restored[1] > revisions[1], "the restore follows the overlay on each stream");
    rig.clock.advance(1_000);
    crate::test_wait::settled(&rig, "the refusal owes the receiver one node read", || rig.world.count("UserNode") == nodes + 1).await;
    let life = db.life_handle();
    bound(tokio::task::spawn_blocking(move || life.barrier())).await.unwrap();
    for ((name, stream), state) in [("list", &list), ("entity", &entity)].into_iter().zip(restored_states) { settled_after_rows(name, stream, state).await; }
    assert_quiet(db, &[&list, &entity, &count]).await;
    assert_eq!(restored[0], restored[1], "both streams end on one revision once settled (P-DLV-17)");
    db.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn dlv_live_overlay_position() {
    let listen = json!({"subscription":"RecordEvents", "root":"recordEvents.item", "apply":{"effect":"ephemeral", "fields":{"typing":"active"}}});
    let (database, transport, stream, token) = feed_listen_events(listen).await;
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"MESSAGE","action":"UPDATED","recordId":"c1","chat":{"id":"c1","title":"t","revision":1,"lists":[]}}]}}})));
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Event { after: Some(_), .. })));
    let entity = database.subscribe_values(database.session_epoch(), ReadRequest::Entity { model: "Chat".into(), id: "c1".into(), fetch: ReadFetch::Never });
    let ReadValue::Snapshot { revision, rows, .. } = bound(entity.pull_next()).await.unwrap() else { panic!("the first value is a Snapshot") };
    assert!(rows[0].cells.contains(&Cell::Bool { value: false }));
    for (active, shown) in [(true, true), (false, false)] {
        assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"item":{"id":"c1","active":active}}}})));
        let value = loop {
            match bound(entity.pull_next()).await.unwrap() {
                ReadValue::Delta { revision: seen, edits, .. } => { assert_eq!(seen, revision, "an overlay-only batch keeps the revision"); break crate::ffi::RowEdit::carried(&edits); }
                ReadValue::State { .. } => {}
                other => panic!("an overlay-only batch is a Delta: {other:?}"),
            }
        };
        assert!(value[0].cells.contains(&Cell::Bool { value: shown }), "active={active}: {value:?}");
    }
    bound(database.close_database()).await.unwrap();
}

/// feed_prop_changed_by_reader_wants (P-FEED-29, D-145): a reader of a list of a model with `changed_by` and no `events` stream gets the subscription, and an event of the area rereads the list once.
#[tokio::test(flavor = "multi_thread")]
async fn feed_prop_changed_by_reader_wants() {
    let world = World::new("server", "A", true);
    let (database, transport) = feed_database_changed_by(world.clone(), None, None, false, vec![json!({"area":"CHAT","relation":"list","observed":true})]).await;
    let rows = Arc::new(crate::ffi::tape::Rows::default());
    let stream = database.watch_query(r#"{"model":"Chat","relation":"list","params":{"list":"PRIMARY"}}"#, rows.clone());
    bound(stream.wait_for_initial_load()).await.unwrap();
    transport.subscribed(&database).await;
    let token = transport.token.lock().unwrap().clone().unwrap();
    transport.clock.advance(1_000);
    let before = world.count("ChatList");
    world.answer_with("ChatList", json!({"data":{"chats":[{"__typename":"Chat","id":"c1","title":"after","revision":2,"lists":["PRIMARY"]}]}}));
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"CHAT","action":"UPDATED","recordId":"c1"}]}}})));
    crate::test_wait::settled(&database, "the list shows the reread chat", || rows.len() == 1).await;
    assert_eq!(world.count("ChatList"), before + 1, "one request for one event");
    bound(database.close_database()).await.unwrap();
}

/// feed_prop_event_area_kind (P-FEED-28, D-146): the `events` stream gives the area and the kind of the record for each form of `changed_by`.
#[tokio::test(flavor = "multi_thread")]
async fn feed_prop_event_area_kind() {
    let changes = vec![
        json!({"area":"PAYLOAD","relation":"node","payload":"chat","removes_on":["GONE"]}),
        json!({"area":"NODE","relation":"node"}),
        json!({"area":"NAMED","relation":"list","parameter":"list"}),
        json!({"area":"OBSERVED","relation":"list","observed":true}),
    ];
    let (database, transport) = feed_database_changed_by(World::new("server", "A", true), None, None, false, changes).await;
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Chat".into() });
    assert!(matches!(bound(stream.pull_next()).await, Some(ReadValue::Ready)));
    let token = transport.token.lock().unwrap().clone().unwrap();
    let chat = json!({"id":"c1","title":"after","revision":2,"lists":[]});
    let forms = [("PAYLOAD", "UPDATED"), ("PAYLOAD", "GONE"), ("NODE", "CREATED"), ("NAMED", "UPDATED"), ("OBSERVED", "TOUCHED")];
    for (area, kind) in forms {
        assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":area,"action":kind,"recordId":"c1","chat":chat}]}}})));
        let Some(ReadValue::Event { area: seen_area, kind: seen_kind, id, .. }) = bound(stream.pull_next()).await else { panic!("no event for {area} {kind}") };
        assert_eq!((seen_area.as_str(), seen_kind.as_str(), id.as_str()), (area, kind, "c1"));
    }
    bound(database.close_database()).await.unwrap();
}

/// feed_payload_two_models_one_entry (D-151): one entry with two payload objects lands one row in each model that declares the area and gives each model one event.
#[tokio::test(flavor = "multi_thread")]
async fn feed_payload_two_models_one_entry() {
    let changes = vec![json!({"area":"MESSAGE","relation":"node","payload":"chat"})];
    let world = World::new("server", "A", true);
    let (database, transport) = feed_database_changed_by(world.clone(), None, Some("room"), false, changes).await;
    let chat = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Chat".into() });
    let room = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Room".into() });
    assert!(matches!(bound(chat.pull_next()).await, Some(ReadValue::Ready)));
    assert!(matches!(bound(room.pull_next()).await, Some(ReadValue::Ready)));
    let token = transport.token.lock().unwrap().clone().unwrap();
    let requests = world.count("ChatNode");
    let entry = json!({"topic":"MESSAGE","action":"CREATED","recordId":"m1","chat":{"__typename":"Chat","id":"1","title":"chat","revision":5,"lists":[]},"room":{"__typename":"Room","id":"r1","title":"room","revision":1,"lists":[]}});
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[entry]}}})));
    assert!(matches!(bound(chat.pull_next()).await, Some(ReadValue::Event { position: 1, area, kind, id, after: Some(row), .. }) if area == "MESSAGE" && kind == "CREATED" && id == "1" && crate::ffi::tests::lifecycle_tests::named(&row, "chat")));
    assert!(matches!(bound(room.pull_next()).await, Some(ReadValue::Event { position: 1, area, kind, id, after: Some(row), .. }) if area == "MESSAGE" && kind == "CREATED" && id == "r1" && crate::ffi::tests::lifecycle_tests::named(&row, "room")));
    for (model, id, title) in [("Chat", "1", "chat"), ("Room", "r1", "room")] {
        let entity = database.subscribe_values(database.session_epoch(), ReadRequest::Entity { model: model.into(), id: id.into(), fetch: ReadFetch::Never });
        assert!(matches!(bound(entity.pull_next()).await, Some(ReadValue::Snapshot { rows, .. }) if rows.len() == 1 && crate::ffi::tests::lifecycle_tests::named(&rows[0], title)), "{model} row");
    }
    assert_eq!(bound(database.subscription_census()).await.unwrap().refused_events, 0);
    assert_eq!(world.count("ChatNode"), requests);
    bound(database.close_database()).await.unwrap();
}

/// M24: `insert_on: :server` with `changed_by via: :node` acts only for the node read that a `changed_by` event starts; an unchanged row enters the loaded window, a node read by the caller puts no row into it.
#[tokio::test(flavor = "multi_thread")]
async fn data_insert_on_node_reread() {
    let world = World::new("server", "A", true);
    let changes = vec![json!({"area":"CHAT","relation":"node"})];
    let (database, transport) = feed_database_joining(world.clone(), None, None, false, changes, (true, false)).await;
    let chat = |id: &str| json!({"data":{"node":{"__typename":"Chat","id":id,"title":"t","revision":1,"lists":["PRIMARY"]}}});
    let list = Arc::new(crate::ffi::tape::Rows::default());
    let window = database.watch_query(r#"{"model":"Chat","relation":"list","params":{"list":"PRIMARY"}}"#, list.clone());
    world.answer_with("ChatList", json!({"data":{"chats":[]}}));
    bound(window.wait_for_initial_load()).await.unwrap();
    transport.subscribed(&database).await;
    let token = transport.token.lock().unwrap().clone().unwrap();
    let mut nodes = Vec::new();
    for id in ["c2", "c1"] {
        world.answer_with("ChatNode", chat(id));
        let rows = Arc::new(crate::ffi::tape::Rows::default());
        nodes.push(database.watch_query(&json!({"model":"Chat","relation":"node","params":{crate::schema::NODE_PARAM: id}}).to_string(), rows.clone()));
        crate::test_wait::settled(&database, "the node is read", || rows.len() == 1).await;
    }
    assert_eq!(list.len(), 0, "a node read by the caller puts no row into the window");
    transport.clock.advance(1_000);
    let asked = world.count("ChatNode");
    world.answer_with("ChatNode", chat("c1"));
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"CHAT","action":"UPDATED","recordId":"c1"}]}}})));
    crate::test_wait::settled(&database, "the event starts one node read", || world.count("ChatNode") == asked + 1).await;
    crate::test_wait::settled(&database, "the node read is done", || true).await;
    assert_eq!(list.len(), 1, "the reread row joins the window");
    bound(database.close_database()).await.unwrap();
}

/// D-456, P-DLV-32: the first read of a stream took its snapshot before its window landed and answers after the loaded state came: the stream reads again up to the revision of that state and shows the loaded window.
#[tokio::test(flavor = "multi_thread")]
async fn first_read_older_than_the_window_landing_shows_the_loaded_window() {
    let world = World::new("server", "A", true);
    let (database, _transport) = feed_database_joining(world.clone(), None, None, false, vec![json!({"area":"CHAT","relation":"node"})], (true, false)).await;
    let held = world.hold_next("ChatList");
    let gate = Arc::new((crate::test_wait::Flag::default(), crate::test_wait::Flag::default()));
    *database.db.snapshot_gate.lock().unwrap() = Some(gate.clone());
    let list = Arc::new(crate::ffi::tape::Rows::default());
    let _window = database.watch_query(r#"{"model":"Chat","relation":"list","params":{"list":"PRIMARY"}}"#, list.clone());
    let snapshot = gate.clone();
    crate::test_wait::within(tokio::task::spawn_blocking(move || snapshot.0.wait_blocking("the first read took its snapshot"))).await.unwrap();
    held.entered().await;
    held.release();
    bound(database.load(database.session_epoch(), "Chat".into(), "list".into(), r#"{"list":"PRIMARY"}"#.into())).await.unwrap();
    gate.1.set();
    crate::test_wait::settled_showing(&database, "the stream shows the loaded window", || format!(": phases {:?}", list.1.lock().unwrap().iter().map(|seen| (seen.revision, seen.phase)).collect::<Vec<_>>()), || list.1.lock().unwrap().last().is_some_and(|seen| seen.phase == Some(crate::ffi::ReadPhase::Loaded))).await;
    bound(database.close_database()).await.unwrap();
}

/// data_insert_on_node_reread_of_a_row_in_debt (D-397): the first reader of the `node` window of a row in debt lands the row as a node reread, so the row joins the window with `insert_on: :server` with `changed_by via: :node`.
#[tokio::test(flavor = "multi_thread")]
async fn data_insert_on_node_reread_of_a_row_in_debt() {
    let world = World::new("server", "A", true);
    let changes = vec![json!({"area":"CHAT","relation":"node"})];
    let (database, transport) = feed_database_joining(world.clone(), None, None, false, changes, (true, false)).await;
    let chat = |id: &str| json!({"data":{"node":{"__typename":"Chat","id":id,"title":"t","revision":1,"lists":["PRIMARY"]}}});
    let list = Arc::new(crate::ffi::tape::Rows::default());
    let window = database.watch_query(r#"{"model":"Chat","relation":"list","params":{"list":"PRIMARY"}}"#, list.clone());
    world.answer_with("ChatList", json!({"data":{"chats":[]}}));
    bound(window.wait_for_initial_load()).await.unwrap();
    transport.subscribed(&database).await;
    let token = transport.token.lock().unwrap().clone().unwrap();
    let node = |id: &str| json!({"model":"Chat","relation":"node","params":{crate::schema::NODE_PARAM: id}}).to_string();
    world.answer_with("ChatNode", chat("c1"));
    let first = Arc::new(crate::ffi::tape::Rows::default());
    let reader = database.watch_query(&node("c1"), first.clone());
    crate::test_wait::settled(&database, "the node is read", || first.len() == 1).await;
    assert_eq!(list.len(), 0, "a node read by the caller puts no row into the window");
    reader.cancel();
    assert!(transport.cable.event(&token, json!({"data":{"recordEvents":{"entries":[{"topic":"CHAT","action":"UPDATED","recordId":"c1"}]}}})));
    crate::test_wait::settled(&database, "the event is done", || true).await;
    assert_eq!(list.len(), 0, "nobody reads the row, so nothing lands");
    transport.clock.advance(1_000);
    world.answer_with("ChatNode", chat("c1"));
    let second = Arc::new(crate::ffi::tape::Rows::default());
    let _again = database.watch_query(&node("c1"), second.clone());
    crate::test_wait::settled(&database, "the row in debt is read by the first reader", || list.len() == 1).await;
    bound(database.close_database()).await.unwrap();
}

const SHOWN_LIST: &str = r#"{"model":"Chat","relation":"list","params":{"list":"PRIMARY"}}"#;
const OTHER_LIST: &str = r#"{"model":"Chat","relation":"list","params":{"list":"OTHER"}}"#;

#[tokio::test(flavor = "multi_thread")]
async fn a_foreground_refresh_window_reads_once_after_process_restart() {
    const QUERY: &str = r#"{"model":"Chat","relation":"foreground","params":{"list":"PRIMARY"}}"#;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("live.sqlite");
    let held: Arc<crate::ffi::tests::session_guards_tests::WatchedHeld> = Arc::default();
    let world = World::new("server", "A", true);
    let changes = vec![json!({"area":"CHAT","relation":"node"})];
    let (database, _) = feed_database_at(Some(path.to_string_lossy().into_owned()), held.clone(), world.clone(), None, None, false, changes.clone(), (true, true)).await;
    world.answer_with("ChatList", json!({"data":{"chats":[debt_chat("c1", "before")]}}));
    let rows = Arc::new(crate::ffi::tape::Rows::default());
    let reader = database.watch_query(QUERY, rows.clone());
    bound(reader.wait_for_initial_load()).await.unwrap();
    crate::test_wait::settled(&database, "the initial page was stored", || shows(&rows, "before")).await;
    let ordinary = database.watch_query(SHOWN_LIST, Arc::new(crate::ffi::tape::Rows::default()));
    bound(ordinary.wait_for_initial_load()).await.unwrap();
    super::crash_image_support::checkpoint_live(&database, &path).await;
    let fresh = directory.path().join("fresh.sqlite");
    std::fs::copy(&path, &fresh).unwrap();
    drop(reader);
    drop(ordinary);
    database.close_now();

    world.answer_with("ChatList", json!({"data":{"chats":[{"id":"c1","title":"after","revision":2,"lists":["PRIMARY"]}]}}));
    let before = world.count("ChatList");
    let (database, transport) = feed_database_at(Some(fresh.to_string_lossy().into_owned()), held, world.clone(), None, None, false, changes, (true, true)).await;
    transport.clock.advance(54_000);
    let rows = Arc::new(crate::ffi::tape::Rows::default());
    let ordinary = database.watch_query(SHOWN_LIST, rows.clone());
    bound(ordinary.wait_for_initial_load()).await.unwrap();
    crate::test_wait::settled(&database, "the ordinary window uses its saved freshness", || shows(&rows, "before")).await;
    assert_eq!(world.count("ChatList"), before);
    drop(ordinary);

    for _ in 0..2 {
        let rows = Arc::new(crate::ffi::tape::Rows::default());
        let reader = database.watch_query(QUERY, rows.clone());
        bound(reader.wait_for_initial_load()).await.unwrap();
        crate::test_wait::settled(&database, "the refreshed page reaches the reader", || shows(&rows, "after")).await;
        assert_eq!(world.count("ChatList"), before + 1);
        drop(reader);
        crate::test_wait::settled(&database, "the reader closes", || true).await;
    }
    database.close_now();
}

fn debt_chat(id: &str, title: &str) -> serde_json::Value { json!({"__typename":"Chat","id":id,"title":title,"revision":1,"lists":["PRIMARY"]}) }

fn node_event(transport: &FeedTransport, token: &str, id: &str) {
    assert!(transport.cable.event(token, json!({"data":{"recordEvents":{"entries":[{"topic":"CHAT","action":"UPDATED","recordId":id}]}}})));
}

fn shows(rows: &crate::ffi::tape::Rows, title: &str) -> bool { rows.0.lock().unwrap().iter().any(|row| crate::ffi::tests::lifecycle_tests::named(row, title)) }

/// A database whose list PRIMARY shows `c1` and whose list OTHER keeps the subscription open.
async fn debt_database(path: Option<String>, held: Arc<crate::ffi::tests::session_guards_tests::WatchedHeld>, world: &Arc<World>) -> (Arc<Database>, Arc<FeedTransport>, Arc<crate::ffi::tape::Rows>, Arc<crate::ffi::tape::Watched>, String) {
    let (database, transport) = feed_database_at(path, held, world.clone(), None, None, false, vec![json!({"area":"CHAT","relation":"node"})], (true, true)).await;
    world.answer_with("ChatList", json!({"data":{"chats":[debt_chat("c1", "before")]}}));
    let shown = Arc::new(crate::ffi::tape::Rows::default());
    let window = database.watch_query(SHOWN_LIST, shown.clone());
    bound(window.wait_for_initial_load()).await.unwrap();
    world.answer_with("ChatList", json!({"data":{"chats":[]}}));
    let other = database.watch_query(OTHER_LIST, Arc::new(crate::ffi::tape::Rows::default()));
    bound(other.wait_for_initial_load()).await.unwrap();
    transport.subscribed(&database).await;
    let token = transport.token.lock().unwrap().clone().unwrap();
    (database, transport, shown, window, token)
}

/// feed_node_event_for_an_unshown_row_is_paid_by_the_first_reader (D-393): the debt waits in the file for the first reader of the row, a null answer and a refused network end it as the rule says.
#[tokio::test(flavor = "multi_thread")]
async fn feed_node_event_for_an_unshown_row_is_paid_by_the_first_reader() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("debt.sqlite").to_string_lossy().to_string();
    let held: Arc<crate::ffi::tests::session_guards_tests::WatchedHeld> = Arc::default();
    let world = World::new("server", "A", true);
    let (database, transport, _shown, window, token) = debt_database(Some(path.clone()), held.clone(), &world).await;
    window.cancel();
    let (lists, nodes) = (world.count("ChatList"), world.count("ChatNode"));
    let events = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Chat".into() });
    assert!(matches!(bound(events.pull_next()).await, Some(ReadValue::Ready)));
    node_event(&transport, &token, "c1");
    assert!(matches!(bound(events.pull_next()).await, Some(ReadValue::Event { id, .. }) if id == "c1"), "the event landed");
    assert_eq!(world.count("ChatNode"), nodes, "nobody shows the row: no request");
    bound(database.close_database()).await.unwrap();
    let (database, _transport) = feed_database_at(Some(path), held, world.clone(), None, None, false, vec![json!({"area":"CHAT","relation":"node"})], (true, true)).await;
    world.answer_with("ChatList", json!({"data":{"chats":[debt_chat("c1", "before")]}}));
    world.fail_next("ChatNode", Fault::Down);
    let first = Arc::new(crate::ffi::tape::Rows::default());
    let _reader = database.watch_query(SHOWN_LIST, first.clone());
    crate::test_wait::settled(&database, "the first reader asks node and the network refuses it", || world.pending_faults() == 0).await;
    assert_eq!(world.count("ChatList"), lists, "the list is fresh and is not read");
    world.answer_with("ChatNode", json!({"data":{"node":debt_chat("c1", "after")}}));
    world.answer_with("ChatList", json!({"data":{"chats":[debt_chat("c1", "after")]}}));
    database.set_online(false).await.unwrap();
    database.set_online(true).await.unwrap();
    crate::test_wait::settled(&database, "the refused read repeats when the network returns", || shows(&first, "after")).await;
    crate::test_wait::settled(&database, "the payment is done", || true).await;
    assert_eq!(world.count("ChatNode"), nodes + 1, "one answered node request after the refused one, nothing after the payment");
    bound(database.close_database()).await.unwrap();
}

/// feed_prop_node_event_rereads_the_shown_row (P-FEED-42): for every order of the event and the reader, the shown row is read at most events + 1 times, the list never.
#[tokio::test(flavor = "multi_thread")]
async fn feed_prop_node_event_rereads_the_shown_row() {
    for (events, reader_first) in [(1usize, true), (1, false), (2, true), (2, false)] {
        let world = World::new("server", "A", true);
        let (database, transport, shown, window, token) = debt_database(None, Arc::default(), &world).await;
        let (lists, nodes) = (world.count("ChatList"), world.count("ChatNode"));
        world.answer_with("ChatNode", json!({"data":{"node":debt_chat("c1", "after")}}));
        let reader = if reader_first { Some(shown.clone()) } else { window.cancel(); None };
        for _ in 0..events {
            node_event(&transport, &token, "c1");
            crate::test_wait::settled(&database, "the event is done", || true).await;
        }
        let mut late_window = None;
        let reader = match reader { Some(rows) => rows, None => {
            let late = Arc::new(crate::ffi::tape::Rows::default());
            late_window = Some(database.watch_query(SHOWN_LIST, late.clone()));
            late
        } };
        crate::test_wait::settled(&database, "the shown row is the server value", || shows(&reader, "after")).await;
        crate::test_wait::settled(&database, "quiet", || true).await;
        let asked = world.count("ChatNode") - nodes;
        let (least, most) = if events == 1 { (1, 1) } else { (1, events + 1) };
        assert!((least..=most).contains(&asked), "events {events} reader_first {reader_first}: {asked} node requests, expected {least} to {most}");
        assert_eq!(world.count("ChatList"), lists, "events {events} reader_first {reader_first}: the list is never read");
        node_event(&transport, &token, "c9");
        crate::test_wait::settled(&database, "the event of a row outside the list is done", || true).await;
        assert_eq!(world.count("ChatNode") - nodes, asked, "events {events} reader_first {reader_first}: a row nobody shows asks nothing");
        bound(database.close_database()).await.unwrap();
        drop(late_window);
    }
}

/// feed_node_event_rereads_a_row_shown_by_a_list (count, D-393): a counter of the window with the row, event of the row: one node request, no list request, whichever order the cancel of the old window, the first snapshot of the counter and the commit of the event take.
#[tokio::test(flavor = "multi_thread")]
async fn feed_node_event_rereads_a_row_counted_by_a_window() {
    // (name, cancel first, first snapshot after the event commit, event before the counter opens, cancel after the counter shows)
    let orders = [
        ("cancel, open, event", true, false, false, false),
        ("open, cancel, event", false, false, false, true),
        ("cancel, open, event lands, first snapshot", true, true, false, false),
        ("cancel, event, open", true, false, true, false),
    ];
    for (name, cancel_first, hold, event_first, cancel_late) in orders {
        let world = World::new("server", "A", true);
        let (database, transport, _shown, window, token) = debt_database(None, Arc::default(), &world).await;
        let events = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Chat".into() });
        assert!(matches!(bound(events.pull_next()).await, Some(ReadValue::Ready)), "{name}");
        let (lists, nodes) = (world.count("ChatList"), world.count("ChatNode"));
        world.answer_with("ChatNode", json!({"data":{"node":debt_chat("c1", "after")}}));
        let gate = hold.then(|| Arc::new(crate::test_wait::Flag::default()));
        *database.db.view_gate.lock().unwrap() = gate.clone();
        if cancel_first { window.cancel(); }
        let count = Arc::new(crate::ffi::tape::Rows::default());
        let open = || database.subscribe_reading(database.session_epoch(), ReadRequest::Count { query: crate::ffi::QuerySpec::json(SHOWN_LIST) }, count.clone());
        if event_first {
            node_event(&transport, &token, "c1");
            assert!(matches!(bound(events.pull_next()).await, Some(ReadValue::Event { id, .. }) if id == "c1"), "{name}: the event landed");
            open();
        } else {
            open();
            if !hold { crate::test_wait::settled(&database, "the counter shows the window", || count.last().is_some()).await; }
            if cancel_late { window.cancel(); }
            node_event(&transport, &token, "c1");
            assert!(matches!(bound(events.pull_next()).await, Some(ReadValue::Event { id, .. }) if id == "c1"), "{name}: the event landed");
        }
        if let Some(gate) = &gate { gate.set(); }
        crate::test_wait::settled_showing(&database, "the counted row is read through node", || format!(" in order '{name}': requests {:?}, counter {:?}, {}", world.log().iter().map(|entry| entry.operation.clone()).collect::<Vec<_>>(), count.1.lock().unwrap().iter().map(|seen| (seen.revision, seen.size, seen.phase)).collect::<Vec<_>>(), transport.cable.counters()), || world.count("ChatNode") == nodes + 1).await;
        crate::test_wait::settled(&database, "quiet", || true).await;
        assert_eq!((world.count("ChatList"), world.count("ChatNode")), (lists, nodes + 1), "{name}");
        bound(database.close_database()).await.unwrap();
    }
}
