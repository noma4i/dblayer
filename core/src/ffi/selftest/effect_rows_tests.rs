use std::sync::Arc;

use serde_json::json;

use super::bridge_support_tests::{group, member_list, message, seed_members, strings};
use super::rig_tests::{bound, Fault, Rig, World};

#[tokio::test(flavor = "multi_thread")]
async fn out_outcome_discard_storage_error() {
    let rig = Rig::encrypted_with_options(false, true).await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    rig.world.fail_next("SendMessage", Fault::Http(422));
    let receipt = bound(rig.database.send(message(epoch, "pending", 1))).await.unwrap();
    let row = receipt.optimistic_value.as_ref().unwrap().id.clone();
    let operation = receipt.operation.unwrap();
    assert!(matches!(bound(rig.database.confirmed(receipt.clone(), false)).await, Err(crate::ffi::DbError::Rejected { kept: true, .. })));
    rig.database.db.lock().connection.execute_batch("PRAGMA query_only = ON").unwrap();
    let waiting_before = rig.database.life.waiting_calls();
    let waiting = { let db = rig.database.clone(); rig.spawn(async move { db.confirmed(receipt, true).await }) };
    crate::test_wait::settled(&rig, "confirmed waits for the rollback write", || rig.database.life.waiting_calls() > waiting_before).await;
    assert!(!waiting.is_finished(), "R17: the refused rollback write is retried by Backoff, the waiter gets no answer");
    assert!(bound(rig.database.read_row(epoch, "Message".into(), row.clone())).await.unwrap().is_some());
    assert!(crate::ffi::tests::queue_view_tests::queued(&rig.database).iter().any(|entry| entry.id.0 == operation));
    rig.database.db.lock().connection.execute_batch("PRAGMA query_only = OFF").unwrap();
    rig.clock.advance(60_000);
    let answer = bound(waiting).await.unwrap();
    assert!(matches!(&answer, Err(crate::ffi::DbError::Rejected { failure, kept: false }) if failure.message.contains("422")), "the waiter is answered after the Committed rollback, with the original refusal and not with the storage fault: {answer:?}");
    assert!(bound(rig.database.read_row(epoch, "Message".into(), row)).await.unwrap().is_none());
    assert!(!crate::ffi::tests::queue_view_tests::queued(&rig.database).iter().any(|entry| entry.id.0 == operation));
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn out_confirmed_before_failure_discard() {
    let rig = Rig::encrypted_with_options(false, true).await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let gate = rig.world.hold_then("SendMessage", Fault::Http(422));
    let receipt = bound(rig.database.send(message(epoch, "pending", 1))).await.unwrap();
    let id = receipt.optimistic_value.as_ref().unwrap().id.clone();
    let operation = receipt.operation.unwrap();
    gate.entered().await;
    let waiting_before = rig.database.life.waiting_calls();
    let waiting = { let db = rig.database.clone(); rig.spawn(async move { db.confirmed(receipt, true).await }) };
    crate::test_wait::settled(&rig, "confirmed waits before the refusal", || rig.database.life.waiting_calls() > waiting_before).await;
    let shared = rig.database.db.clone();
    let entered = Arc::new(crate::test_wait::Flag::default());
    let release = Arc::new(crate::test_wait::Flag::default());
    let (probe, done) = (entered.clone(), release.clone());
    *shared.after_commit.lock().unwrap() = Some(Box::new(move |result| {
        if !result.queue_operations.get(&operation).is_some_and(Option::is_none) { return; }
        probe.set();
        done.wait_blocking("the rollback announcement is released");
    }));
    gate.release();
    entered.wait("the rollback commits").await;
    assert!(!waiting.is_finished(), "the receipt answered before rollback was announced");
    release.set();
    let answer = bound(waiting).await.unwrap();
    assert!(matches!(answer, Err(crate::ffi::DbError::Rejected { failure, kept: false }) if failure.message.contains("422")));
    assert!(bound(rig.database.read_row(epoch, "Message".into(), id)).await.unwrap().is_none());
    assert!(!crate::ffi::tests::queue_view_tests::queued(&rig.database).iter().any(|entry| entry.id.0 == operation));
    *shared.after_commit.lock().unwrap() = None;
    rig.database.close_now();
}

async fn confirmed_group(rig: &Rig) -> crate::ffi::WireRow {
    let epoch = rig.database.session_epoch();
    let (values, args) = group("friends");
    let receipt = bound(rig.database.create(epoch, "Group".into(), values, args)).await.unwrap();
    assert!(bound(rig.database.confirmed(receipt, false)).await.is_ok());
    bound(rig.database.read_query(epoch, crate::ffi::QuerySpec::json(r#"{"model":"Group"}"#))).await.unwrap().into_iter().next().unwrap()
}

async fn remove_member(rig: &Rig, id: &str) {
    let epoch = rig.database.session_epoch();
    let receipt = bound(rig.database.act(epoch, "Group".into(), id.into(), "remove_member".into(), "{}".into(), json!({"userIds":["u4"]}).to_string())).await.unwrap();
    assert!(bound(rig.database.confirmed(receipt, false)).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn joining_multiple_members_keeps_each_once_in_order() {
    let world = World::new("server", "A", true);
    let rig = Rig::plain(world.clone(), false).await;
    let epoch = rig.database.session_epoch();
    let group = confirmed_group(&rig).await;
    let params = json!({"groupId": group.id, "order": "JOINED"});
    world.set_members("JOINED", &["u1", "u2", "u3", "u4", "u5"]);
    bound(rig.database.refresh(epoch, "Member".into(), Some("group_members".into()), params.to_string())).await.unwrap();
    let removed = bound(rig.database.act(epoch, "Group".into(), group.id.clone(), "remove_member".into(), "{}".into(), json!({"userIds":["u4","u5"]}).to_string())).await.unwrap();
    assert!(bound(rig.database.confirmed(removed, false)).await.is_ok());
    let hold = world.hold_next("AddMember");
    let receipt = bound(rig.database.act(epoch, "Group".into(), group.id.clone(), "add_member".into(), "{}".into(), json!({"userIds":["u4","u5","u4"]}).to_string())).await.unwrap();
    hold.entered().await;
    let query = json!({"model":"Member","relation":"group_members","params":params});
    let ids: Vec<_> = bound(rig.database.read_query(epoch, crate::ffi::QuerySpec::json(query.to_string()))).await.unwrap().into_iter().map(|row| row.id).collect();
    assert_eq!(ids, ["u1", "u2", "u3", "u4", "u5"]);
    hold.release();
    assert!(bound(rig.database.confirmed(receipt, false)).await.is_ok());
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn boundary_receipt_orders() {
    let world = World::new("server", "A", true);
    let rig = Rig::plain(world.clone(), false).await;
    let epoch = rig.database.session_epoch();
    let group = confirmed_group(&rig).await;
    let hold = world.hold_next("AddMember");
    let receipt = bound(rig.database.act(epoch, "Group".into(), group.id.clone(), "add_member".into(), "{}".into(), json!({"userIds":["u9"]}).to_string())).await.unwrap();
    hold.entered().await;
    hold.release();
    let first = bound(rig.database.confirmed(receipt.clone(), false)).await.unwrap();
    let leaving = bound(rig.database.act(epoch, "Group".into(), group.id, "leave".into(), "{}".into(), "{}".into())).await.unwrap();
    assert!(bound(rig.database.confirmed(leaving, false)).await.is_ok());
    let second = bound(rig.database.confirmed(receipt, false)).await.unwrap();
    assert!(first.value.is_some());
    assert_eq!(second.answer_json, first.answer_json);
    assert!(second.value.is_none(), "the value is the row of the Store when the answer is given: the row left");
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_destroy_restores_the_row_according_to_its_declaration() {
    for fault in [Fault::Http(422), Fault::Business] {
        let world = World::new("server", "A", true);
        let rig = Rig::plain_with_group_destroy(world.clone(), false, false, false, true).await;
        let epoch = rig.database.session_epoch();
        let group = confirmed_group(&rig).await;
        let hold = world.hold_then("DeleteGroup", fault);
        let receipt = bound(rig.database.destroy(epoch, "Group".into(), group.id.clone())).await.unwrap();
        hold.entered().await;
        assert!(bound(rig.database.read_row(epoch, "Group".into(), group.id.clone())).await.unwrap().is_none());
        hold.release();
        assert!(matches!(bound(rig.database.confirmed(receipt, false)).await, Err(crate::ffi::DbError::Rejected { kept: false, .. })));
        assert!(bound(rig.database.read_row(epoch, "Group".into(), group.id)).await.unwrap().is_some());
        rig.database.close_now();
    }
}

struct Deliveries(tokio::sync::mpsc::UnboundedSender<crate::ffi::tape::StreamDelivery>);

impl crate::ffi::tape::Reader for Deliveries {
    fn delivered(&self, delivery: crate::ffi::tape::StreamDelivery) { let _ = self.0.send(delivery); }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_outcome_arrives_before_a_held_list_and_the_automatic_reread_shows_the_added_member() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let group = confirmed_group(&rig).await;
    rig.world.set_members("JOINED", &["u1", "u2", "u3"]);
    let params = json!({"groupId": group.id, "order": "JOINED"});
    bound(rig.database.refresh(epoch, "Member".into(), Some("group_members".into()), params.to_string())).await.unwrap();
    let query = json!({"model": "Member", "relation": "group_members", "params": params});
    let (sender, mut deliveries) = tokio::sync::mpsc::unbounded_channel();
    let stream = rig.database.subscribe_reading(epoch, crate::ffi::ReadRequest::List { query: crate::ffi::QuerySpec::json(query.to_string()) }, Arc::new(Deliveries(sender)));
    bound(rig.database.loaded(stream)).await.unwrap();
    rig.clock.advance(1_000);
    let old = rig.world.hold_next("GroupMembers");
    let refreshing = { let database = rig.database.clone(); let params = params.clone(); rig.spawn(async move { database.refresh(epoch, "Member".into(), Some("group_members".into()), params.to_string()).await }) };
    old.entered().await;
    rig.world.set_members("JOINED", &["u1", "u2", "u3", "u9"]);
    let mutation = rig.world.hold_next("AddMember");
    let acting = { let database = rig.database.clone(); let id = group.id.clone(); rig.spawn(async move { database.act(epoch, "Group".into(), id, "add_member".into(), "{}".into(), json!({"userIds":["u9"]}).to_string()).await }) };
    mutation.entered().await;
    let receipt = bound(acting).await.unwrap().unwrap();
    mutation.release();
    assert!(bound(rig.database.confirmed(receipt, false)).await.is_ok());
    old.release();
    bound(refreshing).await.unwrap().unwrap();
    rig.clock.advance(1_000);
    let shown = async {
        while let Some(delivery) = crate::test_wait::within(deliveries.recv()).await {
            let rows = match delivery.value {
                crate::ffi::ReadValue::Snapshot { rows, .. } => rows,
                crate::ffi::ReadValue::Delta { edits, .. } => crate::ffi::RowEdit::carried(&edits),
                _ => continue,
            };
            if rows.iter().any(|row| row.id == "u9") { return true; }
        }
        false
    }.await;
    assert!(shown, "the automatic reread did not show u9");
    rig.database.cancel_stream(stream);
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn react_then_undo_keeps_the_other_users_reaction() {
  for plain in [true, false] {
    let rig = if plain { Rig::plain_for_reactions(World::new("server", "A", true)).await } else { Rig::encrypted_for_reactions(false, false, true).await };
    rig.world.seed_reacted_message();
    if !plain { rig.login_ios("A").await; }
    let epoch = rig.database.session_epoch();
    bound(rig.database.refresh(epoch, "Message".into(), Some("thread".into()), json!({"chatId":"c1"}).to_string())).await.unwrap();
    let initial = bound(rig.database.read_row(epoch, "Message".into(), "m1".into())).await.unwrap().unwrap();
    let other = crate::ffi::Cell::Seq { items: vec![crate::ffi::Cell::Seq { items: vec![crate::ffi::Cell::Text { value: "B".into() }, crate::ffi::Cell::Text { value: "u2".into() }] }] };
    assert_eq!(initial.cells[3], other);
    let answer = |reactions: serde_json::Value| json!({"data":{"messageReact":{"__typename":"Message","id":"m1","chatId":"c1","text":"hello","at":1,"reactions":reactions}}});
    let first = rig.world.hold_then("MessageReact", Fault::Answer(answer(json!([{"body":"B","userId":"u2"},{"body":"A","userId":"u1"}]))));
    let second = rig.world.hold_then("MessageReact", Fault::Answer(answer(json!([{"body":"B","userId":"u2"}]))));
    let patch = json!({"reactions":{"$keyed":{"by":"userId","element":{"body":{"$arg":"body"},"userId":{"$arg":"userId"}}}}}).to_string();
    let first_receipt = bound(rig.database.act(epoch, "Message".into(), "m1".into(), "react".into(), patch.clone(), json!({"body":"A","userId":"u1"}).to_string())).await.unwrap();
    first.entered().await;
    let second_receipt = bound(rig.database.act(epoch, "Message".into(), "m1".into(), "react".into(), patch, json!({"body":"","userId":"u1"}).to_string())).await.unwrap();
    let optimistic = bound(rig.database.read_row(epoch, "Message".into(), "m1".into())).await.unwrap().unwrap();
    assert_eq!(optimistic.cells[3], other);
    first.release();
    assert!(bound(rig.database.confirmed(first_receipt, false)).await.is_ok());
    second.entered().await;
    second.release();
    assert!(bound(rig.database.confirmed(second_receipt, false)).await.is_ok());
    let row = bound(rig.database.read_row(epoch, "Message".into(), "m1".into())).await.unwrap().unwrap();
    assert_eq!(row.cells[3], other);
    rig.database.close_now();
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_durable_send_keeps_its_row_when_declared() {
  for retry in [false, true] {
    let rig = Rig::encrypted_with_options(false, true).await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let hold = rig.world.hold_then("SendMessage", Fault::Http(422));
    let receipt = bound(rig.database.send(message(epoch, "held", 2))).await.unwrap();
    let id = receipt.optimistic_value.as_ref().unwrap().id.clone();
    hold.entered().await;
    assert!(bound(rig.database.read_row(epoch, "Message".into(), id.clone())).await.unwrap().is_some());
    hold.release();
    assert!(matches!(bound(rig.database.confirmed(receipt, false)).await, Err(crate::ffi::DbError::Rejected { kept: true, .. })));
    assert!(bound(rig.database.read_row(epoch, "Message".into(), id.clone())).await.unwrap().is_some());
    if retry {
        let retry_receipt = bound(rig.database.retry(epoch, "Message".into(), id.clone(), None, None)).await.unwrap();
        assert!(bound(rig.database.confirmed(retry_receipt, false)).await.is_ok());
    } else {
        bound(rig.database.discard(epoch, "Message".into(), id, None)).await.unwrap();
    }
    let rows = bound(rig.database.read_query(epoch, crate::ffi::QuerySpec::json(r#"{"model":"Message"}"#))).await.unwrap();
    assert_eq!(rows.len(), usize::from(retry));
    rig.database.close_now();
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_later_confirmed_membership_change_survives_an_earlier_refusal() {
  for (plain, first_join) in [(true, false), (true, true), (false, false), (false, true)] {
    let rig = if plain { Rig::plain(World::new("server", "A", true), false).await } else { let rig = Rig::encrypted().await; rig.login_ios("A").await; rig };
    let epoch = rig.database.session_epoch();
    let group = confirmed_group(&rig).await;
    rig.world.set_members("JOINED", &["u1", "u2", "u3", "u4"]);
    let params = json!({"groupId": group.id, "order": "JOINED"});
    bound(rig.database.refresh(epoch, "Member".into(), Some("group_members".into()), params.to_string())).await.unwrap();
    if first_join { remove_member(&rig, &group.id).await; }
    if first_join { rig.world.set_members("JOINED", &["u1", "u2", "u3"]); }
    rig.clock.advance(1_000);
    let old = rig.world.hold_next("GroupMembers");
    let reading = { let database = rig.database.clone(); let params = params.clone(); rig.spawn(async move { database.refresh(epoch, "Member".into(), Some("group_members".into()), params.to_string()).await }) };
    old.entered().await;
    let first = rig.world.hold_then(if first_join { "AddMember" } else { "RemoveMember" }, Fault::Refuse { code: "FORBIDDEN", confirmed: true });
    let second = rig.world.hold_next(if first_join { "RemoveMember" } else { "AddMember" });
    let start = |action: &'static str| { let database = rig.database.clone(); let id = group.id.clone(); rig.spawn(async move { database.act(epoch, "Group".into(), id, action.into(), "{}".into(), json!({"userIds": ["u4"]}).to_string()).await }) };
    let (earlier, later) = if first_join { ("add_member", "remove_member") } else { ("remove_member", "add_member") };
    let joining = start(earlier);
    first.entered().await;
    let joining = bound(joining).await.unwrap().unwrap();
    first.release();
    assert!(matches!(bound(rig.database.confirmed(joining, false)).await, Err(crate::ffi::DbError::Rejected { kept: false, .. })));
    let leaving = start(later);
    second.entered().await;
    second.release();
    let leaving = bound(leaving).await.unwrap().unwrap();
    assert!(bound(rig.database.confirmed(leaving, false)).await.is_ok());
    old.release();
    bound(reading).await.unwrap().unwrap();
    let query = json!({"model": "Member", "relation": "group_members", "params": params}).to_string();
    let ids: Vec<_> = bound(rig.database.read_query(epoch, crate::ffi::QuerySpec::json(query))).await.unwrap().into_iter().map(|row| row.id).collect();
    assert_eq!(ids.contains(&"u4".to_string()), !first_join);
    rig.database.close_now();
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn out_leave_rows_orders() {
    for removing in [false, true] {
        let rig = Rig::encrypted().await;
        rig.login_ios("A").await;
        let epoch = rig.database.session_epoch();
        let group = confirmed_group(&rig).await;
        let orders = [("JOINED", ["u1", "u2", "u3", "u4"]), ("OWNER_FIRST", ["u2", "u1", "u3", "u4"])];
        for (order, members) in orders {
            rig.world.set_members(order, &members);
            let params = json!({"groupId": group.id, "order": order}).to_string();
            bound(rig.database.refresh(epoch, "Member".into(), Some("group_members".into()), params)).await.unwrap();
        }
        if !removing {
            remove_member(&rig, &group.id).await;
        }
        let action = if removing { "remove_member" } else { "add_member" };
        let gate = rig.world.hold_then(if removing { "RemoveMember" } else { "AddMember" }, Fault::Refuse { code: "FORBIDDEN", confirmed: true });
        let acting = { let database = rig.database.clone(); let id = group.id.clone(); rig.spawn(async move { database.act(epoch, "Group".into(), id, action.into(), "{}".into(), json!({"userIds": ["u4"]}).to_string()).await }) };
        gate.entered().await;
        for (order, _) in orders {
            let query = json!({"model": "Member", "relation": "group_members", "params": {"groupId": group.id, "order": order}}).to_string();
            let ids: Vec<_> = bound(rig.database.read_query(epoch, crate::ffi::QuerySpec::json(query))).await.unwrap().into_iter().map(|row| row.id).collect();
            assert_eq!(ids.contains(&"u4".to_string()), !removing, "{action}: before refusal in {order}");
        }
        gate.release();
        let receipt = bound(acting).await.unwrap().unwrap();
        assert!(matches!(bound(rig.database.confirmed(receipt, false)).await, Err(crate::ffi::DbError::Rejected { kept: false, .. })));
        for (order, original) in orders {
            let query = json!({"model": "Member", "relation": "group_members", "params": {"groupId": group.id, "order": order}}).to_string();
            let ids: Vec<_> = bound(rig.database.read_query(epoch, crate::ffi::QuerySpec::json(query))).await.unwrap().into_iter().map(|row| row.id).collect();
            let expected: Vec<_> = original.iter().filter(|id| removing || **id != "u4").map(|id| id.to_string()).collect();
            assert_eq!(ids, expected, "{action}: after refusal in {order}");
        }
        rig.database.close_now();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_orderless_leave_removes_a_later_page_member_and_restores_its_position_on_refusal() {
    use crate::schema::{ActionDeclaration, Coverage, FieldSpec, ModelSpec, PageDirection, RelationSpec, RemoteShape, RootShape, ScopeEffect, ScopeEffectKind};
    use crate::value::ScalarKind;
    let mut model = ModelSpec::new("Record", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    let mut archived = RelationSpec::global("archived");
    archived.remote = Some(crate::schema_fixtures::remote("ArchivePage", RemoteShape::Connection { direction: PageDirection::Forward, coverage: Coverage::Page, max_pages: None, cursor: None }, "5.minutes"));
    let mut other = archived.clone();
    other.name = "other".into();
    model.relations.extend([archived, other]);
    let mut leave = ActionDeclaration::new("unarchive", RootShape::Upsert);
    leave.ignore_response = true;
    leave.mutation = Some("Unarchive".into());
    leave.variables.insert("id".into(), "id".into());
    leave.scope_effects.push(ScopeEffect { kind: ScopeEffectKind::Leave, model: "Record".into(), scope: "archived".into(), rows: "id".into(), with: Default::default(), order_param: None, orders: Vec::new() });
    model.actions.push(leave);
    let operations = json!([
        {"name":"ArchivePage","document":"query ArchivePage($after: String) { archivePage(after: $after) { nodes { id } pageInfo { hasNextPage endCursor } } }"},
        {"name":"Unarchive","document":"mutation Unarchive($id: ID!) { unarchive(id: $id) { id } }"}
    ]);
    let world = World::new("server", "A", true);
    let page = |ids: &[&str], cursor: Option<&str>| {
        let nodes: Vec<_> = ids.iter().map(|id| json!({"id": id})).collect();
        json!({"data":{"archivePage":{"nodes":nodes,"pageInfo":{"hasNextPage":cursor.is_some(),"endCursor":cursor}}}})
    };
    world.answer_with("ArchivePage", page(&["r1", "r2"], Some("first")));
    let success = json!({"data":{"unarchive":{"id":"r3"}}});
    world.answer_with("Unarchive", success.clone());
    let (database, transport) = super::delivery_reactivity_tests::feed_database_over(None, Arc::default(), world.clone(), serde_json::to_string(&vec![model]).unwrap(), operations).await;
    let epoch = database.session_epoch();
    bound(database.refresh(epoch, "Record".into(), Some("archived".into()), "{}".into())).await.unwrap();
    world.answer_with("ArchivePage", page(&["r3", "r4"], None));
    transport.clock.advance(1_000);
    assert!(matches!(bound(database.load_more(epoch, "Record".into(), Some("archived".into()), "{}".into())).await.unwrap(), crate::ffi::LoadMoreResult::Loaded { .. }));
    bound(database.refresh(epoch, "Record".into(), Some("other".into()), "{}".into())).await.unwrap();
    let read = |scope: &'static str| {
        let database = database.clone();
        async move {
            let query = crate::ffi::QuerySpec::json(json!({"model":"Record","relation":scope,"params":{}}).to_string());
            bound(database.read_query(epoch, query)).await.unwrap().into_iter().map(|row| row.id).collect::<Vec<_>>()
        }
    };
    assert_eq!(read("archived").await, ["r1", "r2", "r3", "r4"]);
    for accepted in [false, true] {
        let result = if accepted { Fault::Answer(success.clone()) } else { Fault::Refuse { code: "FORBIDDEN", confirmed: true } };
        let held = world.hold_then("Unarchive", result);
        let receipt = bound(database.act(epoch, "Record".into(), "r3".into(), "unarchive".into(), "{}".into(), "{}".into())).await.unwrap();
        held.entered().await;
        assert_eq!(read("archived").await, ["r1", "r2", "r4"]);
        assert_eq!(read("other").await, ["r3", "r4"]);
        held.release();
        let confirmed = bound(database.confirmed(receipt, false)).await;
        if accepted {
            assert!(confirmed.is_ok(), "{confirmed:?}");
            assert_eq!(read("archived").await, ["r1", "r2", "r4"]);
        } else {
            assert!(matches!(confirmed, Err(crate::ffi::DbError::Rejected { kept: false, .. })));
            assert_eq!(read("archived").await, ["r1", "r2", "r3", "r4"]);
        }
        assert!(bound(database.read_row(epoch, "Record".into(), "r3".into())).await.unwrap().is_some());
        assert_eq!(read("other").await, ["r3", "r4"]);
    }
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn forward_returns_its_optimistic_value_before_the_server_answers() {
    let rig = Rig::encrypted().await;
    rig.world.seed_message("A", "m1", "hello", 1);
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    bound(rig.database.refresh(epoch, "Message".into(), Some("thread".into()), json!({"chatId": "c1"}).to_string())).await.unwrap();
    let source = bound(rig.database.read_row(epoch, "Message".into(), "m1".into())).await.unwrap().unwrap();
    let hold = rig.world.hold_next("MessageForward");
    let mut forward = { let database = rig.database.clone(); rig.spawn(async move { database.act(epoch, "Message".into(), "m1".into(), "forward".into(), "{}".into(), json!({"targetChatId": "c2"}).to_string()).await }) };
    hold.entered().await;
    let result = crate::test_wait::within(&mut forward).await.unwrap().unwrap();
    let optimistic = result.optimistic_value.as_ref().unwrap();
    assert_ne!(optimistic.id, "forwarded-1");
    let written = bound(rig.database.read_row(epoch, "Message".into(), optimistic.id.clone())).await.unwrap().unwrap();
    assert_eq!(result.revision, written.revision);
    let after = bound(rig.database.read_row(epoch, "Message".into(), "m1".into())).await.unwrap().unwrap();
    assert_eq!(source.cells, after.cells);
    hold.release();
    let row = bound(rig.database.confirmed(result, false)).await.unwrap().value.expect("forward did not return its confirmed row");
    assert_eq!(row.id, "forwarded-1");
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_offline_action_and_a_message_are_each_sent_once_after_reconnect() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let group = confirmed_group(&rig).await;
    rig.database.set_online(false).await.unwrap();
    let action = bound(rig.database.act(epoch, "Group".into(), group.id, "add_member".into(), "{}".into(), json!({"userIds": ["u9"]}).to_string())).await.unwrap();
    let receipt = bound(rig.database.send(message(epoch, "offline", 2))).await.unwrap();
    assert!(receipt.optimistic_value.is_some());
    assert_eq!((rig.world.count("SendMessage"), rig.world.count("AddMember")), (0, 0));
    rig.database.set_online(true).await.unwrap();
    assert!(bound(rig.database.confirmed(receipt, false)).await.is_ok());
    assert!(bound(rig.database.confirmed(action, false)).await.is_ok());
    assert_eq!((rig.world.count("SendMessage"), rig.world.count("AddMember")), (1, 1));
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_create_refusal_follows_the_declared_policy() {
    for (fault, keep) in [(Fault::Http(422), false), (Fault::Business, false), (Fault::Http(422), true), (Fault::Business, true)] {
        let world = World::new("server", "A", true);
        let rig = Rig::plain_with_create_policy(world.clone(), false, keep).await;
        world.fail_next("CreateGroup", fault);
        let epoch = rig.database.session_epoch();
        let (values, args) = group("friends");
        let receipt = bound(rig.database.create(epoch, "Group".into(), values, args)).await.unwrap();
        assert!(matches!(bound(rig.database.confirmed(receipt, false)).await, Err(crate::ffi::DbError::Rejected { kept, .. }) if kept == keep));
        assert_eq!(world.log().iter().filter(|entry| entry.operation == "CreateGroup").count(), 1);
        let rows = bound(rig.database.read_query(epoch, crate::ffi::QuerySpec::json(r#"{"model":"Group"}"#))).await.unwrap();
        assert_eq!(rows.len(), usize::from(keep), "the retained rows disagree with the declared policy");
        rig.database.close_now();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_acknowledged_membership_change_survives_an_older_list_answer() {
    for (removing, answer_first, page) in [(false, false, false), (false, true, false), (true, false, false), (true, true, false), (false, false, true), (false, true, true), (true, false, true), (true, true, true)] {
        let rig = Rig::encrypted_with_member_page(page).await;
        rig.login_ios("A").await;
        let epoch = rig.database.session_epoch();
        let created = confirmed_group(&rig).await;
        rig.world.set_members("JOINED", &["u1", "u2", "u3", "u4"]);
        let params = json!({"groupId": created.id, "order": "JOINED"}).to_string();
        let query = json!({"model": "Member", "relation": "group_members", "params": {"groupId": created.id, "order": "JOINED"}}).to_string();
        bound(rig.database.refresh(epoch, "Member".into(), Some("group_members".into()), params.clone())).await.unwrap();
        if !removing {
            remove_member(&rig, &created.id).await;
            rig.world.set_members("JOINED", &["u1", "u2", "u3"]);
        }
        rig.clock.advance(1_000);
        let held = rig.world.hold_next("GroupMembers");
        let reading = { let database = rig.database.clone(); let params = params.clone(); rig.spawn(async move { database.refresh(epoch, "Member".into(), Some("group_members".into()), params).await }) };
        held.entered().await;
        let action = if removing { "remove_member" } else { "add_member" };
        let mutation = rig.world.hold_next(if removing { "RemoveMember" } else { "AddMember" });
        let acting = { let database = rig.database.clone(); let id = created.id.clone(); rig.spawn(async move { database.act(epoch, "Group".into(), id, action.into(), "{}".into(), json!({"userIds": ["u4"]}).to_string()).await }) };
        mutation.entered().await;
        let receipt = bound(acting).await.unwrap().unwrap();
        if answer_first { mutation.release(); }
        if answer_first { bound(rig.database.confirmed(receipt.clone(), false)).await.unwrap(); }
        held.release();
        bound(reading).await.unwrap().unwrap();
        let ids: Vec<_> = bound(rig.database.read_query(epoch, crate::ffi::QuerySpec::json(query))).await.unwrap().into_iter().map(|row| row.id).collect();
        assert_eq!(ids.contains(&"u4".to_string()), !removing, "{action}: an older read changed confirmed membership");
        if !answer_first { mutation.release(); assert!(bound(rig.database.confirmed(receipt, false)).await.is_ok()); }
        rig.database.close_now();
    }
}

/// A member whose row is not cached is skipped by the optimistic join: the call reaches the server and ends with the answer, never with a missing-row error.
#[tokio::test(flavor = "multi_thread")]
async fn out_join_rows_orders() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let created = confirmed_group(&rig).await;
    seed_members(&rig, &created.id).await;
    let result = bound(rig.database.act(epoch, "Group".into(), created.id.clone(), "add_member".into(), "{}".into(), json!({"userIds": ["u4", "u9"]}).to_string())).await;
    assert!(result.is_ok(), "the call failed: {:?}", result.as_ref().err());
    rig.settle().await;
    assert_eq!(rig.world.count("AddMember"), 1, "the add did not reach the server");
    assert_eq!((member_list(&rig, &created.id, "JOINED"), member_list(&rig, &created.id, "OWNER_FIRST")), (strings(&["u1", "u2", "u3", "u4"]), strings(&["u2", "u1", "u3", "u4"])), "the cached row joined, the missing one did not");
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_read_between_its_confirming_commit_and_the_announcement_is_delivered() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    rig.database.set_online(false).await.unwrap();
    let receipt = bound(rig.database.send(message(epoch, "second", 2))).await.unwrap();
    let shared = rig.database.db.clone();
    let (in_window, read_done) = (Arc::new(crate::test_wait::Flag::default()), Arc::new(crate::test_wait::Flag::default()));
    let (probe_window, probe_done) = (in_window.clone(), read_done.clone());
    *shared.after_commit.lock().unwrap() = Some(Box::new(move |result| {
        if result.replaced.is_empty() { return; }
        probe_window.set();
        probe_done.wait_blocking("the read of the command never came");
    }));
    rig.database.set_online(true).await.unwrap();
    in_window.wait("the confirming commit is visible and not announced").await;
    let reading = {
        let (database, receipt, done) = (rig.database.clone(), receipt.clone(), read_done.clone());
        tokio::spawn(async move {
            done.set();
            database.confirmed(receipt, false).await
        })
    };
    assert!(matches!(bound(reading).await.unwrap().unwrap().value, Some(row) if row.id == "m1"));
    *shared.after_commit.lock().unwrap() = None;
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_id_that_replaces_a_temporary_row_of_a_held_list_arrives_as_a_replaced_pair() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let epoch = rig.database.session_epoch();
    let (sender, mut deliveries) = tokio::sync::mpsc::unbounded_channel();
    let stream = rig.database.subscribe_reading(epoch, crate::ffi::ReadRequest::List { query: crate::ffi::QuerySpec::json(r#"{"model":"Group"}"#) }, Arc::new(Deliveries(sender)));
    bound(rig.database.loaded(stream)).await.unwrap();
    let hold = rig.world.hold_next("CreateGroup");
    let (values, args) = group("friends");
    let receipt = bound(rig.database.create(epoch, "Group".into(), values, args)).await.unwrap();
    hold.entered().await;
    hold.release();
    assert!(bound(rig.database.confirmed(receipt, false)).await.is_ok());
    let edits = loop {
        let delivery = crate::test_wait::within_secs(20, deliveries.recv()).await.expect("a delta that swaps the temporary id");
        if let crate::ffi::ReadValue::Delta { edits, .. } = delivery.value {
            if edits.iter().any(|edit| matches!(edit, crate::ffi::RowEdit::Rewrite { temporary: Some(_), .. })) { break edits; }
        }
    };
    assert!(matches!(edits.as_slice(), [crate::ffi::RowEdit::Rewrite { index: 0, row, temporary: Some(temporary) }] if temporary.starts_with("temp") && !row.id.starts_with("temp")), "the temporary row is rewritten in place by the confirmed row, the edit names the temporary id: {edits:?}");
    rig.database.cancel_stream(stream);
    rig.database.close_now();
}
