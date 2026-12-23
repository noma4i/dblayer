//! D-485 M84: a standalone operation with `upsert Model, from:` lands the rows of its answer before the call answers.

use std::sync::Arc;

use serde_json::{json, Value};

use super::rig_tests::{bound, Gate, Rig, World};
use crate::schema::{FieldSpec, ModelSpec};
use crate::value::ScalarKind;

fn viewer_model() -> ModelSpec {
    ModelSpec::new("Viewer", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("registered", ScalarKind::Bool).nullable().optional()])
}

fn viewer_load(model_key: &str) -> Value {
    let mut viewer = FieldSpec::object("viewer");
    viewer.nullable = true;
    viewer.app_type = Some("ViewerLoadResultViewer".into());
    viewer.fields = vec![FieldSpec::scalar("id", ScalarKind::Id).nullable(), FieldSpec::scalar("registered", ScalarKind::Bool).nullable()];
    let mut returns = FieldSpec::object("viewer_load");
    returns.app_type = Some("ViewerLoadResult".into());
    returns.fields = vec![viewer];
    json!([{"name": "ViewerLoad", "returns": returns, "lands": [{"model": model_key, "root": "viewerLoad.viewer"}]}])
}

/// D-485 M84: the call answers after the landing batch: the row of the answer is in the database the moment the call returns, and the call still gives the typed answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_standalone_operation_lands_its_answer_rows() {
    let key = viewer_model().key.to_string();
    let rig = Rig::signed_with_operations(World::new("server", "A", true), false, |models| models.as_array_mut().unwrap().push(serde_json::to_value(viewer_model()).unwrap()), viewer_load(&key)).await;
    let mut operations: Vec<Value> = serde_json::from_str(&super::rig_models::plain_operations()).unwrap();
    operations.push(json!({"name": "ViewerLoad", "document": "query ViewerLoad { viewerLoad { viewer { id registered } } }"}));
    bound(rig.database.register_operations(serde_json::to_string(&operations).unwrap())).await.unwrap();
    rig.world.answer_with("ViewerLoad", json!({"data": {"viewerLoad": {"viewer": {"__typename": "Viewer", "id": "v1", "registered": true}}}}));
    let epoch = rig.database.session_epoch();
    let answer = bound(rig.database.call(epoch, "ViewerLoad".into(), "{}".into())).await.unwrap();
    let row = rig.database.peek_row_now(epoch, "Viewer".into(), "v1".into()).unwrap();
    let registered = row.as_ref().map(|row| super::flow_fixtures::cell(&rig, "Viewer", row, "registered"));
    assert_eq!(registered, Some(crate::ffi::wire::Cell::Bool { value: true }), "the answer row is landed before the call returns");
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["viewer"]["registered"], json!(true), "the call still gives the typed answer: {answer}");
    rig.database.close_now();
}

/// Frees the held read when the scenario ends, a failed check included.
struct Release(Arc<Gate>);

impl Drop for Release {
    fn drop(&mut self) { self.0.release() }
}

/// O03a P-DATA-112: a read that started before a successful write lands after it and keeps the fields of the write, also for a row that only the read completes.
/// P-DATA-82: `held_revision` is the `server_revision` the late read answers, the write carries 1: a newer read wins, the same keeps the write, a lower one drops the whole read.
async fn a_late_read_keeps_the_written_fields(seeded: bool, held_revision: Option<i64>) {
    let versioned = held_revision.is_some();
    let mut model = viewer_model();
    model.fields.push(FieldSpec::scalar("name", ScalarKind::Str));
    if versioned {
        model.fields.push(FieldSpec::scalar("serverRevision", ScalarKind::Int));
        model.server_revision = Some("serverRevision".into());
    }
    let mut specs = viewer_load(&model.key.to_string());
    if versioned {
        let answered = serde_json::to_value(FieldSpec::scalar("serverRevision", ScalarKind::Int).nullable()).unwrap();
        specs[0]["returns"]["fields"][0]["fields"].as_array_mut().unwrap().push(answered);
    }
    let mut register = specs[0].clone();
    register["name"] = json!("ViewerRegister");
    register["lands"][0]["root"] = json!("viewerRegister.viewer");
    specs.as_array_mut().unwrap().push(register);
    let rig = Rig::signed_with_operations(World::new("server", "A", true), false, |models| models.as_array_mut().unwrap().push(serde_json::to_value(model).unwrap()), specs).await;
    let mut operations: Vec<Value> = serde_json::from_str(&super::rig_models::plain_operations()).unwrap();
    let selected = if versioned { " serverRevision" } else { "" };
    operations.push(json!({"name": "ViewerLoad", "document": format!("query ViewerLoad {{ viewerLoad {{ viewer {{ id registered name{selected} }} }} }}")}));
    operations.push(json!({"name": "ViewerRegister", "document": format!("mutation ViewerRegister {{ viewerRegister {{ viewer {{ id registered{selected} }} }} }}")}));
    bound(rig.database.register_operations(serde_json::to_string(&operations).unwrap())).await.unwrap();
    let answer = |operation: &str, root: &str, registered: bool, name: Option<&str>, revision: Option<i64>| {
        let mut viewer = json!({"__typename": "Viewer", "id": "v1", "registered": registered});
        if let Some(name) = name { viewer["name"] = json!(name); }
        if let Some(revision) = revision { viewer["serverRevision"] = json!(revision); }
        rig.world.answer_with(operation, json!({"data": {root: {"viewer": viewer}}}));
    };
    let written_revision = versioned.then_some(1);
    let held_name = if versioned { "Grace" } else { "Ada" };
    answer("ViewerLoad", "viewerLoad", false, Some("Ada"), written_revision);
    answer("ViewerRegister", "viewerRegister", true, None, written_revision);
    let epoch = rig.database.session_epoch();
    let stored = || {
        let row = rig.database.peek_row_now(epoch, "Viewer".into(), "v1".into()).unwrap();
        row.map(|row| {
            let cell = |field| super::flow_fixtures::cell(&rig, "Viewer", &row, field);
            (cell("registered"), cell("name"), versioned.then(|| cell("serverRevision")))
        })
    };
    let state = |registered, name: &str, revision: Option<i64>| Some((crate::ffi::wire::Cell::Bool { value: registered }, super::flow_fixtures::text(name), revision.map(super::flow_fixtures::int)));
    if seeded {
        bound(rig.database.call(epoch, "ViewerLoad".into(), "{}".into())).await.unwrap();
        assert_eq!(stored(), state(false, "Ada", written_revision), "the complete row is seeded");
    }
    answer("ViewerLoad", "viewerLoad", false, Some(held_name), held_revision);
    let gate = rig.world.hold_next("ViewerLoad");
    let release = Release(gate.clone());
    let database = rig.database.clone();
    let held = tokio::spawn(async move { database.call(epoch, "ViewerLoad".into(), "{}".into()).await });
    gate.entered().await;
    bound(rig.database.call(epoch, "ViewerRegister".into(), "{}".into())).await.expect("the write succeeds while the read is held");
    let written = if seeded { state(true, "Ada", written_revision) } else { None };
    assert_eq!(stored(), written, "no incomplete row is published before the read lands");
    drop(release);
    let older: Value = serde_json::from_str(&bound(held).await.unwrap().unwrap()).unwrap();
    assert_eq!(older["viewer"]["registered"], json!(false), "the older call gives its own typed answer: {older}");
    assert_eq!(older["viewer"]["serverRevision"], json!(held_revision), "the older call gives its own typed answer: {older}");
    let dropped = held_revision < written_revision;
    let landed = if dropped {
        state(true, "Ada", written_revision)
    } else if held_revision > written_revision {
        state(false, held_name, held_revision)
    } else {
        state(true, held_name, written_revision)
    };
    assert_eq!(stored(), landed, "the older read keeps the written field unless its revision is newer, and a lower revision drops it whole");
    bound(rig.database.call(epoch, "ViewerLoad".into(), "{}".into())).await.unwrap();
    let replaced = if dropped { landed } else { state(false, held_name, held_revision) };
    assert_eq!(stored(), replaced, "a read started after the write replaces the field unless its revision is lower");
    rig.database.close_now();
}

/// P-DATA-82: an answer without the number of a revisioned model leaves an absent row absent and a stored row unchanged, whether the document or the reply omits it.
#[tokio::test(flavor = "multi_thread")]
async fn missing_server_revision_preserves_the_row() {
    let mut model = viewer_model();
    model.fields.push(FieldSpec::scalar("serverRevision", ScalarKind::Int));
    model.server_revision = Some("serverRevision".into());
    let mut specs = viewer_load(&model.key.to_string());
    let answered = serde_json::to_value(FieldSpec::scalar("serverRevision", ScalarKind::Int).nullable()).unwrap();
    specs[0]["returns"]["fields"][0]["fields"].as_array_mut().unwrap().push(answered);
    let mut old = specs[0].clone();
    old["name"] = json!("ViewerLoadOld");
    specs.as_array_mut().unwrap().push(old);
    let rig = Rig::signed_with_operations(World::new("server", "A", true), false, |models| models.as_array_mut().unwrap().push(serde_json::to_value(model).unwrap()), specs).await;
    let mut operations: Vec<Value> = serde_json::from_str(&super::rig_models::plain_operations()).unwrap();
    operations.push(json!({"name": "ViewerLoad", "document": "query ViewerLoad { viewerLoad { viewer { id registered serverRevision } } }"}));
    operations.push(json!({"name": "ViewerLoadOld", "document": "query ViewerLoadOld { viewerLoad { viewer { id registered } } }"}));
    bound(rig.database.register_operations(serde_json::to_string(&operations).unwrap())).await.unwrap();
    let answer = |operation: &str, id: &str, registered: bool, revision: Option<i64>| {
        let mut viewer = json!({"__typename": "Viewer", "id": id, "registered": registered});
        if let Some(revision) = revision { viewer["serverRevision"] = json!(revision); }
        rig.world.answer_with(operation, json!({"data": {"viewerLoad": {"viewer": viewer}}}));
    };
    let epoch = rig.database.session_epoch();
    let stored = |id: &str| {
        let row = rig.database.peek_row_now(epoch, "Viewer".into(), id.into()).unwrap();
        row.map(|row| {
            let cell = |field| super::flow_fixtures::cell(&rig, "Viewer", &row, field);
            (cell("registered"), cell("serverRevision"))
        })
    };
    let state = |registered| Some((crate::ffi::wire::Cell::Bool { value: registered }, super::flow_fixtures::int(3)));
    let mut seen = Vec::new();
    for (operation, unknown, known) in [("ViewerLoadOld", "v1", "v2"), ("ViewerLoad", "v3", "v4")] {
        answer(operation, unknown, false, None);
        let unknown_answered = bound(rig.database.call(epoch, operation.into(), "{}".into())).await.is_ok();
        let unknown_row = stored(unknown);
        answer("ViewerLoad", known, true, Some(3));
        bound(rig.database.call(epoch, "ViewerLoad".into(), "{}".into())).await.unwrap();
        assert_eq!(stored(known), state(true), "precondition: the row is stored with revision 3");
        answer(operation, known, false, None);
        let known_answered = bound(rig.database.call(epoch, operation.into(), "{}".into())).await.is_ok();
        let known_row = stored(known);
        answer("ViewerLoad", known, false, Some(3));
        bound(rig.database.call(epoch, "ViewerLoad".into(), "{}".into())).await.unwrap();
        seen.push((operation, unknown_answered, unknown_row, known_answered, known_row, stored(known)));
    }
    let expected = ["ViewerLoadOld", "ViewerLoad"].map(|operation| (operation, true, None, true, state(true), state(false)));
    rig.database.close_now();
    assert_eq!(seen, expected, "(document, call ok, absent row, call ok, stored row, row after an equal revision)");
}

#[tokio::test(flavor = "multi_thread")]
async fn late_read_seeded() { a_late_read_keeps_the_written_fields(true, None).await }

#[tokio::test(flavor = "multi_thread")]
async fn late_read_absent() { a_late_read_keeps_the_written_fields(false, None).await }

#[tokio::test(flavor = "multi_thread")]
async fn late_read_newer_revision_seeded() { a_late_read_keeps_the_written_fields(true, Some(2)).await }

#[tokio::test(flavor = "multi_thread")]
async fn late_read_newer_revision_absent() { a_late_read_keeps_the_written_fields(false, Some(2)).await }

#[tokio::test(flavor = "multi_thread")]
async fn late_read_same_revision_seeded() { a_late_read_keeps_the_written_fields(true, Some(1)).await }

#[tokio::test(flavor = "multi_thread")]
async fn late_read_same_revision_absent() { a_late_read_keeps_the_written_fields(false, Some(1)).await }

#[tokio::test(flavor = "multi_thread")]
async fn late_read_lower_revision_seeded() { a_late_read_keeps_the_written_fields(true, Some(0)).await }

/// P-DATA-125: a write whose caller left stays issued; a read of the same model started before it settles goes to the server only after it and answers the written value.
/// `expired`: a waiting read first runs out its deadline, the write attempt runs out with it and the same pair goes again. Else a waiting read is cancelled and the clock stands.
async fn a_read_waits_for_an_abandoned_write(expired: bool) {
    let model = viewer_model();
    let mut specs = viewer_load(&model.key.to_string());
    let mut register = specs[0].clone();
    register["name"] = json!("ViewerRegister");
    register["lands"][0]["root"] = json!("viewerRegister.viewer");
    specs.as_array_mut().unwrap().push(register);
    let rig = Rig::signed_with_operations(World::new("server", "A", true), false, |models| models.as_array_mut().unwrap().push(serde_json::to_value(model).unwrap()), specs).await;
    let mut operations: Vec<Value> = serde_json::from_str(&super::rig_models::plain_operations()).unwrap();
    operations.push(json!({"name": "ViewerLoad", "document": "query ViewerLoad { viewerLoad { viewer { id registered } } }"}));
    operations.push(json!({"name": "ViewerRegister", "document": "mutation ViewerRegister { viewerRegister { viewer { id registered } } }"}));
    bound(rig.database.register_operations(serde_json::to_string(&operations).unwrap())).await.unwrap();
    let answer = |operation: &str, root: &str, registered: bool| {
        rig.world.answer_with(operation, json!({"data": {root: {"viewer": {"__typename": "Viewer", "id": "v1", "registered": registered}}}}));
    };
    answer("ViewerLoad", "viewerLoad", false);
    answer("ViewerRegister", "viewerRegister", true);
    let sent = |operation: &str| rig.world.log().iter().filter(|entry| entry.operation == operation).count();
    let epoch = rig.database.session_epoch();
    let gate = rig.world.hold_next("ViewerRegister");
    let release = Release(gate.clone());
    let database = rig.database.clone();
    let write = tokio::spawn(async move { database.call(epoch, "ViewerRegister".into(), "{}".into()).await });
    gate.entered().await;
    write.abort();
    assert!(bound(write).await.unwrap_err().is_cancelled(), "precondition: the caller of the write left");
    let database = rig.database.clone();
    let left = rig.spawn(async move { database.call(epoch, "ViewerLoad".into(), "{}".into()).await });
    bound(crate::ffi::owners_drained(&rig.database)).await.unwrap();
    if expired {
        rig.clock.advance(30_000);
        let left = bound(left).await.unwrap();
        assert!(matches!(left, Err(crate::ffi::DbError::Network { .. })), "a read that waits out its deadline answers Network: {left:?}");
        bound(crate::ffi::owners_drained(&rig.database)).await.unwrap();
    } else {
        left.abort();
        assert!(bound(left).await.unwrap_err().is_cancelled(), "precondition: the caller of the waiting read left");
    }
    let database = rig.database.clone();
    let read = rig.spawn(async move { database.call(epoch, "ViewerLoad".into(), "{}".into()).await });
    bound(crate::ffi::owners_drained(&rig.database)).await.unwrap();
    let profiles = sent("MyProfile");
    bound(rig.database.refresh(epoch, "User".into(), Some("profile".into()), "{}".into())).await.expect("precondition: an unrelated read goes through while the write is held");
    assert_eq!(sent("MyProfile"), profiles + 1, "precondition: the unrelated read reached the server");
    let sent_before_settle = sent("ViewerLoad");
    answer("ViewerLoad", "viewerLoad", true);
    drop(release);
    // The first repeat of the expired attempt waits for its Backoff: 1 s with jitter.
    if expired { rig.clock.advance(2_000); }
    let read: Value = serde_json::from_str(&bound(read).await.unwrap().unwrap()).unwrap();
    rig.settle().await;
    let seen = (sent_before_settle, read["viewer"]["registered"].clone(), sent("ViewerRegister"), sent("ViewerLoad"));
    let pairs: Vec<_> = rig.world.log().into_iter().filter(|entry| entry.operation == "ViewerRegister").map(|entry| (entry.sequence, entry.request_id)).collect();
    rig.database.close_now();
    let writes = if expired { 2 } else { 1 };
    assert_eq!(seen, (0, json!(true), writes, 1), "(reads sent while the write was held, answer of the read, writes sent, reads sent)");
    assert!(pairs.iter().all(|pair| *pair == pairs[0] && pair.0.is_some() && pair.1.as_ref().is_some_and(|id| !id.is_empty())), "each write attempt goes with the same pair: {pairs:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelled_write_before_overlapping_read() { a_read_waits_for_an_abandoned_write(false).await }

#[tokio::test(flavor = "multi_thread")]
async fn expired_read_before_overlapping_read() { a_read_waits_for_an_abandoned_write(true).await }
