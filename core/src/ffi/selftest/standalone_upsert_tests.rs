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
async fn a_late_read_keeps_the_written_fields(seeded: bool) {
    let mut model = viewer_model();
    model.fields.push(FieldSpec::scalar("name", ScalarKind::Str));
    let mut specs = viewer_load(&model.key.to_string());
    let mut register = specs[0].clone();
    register["name"] = json!("ViewerRegister");
    register["lands"][0]["root"] = json!("viewerRegister.viewer");
    specs.as_array_mut().unwrap().push(register);
    let rig = Rig::signed_with_operations(World::new("server", "A", true), false, |models| models.as_array_mut().unwrap().push(serde_json::to_value(model).unwrap()), specs).await;
    let mut operations: Vec<Value> = serde_json::from_str(&super::rig_models::plain_operations()).unwrap();
    operations.push(json!({"name": "ViewerLoad", "document": "query ViewerLoad { viewerLoad { viewer { id registered name } } }"}));
    operations.push(json!({"name": "ViewerRegister", "document": "mutation ViewerRegister { viewerRegister { viewer { id registered } } }"}));
    bound(rig.database.register_operations(serde_json::to_string(&operations).unwrap())).await.unwrap();
    rig.world.answer_with("ViewerLoad", json!({"data": {"viewerLoad": {"viewer": {"__typename": "Viewer", "id": "v1", "registered": false, "name": "Ada"}}}}));
    rig.world.answer_with("ViewerRegister", json!({"data": {"viewerRegister": {"viewer": {"__typename": "Viewer", "id": "v1", "registered": true}}}}));
    let epoch = rig.database.session_epoch();
    let stored = || {
        let row = rig.database.peek_row_now(epoch, "Viewer".into(), "v1".into()).unwrap();
        row.map(|row| (super::flow_fixtures::cell(&rig, "Viewer", &row, "registered"), super::flow_fixtures::cell(&rig, "Viewer", &row, "name")))
    };
    let flag = |value| crate::ffi::wire::Cell::Bool { value };
    let name = || super::flow_fixtures::text("Ada");
    if seeded {
        bound(rig.database.call(epoch, "ViewerLoad".into(), "{}".into())).await.unwrap();
        assert_eq!(stored(), Some((flag(false), name())), "the complete row is seeded");
    }
    let gate = rig.world.hold_next("ViewerLoad");
    let release = Release(gate.clone());
    let database = rig.database.clone();
    let held = tokio::spawn(async move { database.call(epoch, "ViewerLoad".into(), "{}".into()).await });
    gate.entered().await;
    bound(rig.database.call(epoch, "ViewerRegister".into(), "{}".into())).await.expect("the write succeeds while the read is held");
    let before = seeded.then(|| (flag(true), name()));
    assert_eq!(stored(), before, "no incomplete row is published before the read lands");
    drop(release);
    let older: Value = serde_json::from_str(&bound(held).await.unwrap().unwrap()).unwrap();
    assert_eq!(older["viewer"]["registered"], json!(false), "the older call gives its own typed answer: {older}");
    assert_eq!(stored(), Some((flag(true), name())), "the landing of the older read keeps the written field");
    bound(rig.database.call(epoch, "ViewerLoad".into(), "{}".into())).await.unwrap();
    assert_eq!(stored(), Some((flag(false), name())), "a read started after the write replaces the field");
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn late_read_seeded() { a_late_read_keeps_the_written_fields(true).await }

#[tokio::test(flavor = "multi_thread")]
async fn late_read_absent() { a_late_read_keeps_the_written_fields(false).await }
