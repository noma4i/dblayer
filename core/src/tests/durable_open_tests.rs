use std::sync::Arc;

use crate::ffi::{Cell, Config, ConfigCode, Database, DbError, OpenDatabase, OpenOptions, OpenPorts};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::value::ScalarKind;

async fn refusal_failure(opened: Result<Arc<Database>, DbError>, case: &str) -> Option<String> {
    match opened {
        Err(DbError::Config { code: ConfigCode::InvalidRequest, .. }) => None,
        Err(error) => Some(format!("{case}: expected Config(InvalidRequest), got {error:?}")),
        Ok(database) => {
            database.close_database().await.unwrap();
            Some(format!("{case}: accepted a durable local model without a disk path"))
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pathless_open_refuses_a_durable_local_model() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let disk = |name: &str| Some(directory.path().join(name).to_str().unwrap().to_owned());
        let owner = OpenDatabase::new();
        let model = |name: &str, storage| {
            let fields = vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)];
            let mut model = ModelSpec::new(name, fields);
            model.storage = storage;
            model
        };
        let schema = |models: Vec<ModelSpec>| serde_json::json!({"models": models}).to_string();
        let open = |path, models| owner.open(Config { path }, models, OpenOptions::default(), OpenPorts::default(), None);
        let local = schema(vec![model("Note", Storage::Local)]);
        let mixed = schema(vec![model("Draft", Storage::Memory), model("Note", Storage::Local), model("Preview", Storage::Memory)]);

        let first = refusal_failure(open(None, local.clone()).await, "first open of a fresh owner").await;

        let control = open(disk("notes.sqlite"), local.clone()).await.expect("the local schema must open on disk");
        control.create(control.session_epoch(), "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.unwrap();
        control.close_database().await.unwrap();
        let closed = refusal_failure(open(None, local).await, "after a successful close").await;

        let both = open(disk("mixed.sqlite"), mixed.clone()).await.expect("the mixed schema must open on disk");
        both.close_database().await.unwrap();
        let between = refusal_failure(open(None, mixed).await, "local model between two memory models").await;

        let volatile = open(None, schema(vec![model("Draft", Storage::Memory)])).await.expect("the same opener must accept a memory-only model without a path");
        let row = volatile.create(volatile.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.unwrap();
        let id = row.optimistic_value.expect("memory create returned no row").id;
        let stored = volatile.read_row(volatile.session_epoch(), "Draft".into(), id.clone()).await.unwrap();
        volatile.close_database().await.unwrap();
        let stored = stored.expect("pathless memory write is not readable");
        assert_eq!((stored.id, stored.cells), (id, vec![Cell::Text { value: "held".into() }]));

        let failures: Vec<String> = [first, closed, between].into_iter().flatten().collect();
        assert!(failures.is_empty(), "pathless refusals:\n{}", failures.join("\n"));
    }).await;
}
