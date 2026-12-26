use crate::ffi::{Cell, Config, OpenDatabase, OpenOptions, OpenPorts};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::ScalarKind;

#[tokio::test(flavor = "multi_thread")]
async fn adding_a_nullable_field_preserves_an_accepted_local_row() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.sqlite");
        let owner = OpenDatabase::new();
        let open = |fields| {
            let mut model = ModelSpec::new("Note", fields);
            model.storage = Storage::Local;
            model.partition = Some(Partition::Device);
            let schema = serde_json::json!({"models": [model]}).to_string();
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, schema, OpenOptions::default(), OpenPorts::default(), None)
        };
        let mut fields = vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)];
        let source = open(fields.clone()).await.unwrap();
        let row = source.create(source.session_epoch(), "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.unwrap();
        let id = row.optimistic_value.unwrap().id;
        let before = source.read_row(source.session_epoch(), "Note".into(), id.clone()).await.unwrap().unwrap();
        assert_eq!(before.cells, [Cell::Text { value: "kept".into() }]);
        source.close_database().await.unwrap();
        let reopened = open(fields.clone()).await.unwrap();
        assert_eq!(reopened.read_row(reopened.session_epoch(), "Note".into(), id.clone()).await.unwrap().unwrap().cells, before.cells);
        reopened.close_database().await.unwrap();
        fields.push(FieldSpec::scalar("subtitle", ScalarKind::Str).nullable());
        let target = open(fields.clone()).await.unwrap();
        let stored = target.read_row(target.session_epoch(), "Note".into(), id.clone()).await.unwrap();
        assert_eq!(stored.expect("accepted local row lost during schema upgrade").cells, [Cell::Text { value: "kept".into() }, Cell::Null]);
        let added = target.create(target.session_epoch(), "Note".into(), r#"{"text":"second","subtitle":"new"}"#.into(), "{}".into()).await.unwrap();
        let added_id = added.optimistic_value.unwrap().id;
        target.close_database().await.unwrap();
        let check = open(fields).await.unwrap();
        let saved = check.read_row(check.session_epoch(), "Note".into(), added_id).await.unwrap().unwrap();
        let kept = check.read_row(check.session_epoch(), "Note".into(), id).await.unwrap().unwrap();
        check.close_database().await.unwrap();
        assert_eq!(saved.cells, [Cell::Text { value: "second".into() }, Cell::Text { value: "new".into() }]);
        assert_eq!(kept.cells, [Cell::Text { value: "kept".into() }, Cell::Null]);
    }).await;
}
