use crate::ffi::{Cell, Config, ConfigCode, DbError, OpenDatabase, OpenOptions, OpenPorts};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::value::ScalarKind;

#[tokio::test(flavor = "multi_thread")]
async fn unmapped_local_type_change_refuses_open_and_preserves_original_row() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.sqlite");
        let control_path = directory.path().join("control.sqlite");
        let owner = OpenDatabase::new();
        let schema = |kind| {
            let fields = vec![
                FieldSpec::scalar("id", ScalarKind::Id),
                FieldSpec::scalar("text", kind),
            ];
            let mut model = ModelSpec::new("Note", fields);
            model.storage = Storage::Local;
            serde_json::json!({"models": [model]}).to_string()
        };
        let open = |path: &std::path::Path, models| {
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, models, OpenOptions::default(), OpenPorts::default(), None)
        };
        let original = schema(ScalarKind::Str);
        let target = schema(ScalarKind::Int);

        let control = open(&control_path, target.clone()).await.unwrap();
        control.close_database().await.unwrap();

        let source = open(&path, original.clone()).await.unwrap();
        let created = source.create(
            source.session_epoch(),
            "Note".into(),
            r#"{"text":"42"}"#.into(),
            "{}".into(),
        ).await.unwrap();
        let id = created.optimistic_value.unwrap().id;
        source.close_database().await.unwrap();

        let reopened = open(&path, original.clone()).await.unwrap();
        let before = reopened.read_row(
            reopened.session_epoch(), "Note".into(), id.clone(),
        ).await.unwrap().unwrap();
        assert_eq!(before.id, id);
        assert_eq!(before.cells, [Cell::Text { value: "42".into() }]);
        reopened.close_database().await.unwrap();

        match open(&path, target).await {
            Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => {}
            Err(error) => panic!("expected Config(InvalidFormat), got {error:?}"),
            Ok(database) => {
                database.close_database().await.unwrap();
                panic!("accepted an unmapped local scalar type change");
            }
        }

        let recovered = open(&path, original).await.unwrap();
        let after = recovered.read_row(
            recovered.session_epoch(), "Note".into(), id.clone(),
        ).await.unwrap().expect("refused upgrade lost the original row");
        assert_eq!(after.id, before.id);
        assert_eq!(after.cells, before.cells);
        assert_eq!(after.revision, before.revision);
        recovered.close_database().await.unwrap();
    }).await;
}
