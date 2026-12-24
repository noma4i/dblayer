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

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn foreign_file_refuses_open_and_preserves_bytes_and_attachments() {
    use std::os::unix::fs::MetadataExt;
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let alone = directory.path().join("alone.sqlite");
        let export = directory.path().join("export.sqlite");
        let foreign = "id,text\n1,selected by mistake\n".repeat(64);
        let identity = |path: &std::path::Path| std::fs::metadata(path).map(|found| (found.dev(), found.ino()));
        let kept = [
            (alone.clone(), foreign.as_str()),
            (export.clone(), foreign.as_str()),
            (directory.path().join("photo.jpg"), "neighbor photo"),
            (directory.path().join("export.sqlite.files/keepsake"), "planted content"),
            (directory.path().join("export.sqlite.files/prepared/draft"), "planted draft"),
            (directory.path().join("export.sqlite.files/transfers/upload"), "planted copy"),
        ].map(|(path, content)| {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, content).unwrap();
            let original = identity(&path).unwrap();
            (path, content, original)
        });
        let damaged = |stage: &str| {
            let mut report = Vec::new();
            if directory.path().join("alone.sqlite.files").exists() {
                report.push(format!("{stage}: alone.sqlite: attachment tree created"));
            }
            for (path, content, original) in &kept {
                let name = path.strip_prefix(directory.path()).unwrap().display();
                let (expected, found) = (content.as_bytes(), std::fs::read(path));
                let state = match &found {
                    Ok(found) if found == expected && identity(path).ok() == Some(*original) => "intact".to_owned(),
                    Ok(found) if found == expected => "same bytes, another file".to_owned(),
                    Ok(found) => {
                        let same = found.iter().zip(expected).take_while(|(a, b)| a == b).count();
                        let head = String::from_utf8_lossy(&found[..found.len().min(15)]);
                        format!("changed, length {} -> {}, first difference at {same}, head {head:?}", expected.len(), found.len())
                    }
                    Err(error) => format!("unreadable: {:?}", error.kind()),
                };
                eprintln!("{stage}: {name}: {state}");
                if state != "intact" {
                    report.push(format!("{stage}: {name}: {state}"));
                }
            }
            report
        };
        let fields = vec![
            FieldSpec::scalar("id", ScalarKind::Id),
            FieldSpec::scalar("text", ScalarKind::Str),
        ];
        let mut model = ModelSpec::new("Note", fields);
        model.storage = Storage::Local;
        let models = serde_json::json!({"models": [model]}).to_string();
        let owner = OpenDatabase::new();
        let open = |path: &std::path::Path| {
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, models.clone(), OpenOptions::default(), OpenPorts::default(), None)
        };

        let mut problems = Vec::new();
        for (name, path) in [("alone.sqlite", &alone), ("export.sqlite", &export)] {
            let outcome = match open(path).await {
                Err(DbError::Storage { .. }) => "Storage".to_owned(),
                Err(error) => format!("{error:?}"),
                Ok(database) => format!("opened, close: {:?}", database.close_database().await),
            };
            eprintln!("open {name}: {outcome}");
            if outcome != "Storage" {
                problems.push(format!("open {name}: {outcome}"));
            }
            problems.extend(damaged(&format!("after open {name}")));
        }

        let records = directory.path().join("records.csv");
        let database = open(&records).await.unwrap();
        let created = database.create(
            database.session_epoch(), "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into(),
        ).await.unwrap();
        let id = created.optimistic_value.unwrap().id;
        database.close_database().await.unwrap();
        let database = open(&records).await.unwrap();
        let row = database.read_row(database.session_epoch(), "Note".into(), id).await.unwrap().unwrap();
        assert_eq!(row.cells, [Cell::Text { value: "kept".into() }]);
        database.close_database().await.unwrap();
        problems.extend(damaged("after separate use"));
        assert_eq!(problems, Vec::<String>::new());
    }).await;
}
