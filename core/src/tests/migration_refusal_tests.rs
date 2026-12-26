use crate::ffi::{Cell, Config, ConfigCode, DbError, OpenDatabase, OpenOptions, OpenPorts};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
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
            model.partition = Some(Partition::Device);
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

#[tokio::test(flavor = "multi_thread")]
async fn unmapped_local_partition_change_refuses_open_and_preserves_device_row() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let owner = OpenDatabase::new();
        let schema = |partition: &str, added: bool| {
            let mut fields = vec![
                FieldSpec::scalar("id", ScalarKind::Id),
                FieldSpec::scalar("text", ScalarKind::Str),
            ];
            if added { fields.push(FieldSpec::scalar("subtitle", ScalarKind::Str).nullable()); }
            let mut model = ModelSpec::new("Note", fields);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = partition.into();
            serde_json::json!({"models": [declared]}).to_string()
        };
        let open = |path: &std::path::Path, models| {
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, models, OpenOptions::default(), OpenPorts::default(), None)
        };
        let original = schema("device", false);
        let mut divergences = Vec::new();

        for (name, added) in [("identical layout", false), ("added field", true)] {
            let path = directory.path().join(format!("{name}.sqlite"));
            let control_path = directory.path().join(format!("{name} control.sqlite"));
            let target = schema("account", added);
            // The second open meets an existing file: the account declaration itself is acceptable.
            for attempt in 1..=2 {
                let control = open(&control_path, target.clone()).await
                    .unwrap_or_else(|error| panic!("{name}: target alone, open {attempt}: {error:?}"));
                control.close_database().await.unwrap();
            }

            let source = open(&path, original.clone()).await.unwrap();
            let created = source.create(source.session_epoch(), "Note".into(), r#"{"text":"device only"}"#.into(), "{}".into()).await.unwrap();
            let id = created.optimistic_value.unwrap().id;
            source.close_database().await.unwrap();
            let reopened = open(&path, original.clone()).await.unwrap();
            let before = reopened.read_row(reopened.session_epoch(), "Note".into(), id.clone()).await.unwrap().unwrap();
            assert_eq!(before.id, id, "{name}");
            assert_eq!(before.cells, [Cell::Text { value: "device only".into() }], "{name}");
            reopened.close_database().await.unwrap();

            for attempt in 1..=2 {
                match open(&path, target.clone()).await {
                    Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => {}
                    Err(error) => divergences.push(format!("{name}: open {attempt}: expected Config(InvalidFormat), got {error:?}")),
                    Ok(database) => {
                        database.close_database().await.unwrap();
                        divergences.push(format!("{name}: open {attempt}: accepted an unmapped change from device to account"));
                        break;
                    }
                }
            }

            let lost = match open(&path, original.clone()).await {
                Err(error) => Some(format!("original declaration failed to open: {error:?}")),
                Ok(recovered) => {
                    let after = recovered.read_row(recovered.session_epoch(), "Note".into(), id.clone()).await;
                    recovered.close_database().await.unwrap();
                    match after {
                        Err(error) => Some(format!("original row read failed: {error:?}")),
                        Ok(None) => Some("original row is absent".into()),
                        Ok(Some(row)) => ((&row.id, &row.cells, row.revision) != (&before.id, &before.cells, before.revision))
                            .then(|| format!("original row changed: id {}, cells {:?}, revision {}", row.id, row.cells, row.revision)),
                    }
                }
            };
            divergences.extend(lost.map(|lost| format!("{name}: {lost}")));
        }
        assert!(divergences.is_empty(), "{}", divergences.join("\n"));
    }).await;
}

async fn stored_notes(database: &crate::ffi::Database, ids: &[String]) -> Vec<(String, Vec<Cell>, i64)> {
    let mut rows = Vec::new();
    for id in ids {
        let row = database.read_row(database.session_epoch(), "Note".into(), id.clone())
            .await.unwrap().expect("a stored row is missing");
        rows.push((row.id, row.cells, row.revision));
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn unique_key_over_duplicate_local_rows_refuses_open_and_preserves_them() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let owner = OpenDatabase::new();
        let schema = |unique_key: &[&str]| {
            let fields = vec![
                FieldSpec::scalar("id", ScalarKind::Id),
                FieldSpec::scalar("shelf", ScalarKind::Str),
                FieldSpec::scalar("slot", ScalarKind::Int),
                FieldSpec::scalar("text", ScalarKind::Str),
            ];
            let mut model = ModelSpec::new("Note", fields);
            model.storage = Storage::Local;
            model.partition = Some(Partition::Device);
            model.unique_key = unique_key.iter().map(|name| name.to_string()).collect();
            serde_json::json!({"models": [model]}).to_string()
        };
        let open = |path: &std::path::Path, models| {
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, models, OpenOptions::default(), OpenPorts::default(), None)
        };
        let original = schema(&[]);
        let keyed = schema(&["shelf", "slot"]);
        let narrowed = schema(&["shelf"]);

        // The sets differ only in the case of the last shelf. Repeated full tuples are not adjacent.
        // The narrowed shelf key also repeats in neighboring rows.
        for (name, last_shelf, collides) in [("colliding", "a", true), ("distinct", "A", false)] {
            let path = directory.path().join(format!("{name}.sqlite"));
            let inputs = [("a", 1, "first"), ("a", 2, "second"), ("b", 1, "third"), (last_shelf, 1, "fourth")];
            let source = open(&path, original.clone()).await.unwrap();
            let mut ids = Vec::new();
            for (shelf, slot, text) in inputs {
                let input = serde_json::json!({"shelf": shelf, "slot": slot, "text": text}).to_string();
                let created = source.create(source.session_epoch(), "Note".into(), input, "{}".into()).await.unwrap();
                ids.push(created.optimistic_value.unwrap().id);
            }
            source.close_database().await.unwrap();
            assert_eq!(ids.iter().collect::<std::collections::BTreeSet<_>>().len(), inputs.len(), "{name}: row identities");

            let reopened = open(&path, original.clone()).await.unwrap();
            let before = stored_notes(&reopened, &ids).await;
            reopened.close_database().await.unwrap();
            for ((id, cells, _), (input_id, (shelf, slot, text))) in before.iter().zip(ids.iter().zip(inputs)) {
                assert_eq!(id, input_id, "{name}: row identity");
                assert_eq!(cells, &[Cell::Text { value: shelf.into() }, Cell::Int { value: slot }, Cell::Text { value: text.into() }], "{name}");
            }

            // A refused key leaves the previous one accepted: none for colliding rows, [shelf, slot] for distinct ones.
            let (refused, accepted) = if collides { (&keyed, &original) } else {
                for attempt in 1..=2 {
                    let database = open(&path, keyed.clone()).await.expect("distinct tuples must accept the key");
                    assert_eq!(stored_notes(&database, &ids).await, before, "{name}: keyed open {attempt}");
                    database.close_database().await.unwrap();
                }
                (&narrowed, &keyed)
            };
            for attempt in 1..=2 {
                match open(&path, refused.clone()).await {
                    Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => {}
                    Err(error) => panic!("{name}: attempt {attempt}: expected Config(InvalidFormat), got {error:?}"),
                    Ok(database) => {
                        database.close_database().await.unwrap();
                        panic!("{name}: attempt {attempt}: accepted a unique key over rows with one tuple");
                    }
                }
            }
            let recovered = open(&path, accepted.clone()).await.expect("refusal must keep the previous key usable");
            assert_eq!(stored_notes(&recovered, &ids).await, before, "{name}: rows after refusal");
            recovered.close_database().await.unwrap();
            if !collides {
                // The third field is distinct: the recovered key must still accept a replacement.
                for attempt in 1..=2 {
                    let database = open(&path, schema(&["text"])).await.expect("distinct text must accept the new key");
                    assert_eq!(stored_notes(&database, &ids).await, before, "{name}: replaced open {attempt}");
                    database.close_database().await.unwrap();
                }
            }
        }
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
        let short = directory.path().join("short.sqlite");
        let lone = directory.path().join("lone.sqlite");
        let missing = directory.path().join("missing");
        let aside = directory.path().join("aside.sqlite");
        let detour = missing.join("..").join("aside.sqlite");
        let walled = directory.path().join("walled.sqlite");
        let journaled = directory.path().join("journaled.sqlite");
        let foreign = "id,text\n1,selected by mistake\n".repeat(64);
        let identity = |path: &std::path::Path| std::fs::metadata(path).map(|found| (found.dev(), found.ino()));
        let kept = [
            (alone.clone(), foreign.as_str()),
            (export.clone(), foreign.as_str()),
            (directory.path().join("photo.jpg"), "neighbor photo"),
            (directory.path().join("export.sqlite.files/keepsake"), "planted content"),
            (directory.path().join("export.sqlite.files/prepared/draft"), "planted draft"),
            (directory.path().join("export.sqlite.files/transfers/upload"), "planted copy"),
            (short.clone(), "x"),
            (directory.path().join("short.sqlite.files/keepsake"), "planted content"),
            (directory.path().join("short.sqlite.files/prepared/draft"), "planted draft"),
            (directory.path().join("short.sqlite.files/transfers/upload"), "planted copy"),
            (lone.clone(), "x"),
            (aside.clone(), "x"),
            (walled.clone(), "x"),
            (directory.path().join("walled.sqlite-wal"), ""),
            (journaled.clone(), "x"),
            (directory.path().join("journaled.sqlite-journal"), ""),
        ].map(|(path, content)| {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, content).unwrap();
            let original = identity(&path).unwrap();
            (path, content, original)
        });
        let damaged = |stage: &str| {
            let mut report = Vec::new();
            for name in ["alone.sqlite", "lone.sqlite", "aside.sqlite", "walled.sqlite", "journaled.sqlite"] {
                if directory.path().join(format!("{name}.files")).exists() {
                    report.push(format!("{stage}: {name}: attachment tree created"));
                }
            }
            if missing.exists() {
                report.push(format!("{stage}: missing: intermediate directory created"));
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
        model.partition = Some(Partition::Device);
        let models = serde_json::json!({"models": [model]}).to_string();
        let owner = OpenDatabase::new();
        let open = |path: &std::path::Path| {
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, models.clone(), OpenOptions::default(), OpenPorts::default(), None)
        };

        let mut problems = Vec::new();
        for (name, path) in [("alone.sqlite", &alone), ("export.sqlite", &export), ("short.sqlite", &short), ("lone.sqlite", &lone), ("walled.sqlite", &walled), ("journaled.sqlite", &journaled), ("missing/../aside.sqlite", &detour)] {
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

#[tokio::test(flavor = "multi_thread")]
async fn foreign_database_refuses_open_and_preserves_schema_rows_and_neighbors() {
    use rusqlite::{Connection, OpenFlags};
    use std::path::{Path, PathBuf};
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let fields = vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)];
        let mut model = ModelSpec::new("Note", fields);
        model.storage = Storage::Local;
        model.partition = Some(Partition::Device);
        let models = serde_json::json!({"models": [model]}).to_string();
        let owner = OpenDatabase::new();
        let open = |path: &Path| {
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, models.clone(), OpenOptions::default(), OpenPorts::default(), None)
        };
        let inspect = |path: &Path| {
            let found = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let list = |sql: &str| -> rusqlite::Result<Vec<String>> {
                found.prepare(sql)?.query_map([], |row| row.get(0))?.collect()
            };
            let schema = list("SELECT type || ' ' || name || ': ' || coalesce(sql, '') FROM sqlite_schema ORDER BY 1").unwrap();
            let rows = list("SELECT id || ' ' || title FROM recipe ORDER BY id").map_err(|error| error.to_string());
            let version: i64 = found.query_row("PRAGMA user_version", [], |row| row.get(0)).unwrap();
            let journal: String = found.query_row("PRAGMA journal_mode", [], |row| row.get(0)).unwrap();
            (schema, rows, version, journal)
        };
        type Tree = std::collections::BTreeMap<PathBuf, Option<Vec<u8>>>;
        let neighbors = |folder: &Path| {
            let mut found = Tree::new(); let mut pending = vec![folder.to_owned()];
            while let Some(parent) = pending.pop() {
                for path in std::fs::read_dir(parent).unwrap().map(|entry| entry.unwrap().path()) {
                    if path.is_dir() { pending.push(path.clone()) }
                    let name = path.strip_prefix(folder).unwrap().to_owned();
                    if name != Path::new("library.sqlite") { found.insert(name, std::fs::read(&path).ok()); }
                }
            }
            found
        };
        let changed = |before: &Tree, after: &Tree| -> Vec<PathBuf> {
            let names: std::collections::BTreeSet<&PathBuf> = before.keys().chain(after.keys()).collect();
            names.into_iter().filter(|name| before.get(*name) != after.get(*name)).cloned().collect()
        };
        let control = directory.path().join("control.sqlite");
        open(&control).await.unwrap().close_database().await.unwrap(); let stamped = inspect(&control).2;

        let mut problems = Vec::new();
        for (name, version, attached) in [("unversioned", 0, true), ("numbered", 4711, true), ("matching", stamped, true), ("standalone", 0, false)] {
            let folder = directory.path().join(name);
            std::fs::create_dir(&folder).unwrap();
            if attached {
                std::fs::create_dir(folder.join("library.sqlite.files")).unwrap();
                std::fs::write(folder.join("library.sqlite.files/keepsake"), "planted content").unwrap();
                std::fs::write(folder.join("photo.jpg"), "neighbor photo").unwrap();
            }
            let path = folder.join("library.sqlite");
            let other = Connection::open(&path).unwrap();
            other.execute_batch(&format!("CREATE TABLE recipe (id INTEGER PRIMARY KEY, title TEXT NOT NULL);
                INSERT INTO recipe VALUES (1, 'soup'), (2, 'bread'); PRAGMA user_version = {version};")).unwrap();
            other.close().unwrap();
            let (before, beside) = (inspect(&path), neighbors(&folder));
            let mut report = |problem: String| {
                eprintln!("{name}: {problem}");
                problems.push(format!("{name}: {problem}"));
            };
            match open(&path).await {
                Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => {}
                Err(error) => report(format!("refused as {error:?}")),
                Ok(database) => report(format!("opened, close: {:?}", database.close_database().await)),
            }
            let touched = changed(&beside, &neighbors(&folder));
            if !touched.is_empty() { report(format!("adjacent content changed: {touched:?}")) }
            let after = inspect(&path);
            let erased = before.0.iter().filter(|entry| !after.0.contains(entry)).count();
            let created = after.0.iter().filter(|entry| !before.0.contains(entry)).count();
            if erased > 0 { report(format!("erased or altered {erased} original schema entries")) }
            if created > 0 { report(format!("created {created} schema entries")) }
            if after.1 != before.1 { report(format!("rows {:?} -> {:?}", before.1, after.1)) }
            if after.2 != before.2 { report(format!("version {} -> {}", before.2, after.2)) }
            if after.3 != before.3 { report(format!("journal {} -> {}", before.3, after.3)) }

            let aside = directory.path().join(format!("{name}-set-aside"));
            std::fs::rename(&folder, &aside).unwrap(); std::fs::create_dir(&folder).unwrap();
            let database = open(&path).await.unwrap();
            let created = database.create(
                database.session_epoch(), "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into(),
            ).await.unwrap();
            let id = created.optimistic_value.unwrap().id;
            database.close_database().await.unwrap(); let database = open(&path).await.unwrap();
            let row = database.read_row(database.session_epoch(), "Note".into(), id).await.unwrap().unwrap();
            assert_eq!(row.cells, [Cell::Text { value: "kept".into() }]);
            database.close_database().await.unwrap();
            let lost = changed(&beside, &neighbors(&aside));
            if !lost.is_empty() { report(format!("set-aside content differs after recovery: {lost:?}")) }
        }
        assert_eq!(problems, Vec::<String>::new());
    }).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn missing_or_empty_file_beside_attachments_refuses_a_fresh_database() {
    use std::collections::{BTreeMap, BTreeSet};
    use std::os::unix::ffi::OsStringExt;
    use std::os::unix::fs::MetadataExt;
    use std::path::{Path, PathBuf};
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let fields = vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)];
        let mut model = ModelSpec::new("Note", fields);
        model.storage = Storage::Local;
        model.partition = Some(Partition::Device);
        let models = serde_json::json!({"models": [model]}).to_string();
        let owner = OpenDatabase::new();
        let open = |path: &Path| {
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, models.clone(), OpenOptions::default(), OpenPorts::default(), None)
        };
        let tree = |folder: &Path| {
            let mut found = BTreeMap::<PathBuf, (u64, Option<Vec<u8>>)>::new();
            let mut pending = vec![folder.to_owned()];
            while let Some(parent) = pending.pop() {
                for path in std::fs::read_dir(parent).unwrap().map(|entry| entry.unwrap().path()) {
                    let metadata = std::fs::symlink_metadata(&path).unwrap();
                    let content = if metadata.is_symlink() {
                        Some(std::fs::read_link(&path).unwrap().into_os_string().into_vec())
                    } else {
                        std::fs::read(&path).ok()
                    };
                    if metadata.is_dir() { pending.push(path.clone()) }
                    found.insert(path.strip_prefix(folder).unwrap().to_owned(), (metadata.ino(), content));
                }
            }
            found
        };
        let cases = ["missing", "emptied", "aliased", "traversed", "dangling", "linked"].map(|name| {
            let folder = directory.path().join(name);
            let (home, selected) = match name {
                "aliased" | "dangling" => (folder.join("real"), folder.join("alias/library.sqlite")),
                "traversed" => (folder.clone(), folder.join("nonexistent/../library.sqlite")),
                "linked" => (folder.join("real"), folder.join("link/../library.sqlite")),
                _ => (folder.clone(), folder.join("library.sqlite")),
            };
            for kept in ["library.sqlite.files/keepsake", "library.sqlite.files/cache/preview", "library.sqlite.files/prepared/draft", "photo.jpg"] {
                let path = home.join(kept);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, kept).unwrap();
            }
            if name == "emptied" || name == "aliased" { std::fs::File::create_new(home.join("library.sqlite")).unwrap(); }
            if name == "aliased" || name == "dangling" {
                std::fs::create_dir(folder.join("alias")).unwrap();
                std::os::unix::fs::symlink("../real/library.sqlite", &selected).unwrap();
                assert!(!folder.join("alias/library.sqlite.files").exists());
            }
            if name == "aliased" { assert_eq!(std::fs::metadata(&selected).unwrap().len(), 0) }
            if name == "dangling" { assert!(!home.join("library.sqlite").exists()) }
            if name == "traversed" { assert!(!folder.join("nonexistent").exists()) }
            if name == "linked" {
                std::fs::create_dir(home.join("child")).unwrap();
                std::os::unix::fs::symlink("real/child", folder.join("link")).unwrap();
                let parent = std::fs::canonicalize(folder.join("link/..")).unwrap();
                assert_eq!(parent, std::fs::canonicalize(&home).unwrap());
                assert!(!home.join("library.sqlite").exists());
                assert!(!folder.join("library.sqlite.files").exists());
            }
            let attachments = home.join("library.sqlite.files");
            let attached = tree(&attachments);
            (name, selected, attachments, attached)
        });
        let original = tree(directory.path());
        let changed = |before: &BTreeMap<PathBuf, (u64, Option<Vec<u8>>)>| {
            let after = tree(directory.path());
            let names = before.keys().chain(after.keys()).filter(|name| before.get(*name) != after.get(*name));
            names.cloned().collect::<BTreeSet<PathBuf>>()
        };

        let mut problems = Vec::new();
        for (name, selected, _, _) in &cases {
            let before = tree(directory.path());
            let outcome = match open(selected).await {
                Err(DbError::Storage { .. }) => "Storage".to_owned(),
                Err(error) => format!("refused as {error:?}"),
                Ok(database) => format!("opened, close: {:?}", database.close_database().await),
            };
            let touched = changed(&before);
            eprintln!("{name}: {outcome}, changed {touched:?}");
            if outcome != "Storage" { problems.push(format!("{name}: {outcome}")) }
            if !touched.is_empty() { problems.push(format!("{name}: changed {touched:?}")) }
        }

        let touched = changed(&original);
        if !touched.is_empty() { problems.push(format!("after all opens: changed {touched:?}")) }

        for (name, path, attachments, attached) in &cases[..2] {
            let aside = directory.path().join(format!("{name}-set-aside"));
            if let Err(error) = std::fs::rename(attachments, &aside) {
                problems.push(format!("{name}: attachments not moved aside: {:?}", error.kind()));
            }
            let database = open(path).await.unwrap();
            let created = database.create(database.session_epoch(), "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.unwrap();
            let id = created.optimistic_value.unwrap().id;
            database.close_database().await.unwrap();
            let database = open(path).await.unwrap();
            let row = database.read_row(database.session_epoch(), "Note".into(), id).await.unwrap().unwrap();
            assert_eq!(row.cells, [Cell::Text { value: "kept".into() }]);
            database.close_database().await.unwrap();
            if !aside.is_dir() || tree(&aside) != *attached { problems.push(format!("{name}: set-aside attachments differ")) }
        }
        assert_eq!(problems, Vec::<String>::new());
    }).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn missing_or_empty_file_beside_recovery_material_refuses_a_fresh_database() {
    use rusqlite::Connection;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
        model.storage = Storage::Local;
        model.partition = Some(Partition::Device);
        let models = serde_json::json!({"models": [model]}).to_string();
        let owner = OpenDatabase::new();
        let open = |path: &Path| {
            let config = Config { path: Some(path.to_str().unwrap().to_owned()) };
            owner.open(config, models.clone(), OpenOptions::default(), OpenPorts::default(), None)
        };
        let rows = |database: &Connection| -> Vec<String> {
            let mut query = database.prepare("SELECT title FROM recipe ORDER BY id").unwrap();
            query.query_map([], |row| row.get(0)).unwrap().map(Result::unwrap).collect()
        };
        let tree = |folder: &Path| std::fs::read_dir(folder).unwrap().map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), (std::fs::metadata(&path).unwrap().ino(), std::fs::read(&path).ok())))
            .collect::<std::collections::BTreeMap<_, _>>();

        let mut problems = Vec::new();
        for (mode, suffix, change) in [("WAL", "-wal", "INSERT INTO recipe VALUES (101, 'bread')"), ("DELETE", "-journal", "BEGIN; UPDATE recipe SET title = 'torn' || title")] {
            let source = directory.path().join(format!("source{suffix}"));
            let live = Connection::open(&source).unwrap();
            live.execute_batch(&format!("PRAGMA page_size = 512; PRAGMA journal_mode = {mode}; PRAGMA wal_autocheckpoint = 0; PRAGMA cache_size = 1;
                CREATE TABLE recipe (id INTEGER PRIMARY KEY, title TEXT);
                WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100) INSERT INTO recipe SELECT i, printf('%0400d', i) FROM n;
                PRAGMA wal_checkpoint(TRUNCATE);")).unwrap();
            let (original, mut expected) = (std::fs::read(&source).unwrap(), rows(&live));
            live.execute_batch(change).unwrap();
            let main = std::fs::read(&source).unwrap();
            let material = std::fs::read(directory.path().join(format!("source{suffix}{suffix}"))).unwrap();
            assert!(!material.is_empty());
            assert_eq!(main == original, mode == "WAL", "{mode}: WAL holds the commit; the journal undoes a spilled write");
            if mode == "WAL" { expected.push("bread".into()) }
            // What plain SQLite makes of a main file beside this companion, on a separate copy.
            let recover = |content: &[u8], beside: Option<&[u8]>| -> rusqlite::Result<(String, Vec<String>)> {
                let folder = tempfile::tempdir().unwrap();
                let path = folder.path().join("copy.sqlite");
                std::fs::write(&path, content).unwrap();
                if let Some(beside) = beside { std::fs::write(folder.path().join(format!("copy.sqlite{suffix}")), beside).unwrap() }
                let database = Connection::open(&path)?;
                let check: String = database.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
                let mut query = database.prepare("SELECT title FROM recipe ORDER BY id")?;
                let found = query.query_map([], |row| row.get(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
                Ok((check, found))
            };
            let restored = ("ok".to_owned(), expected.clone());
            assert_eq!(recover(&main, Some(&material)).unwrap(), restored, "{mode}: matching original restores");
            // Only a prefix SQLite cannot restore proves that Storage is required.
            for (length, beside) in [64, 512].into_iter().flat_map(|length| [(length, Some(&material[..])), (length, None)]) {
                let verdict = recover(&main[..length], beside);
                let summary = verdict.as_ref().map(|(check, found)| (check, found.len(), *found == expected));
                let with = if beside.is_some() { "with companion" } else { "alone" };
                eprintln!("{suffix} prefix {length} of {} {with}: integrity, rows, original rows = {summary:?}", main.len());
                assert!(
                    matches!(&verdict, Err(rusqlite::Error::SqliteFailure(error, _)) if error.code == rusqlite::ErrorCode::DatabaseCorrupt),
                    "{suffix} prefix {length} {with} is not proven corrupt: {verdict:?}"
                );
            }

            let shm = (mode == "WAL").then(|| std::fs::read(directory.path().join("source-wal-shm")).unwrap());
            let companions = std::iter::once((suffix, material, true)).chain(shm.map(|bytes| ("-shm", bytes, false)));
            for (companion_suffix, bytes, recovers) in companions {
                assert!(!bytes.is_empty(), "{companion_suffix}");
                let foreign = b"id,text\n1,selected by mistake\n".repeat(64);
                // Prefixes of the matching source: the signature survives, the database does not.
                let [header, first_page] = [64, 512].map(|length| main[..length].to_vec());
                assert!(header.starts_with(b"SQLite format 3\0") && main.len() > first_page.len(), "{mode}");
                // Name, main file content, whether the companion lies beside it.
                let selections = [("missing", None, true), ("emptied", Some(Vec::new()), true), ("foreign", Some(foreign), true),
                    ("partial header", Some(header.clone()), true), ("first page", Some(first_page.clone()), true),
                    ("intact", Some(main.clone()), true),
                    ("partial header alone", Some(header), false), ("first page alone", Some(first_page), false)];
                for (name, content, beside) in selections.into_iter().take(if recovers { 8 } else { 2 }) {
                    // Plain SQLite restores the intact copy to an unrelated schema, so the refusal is about ownership.
                    let required = if name == "intact" { "Config(InvalidFormat)" } else { "Storage" };
                    let folder = tempfile::tempdir().unwrap();
                    let path = folder.path().join("library.sqlite");
                    let companion = folder.path().join(format!("library.sqlite{companion_suffix}"));
                    if let Some(content) = content { std::fs::write(&path, content).unwrap() }
                    if beside { std::fs::write(&companion, &bytes).unwrap() }
                    let before = tree(folder.path());
                    let outcome = match open(&path).await {
                        Err(DbError::Storage { .. }) => "Storage".to_owned(),
                        Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => "Config(InvalidFormat)".to_owned(),
                        Err(error) => format!("refused as {error:?}"),
                        Ok(database) => format!("opened, close: {:?}", database.close_database().await),
                    };
                    let after = tree(folder.path());
                    let changed = before.keys().chain(after.keys()).filter(|entry| before.get(*entry) != after.get(*entry))
                        .map(|entry| entry.file_name().unwrap().to_owned()).collect::<std::collections::BTreeSet<_>>();
                    let evidence = format!("{companion_suffix} {name}: {outcome}, changed {changed:?}");
                    eprintln!("{evidence}");
                    if outcome != required || !changed.is_empty() { problems.push(evidence) }
                    if matches!(name, "missing" | "emptied") {
                        std::fs::rename(&companion, directory.path().join(format!("{name}{companion_suffix}-aside"))).ok();
                        match open(&path).await {
                            Ok(database) => database.close_database().await.unwrap(),
                            Err(error) => problems.push(format!("{companion_suffix} {name}: reopen without companion: {error:?}")),
                        }
                    }
                }
            }
        }
        assert_eq!(problems, Vec::<String>::new());
    }).await;
}
