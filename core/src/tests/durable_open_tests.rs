use std::io::{Read, Write};
use std::sync::Arc;

use crate::ffi::{Cell, Config, ConfigCode, Database, DbError, OpenDatabase, OpenOptions, OpenPorts, QuerySpec, TestClock, WireFile};
use crate::schema::{EphemeralSpec, FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::ScalarKind;

async fn refusal_failure(opened: Result<Arc<Database>, DbError>, case: &str) -> Option<String> {
    match opened {
        Err(DbError::Config { code: ConfigCode::InvalidRequest, .. }) => None,
        Err(error) => Some(format!("{case}: expected Config(InvalidRequest), got {error:?}")),
        Ok(database) => {
            database.close_database().await.unwrap();
            Some(format!("{case}: unexpected success, expected Config(InvalidRequest)"))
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
            model.partition = (storage == Storage::Local).then_some(Partition::Device);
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
        let closed = refusal_failure(open(None, local.clone()).await, "after a successful close").await;

        // Entries, broken links included, that the database or its neighbours would add under this prefix.
        let named = |folder: &std::path::Path, prefix: &str| std::fs::read_dir(folder).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).filter(|name| name.starts_with(prefix)).collect::<Vec<_>>();
        let process = std::path::Path::new(".");
        let mut by_uri = Vec::new();
        for (case, models, file) in [("local model", local.clone(), "uri-target.sqlite"), ("memory-only model", schema(vec![model("Draft", Storage::Memory)]), "uri-memory.sqlite")] {
            // "%2F" keeps "/" out of the raw string: a literal reading stays one new, unique name beside the process.
            let target = directory.path().join(file);
            let plain = target.to_str().unwrap();
            assert!(!plain.contains(['%', '?', '#']), "the temporary directory needs more URI escaping: {plain}");
            let uri = format!("file:{}", plain.replace('/', "%2F"));
            assert!(named(directory.path(), file).is_empty() && named(process, &uri).is_empty(), "unsafe to open the URI, its names already exist: {uri}");
            by_uri.extend(refusal_failure(open(Some(uri.clone()), models).await, &format!("{case} at an absolute file URI")).await);
            let (created, stray) = (named(directory.path(), file), named(process, &uri));
            // These exact names were absent before this open. Remove only them, never recursively: anything else stays.
            for suffix in ["", "-wal", "-shm", "-journal"] {
                let _ = std::fs::remove_file(process.join(format!("{uri}{suffix}")));
            }
            let files = process.join(format!("{uri}.files"));
            let _ = std::fs::remove_dir(files.join("cache"));
            let _ = std::fs::remove_dir(&files);
            if !created.is_empty() { by_uri.push(format!("{case} at an absolute file URI: created {created:?} at the URI target")); }
            if !stray.is_empty() { by_uri.push(format!("{case} at an absolute file URI: created {stray:?} beside the process")); }
        }

        for name in [":memory:", "file::memory:?mode=memory"] {
            let literal = disk(name);
            std::fs::File::create_new(literal.as_deref().unwrap()).unwrap();
            let written = open(literal.clone(), local.clone()).await.expect("an ordinary file with a reserved-looking basename must open");
            let kept = written.create(written.session_epoch(), "Note".into(), r#"{"text":"literal"}"#.into(), "{}".into()).await.unwrap();
            let id = kept.optimistic_value.expect("local create returned no row").id;
            written.close_database().await.unwrap();
            let reopened = open(literal, local.clone()).await.expect("the literal file must reopen");
            let row = reopened.read_row(reopened.session_epoch(), "Note".into(), id).await.unwrap();
            reopened.close_database().await.unwrap();
            assert_eq!(row.map(|row| row.cells), Some(vec![Cell::Text { value: "literal".into() }]), "{name}: the row did not survive on disk");
            let header = std::fs::read(disk(name).unwrap()).unwrap();
            assert!(header.starts_with(b"SQLite format 3\0"), "{name}: the exact path holds no database");
            let cut = name.split('?').next().unwrap();
            assert!(cut == name || !directory.path().join(cut).exists(), "{name}: a truncated sibling {cut:?} appeared");
        }

        let both = open(disk("mixed.sqlite"), mixed.clone()).await.expect("the mixed schema must open on disk");
        both.close_database().await.unwrap();
        let between = refusal_failure(open(None, mixed).await, "local model between two memory models").await;

        let cached = schema(vec![model("Cached", Storage::Disk)]);
        let clocked = |path, models| owner.open_with_clock(Config { path }, models, OpenPorts::default(), TestClock::new(0), OpenOptions::default(), None);
        let remote = refusal_failure(clocked(None, cached.clone()).await, "persistent replica through the clock opening").await;
        let cache = clocked(disk("cache.sqlite"), cached).await.expect("the replica schema must open on disk");
        let missing = cache.read_row(cache.session_epoch(), "Cached".into(), "absent".into()).await.expect("the disk replica must serve calls");
        cache.close_database().await.unwrap();
        assert!(missing.is_none(), "a new disk replica holds no row");

        let volatile = open(None, schema(vec![model("Draft", Storage::Memory)])).await.expect("the same opener must accept a memory-only model without a path");
        let row = volatile.create(volatile.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.unwrap();
        let id = row.optimistic_value.expect("memory create returned no row").id;
        let stored = volatile.read_row(volatile.session_epoch(), "Draft".into(), id.clone()).await.unwrap();
        volatile.close_database().await.unwrap();
        let stored = stored.expect("pathless memory write is not readable");
        assert_eq!((stored.id, stored.cells), (id, vec![Cell::Text { value: "held".into() }]));

        let failures: Vec<String> = [first, closed, between, remote].into_iter().flatten().chain(by_uri).collect();
        assert!(failures.is_empty(), "pathless refusals:\n{}", failures.join("\n"));
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_empty_unique_key_is_refused_leaving_nothing_new_and_absent_key_opens() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let file = |name: &str| directory.path().join(name).to_str().unwrap().to_owned();
        let path = file("parent/notes.sqlite");
        let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        model.partition = Some(Partition::Device);
        let absent = serde_json::json!({"models": [model]});
        assert!(absent["models"][0].get("unique_key").is_none(), "setup: the control descriptor must omit unique_key: {absent}");
        let keyed_by = |key: serde_json::Value| {
            let mut models = absent.clone();
            models["models"][0]["unique_key"] = key;
            models
        };
        let empty = keyed_by(serde_json::json!([]));
        let owner = OpenDatabase::new();
        let open_at = |path: &str, models: &serde_json::Value| owner.open(Config { path: Some(path.to_owned()) }, models.to_string(), OpenOptions::default(), OpenPorts::default(), None);
        let open = |models: &serde_json::Value| open_at(&path, models);
        let refusal = || async {
            match open(&empty).await {
                Ok(database) => {
                    database.close_database().await.unwrap();
                    None
                }
                Err(error) => Some(error),
            }
        };

        let fresh = refusal().await;
        let left: Vec<_> = std::fs::read_dir(directory.path()).unwrap().map(|entry| entry.unwrap().file_name()).collect();
        assert!(matches!(fresh, Some(DbError::Invalid { .. })) && left.is_empty(), "explicit empty unique_key: refusal {fresh:?}, left behind {left:?}");

        let first = open(&absent).await.expect("an absent unique_key must open on the same opener and path");
        let written = first.create(first.session_epoch(), "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.unwrap();
        let id = written.optimistic_value.expect("local create returned no row").id;
        first.close_database().await.unwrap();
        let keyed = open_at(&file("keyed.sqlite"), &keyed_by(serde_json::json!(["text"]))).await.expect("a nonempty text unique_key must open");
        keyed.close_database().await.unwrap();
        let over_data = refusal().await;
        assert!(matches!(over_data, Some(DbError::Invalid { .. })), "explicit empty unique_key over existing data: refusal {over_data:?}");
        let reopened = open(&absent).await.expect("the unkeyed database must reopen");
        let row = reopened.read_row(reopened.session_epoch(), "Note".into(), id).await.unwrap();
        reopened.close_database().await.unwrap();
        assert_eq!(row.map(|row| row.cells), Some(vec![Cell::Text { value: "kept".into() }]));

        let mut wide = ModelSpec::new("Wide", vec![
            FieldSpec::scalar("id", ScalarKind::Id),
            FieldSpec::scalar("text", ScalarKind::Str),
            FieldSpec::scalar("rank", ScalarKind::Int),
            FieldSpec::scalar("code", ScalarKind::Str),
            FieldSpec::scalar("maybe", ScalarKind::Str).nullable(),
            FieldSpec::scalar("later", ScalarKind::Str).optional(),
            FieldSpec::scalar("ratio", ScalarKind::Num),
            FieldSpec::object("blob"),
        ]);
        wide.storage = Storage::Local;
        wide.partition = Some(Partition::Device);
        let mut typing = FieldSpec::scalar("typing", ScalarKind::Str);
        typing.default = Some(serde_json::json!(""));
        wide.ephemeral = vec![EphemeralSpec::new(typing)];
        let unkeyed = serde_json::json!({"models": [wide]});
        let wide_keyed_by = |key: &[&str]| {
            let mut models = unkeyed.clone();
            models["models"][0]["unique_key"] = serde_json::json!(key);
            models
        };
        let second = |key: &[&str]| {
            let first = keyed_by(serde_json::json!(["text"]))["models"][0].clone();
            serde_json::json!({"models": [first, wide_keyed_by(key)["models"][0]]})
        };
        let compound = wide_keyed_by(&["text", "rank"]);
        let reordered = wide_keyed_by(&["rank", "text"]);
        let triple = wide_keyed_by(&["text", "rank", "code"]);
        let later_model = second(&["text", "rank"]);
        for (case, control) in [("unkeyed", &unkeyed), ("compound", &compound), ("reordered", &reordered), ("triple", &triple), ("two-models", &later_model)] {
            let database = open_at(&file(&format!("{case}.sqlite")), control).await.unwrap_or_else(|error| panic!("setup: the {case} control must open: {error:?}"));
            database.close_database().await.unwrap();
        }

        let mut targets: Vec<_> = [("unknown-name", "missing"), ("repeated", "text"), ("row-id", "id"), ("nullable", "maybe"), ("optional", "later"), ("float", "ratio"), ("object", "blob"), ("not-stored", "typing")]
            .into_iter().map(|(case, last)| (case, wide_keyed_by(&["text", last]), &compound)).collect();
        targets.push(("first-component", wide_keyed_by(&["maybe", "text"]), &reordered));
        targets.push(("nonadjacent-repeat", wide_keyed_by(&["text", "rank", "text"]), &triple));
        targets.push(("later-model", second(&["text", "missing"]), &later_model));
        let mut failures = Vec::new();
        for (case, bad, corrected) in &targets {
            let folder = directory.path().join(case);
            let target = folder.join("notes.sqlite").to_str().unwrap().to_owned();
            match open_at(&target, bad).await {
                Ok(database) => {
                    database.close_database().await.unwrap();
                    failures.push(format!("{case}: opened, expected Invalid"));
                }
                Err(error) => {
                    let left = folder.exists();
                    if !matches!(error, DbError::Invalid { .. }) || left { failures.push(format!("{case}: refusal {error:?}, created its directory: {left}")); }
                    match open_at(&target, corrected).await {
                        Ok(database) => database.close_database().await.unwrap(),
                        Err(error) => failures.push(format!("{case}: the corrected key did not open the same path: {error:?}")),
                    }
                }
            }
        }

        let stored = file("stored/notes.sqlite");
        let source = open_at(&stored, &absent).await.expect("setup: the unkeyed store must open");
        let written = source.create(source.session_epoch(), "Note".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.unwrap();
        let id = written.optimistic_value.expect("local create returned no row").id;
        let before = source.read_row(source.session_epoch(), "Note".into(), id.clone()).await.unwrap().expect("setup: the row must be readable");
        source.close_database().await.unwrap();
        let snapshot = || {
            let (mut pending, mut files) = (vec![directory.path().join("stored")], std::collections::BTreeMap::new());
            while let Some(folder) = pending.pop() {
                for entry in std::fs::read_dir(folder).unwrap().map(Result::unwrap) {
                    if entry.file_type().unwrap().is_dir() { pending.push(entry.path()); files.insert(entry.path(), Vec::new()); }
                    else { files.insert(entry.path(), std::fs::read(entry.path()).unwrap()); }
                }
            }
            files
        };
        let untouched = snapshot();
        match open_at(&stored, &keyed_by(serde_json::json!(["text", "missing"]))).await {
            Ok(database) => {
                database.close_database().await.unwrap();
                failures.push("existing-data: opened, expected Invalid".into());
            }
            Err(error) => {
                if !matches!(error, DbError::Invalid { .. }) { failures.push(format!("existing-data: refusal {error:?}")); }
                if snapshot() != untouched { failures.push("existing-data: the refusal touched the store".into()); }
                match open_at(&stored, &absent).await {
                    Ok(database) => {
                        let after = database.read_row(database.session_epoch(), "Note".into(), id).await.unwrap();
                        database.close_database().await.unwrap();
                        if after.as_ref() != Some(&before) { failures.push(format!("existing-data: row changed: {before:?} -> {after:?}")); }
                    }
                    Err(error) => failures.push(format!("existing-data: the previous declaration did not reopen: {error:?}")),
                }
            }
        }
        assert!(failures.is_empty(), "malformed nonempty unique_key:\n{}", failures.join("\n"));
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn local_reads_without_a_login_refuse_account_and_subject_models() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let models: Vec<_> = [("DeviceNote", "device"), ("AccountNote", "account"), ("SubjectNote", "subject")].into_iter().map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let path = directory.path().join("scopes.sqlite").to_str().unwrap().to_owned();
        let schema = serde_json::json!({"models": models}).to_string();
        let owner = OpenDatabase::new();
        let database = owner.open(Config { path: Some(path) }, schema, OpenOptions::default(), OpenPorts::default(), None).await.expect("setup: the mixed schema must open without a login");
        let epoch = database.session_epoch();
        let id = database.create(epoch, "DeviceNote".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.expect("setup: the device row must save").optimistic_value.expect("setup: local create returned no row").id;
        let every = |model: &str| QuerySpec { model: model.into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: Vec::new(), limit: None, offset: None, refresh_on_connect: false };
        let expected = [(id.clone(), vec![Cell::Text { value: "kept".into() }])];
        let mut failures = Vec::new();

        // Each restricted call sits between device calls of the same kind, so a refusal cannot come from a dead read path.
        for step in ["before any refusal", "AccountNote", "SubjectNote"] {
            if step != "before any refusal" {
                match database.read_row(epoch, step.into(), id.clone()).await {
                    Err(DbError::NoSession { .. }) => {}
                    Ok(row) => failures.push(format!("{step} read_row: expected NoSession, got a successful {}", if row.is_some() { "row" } else { "miss" })),
                    Err(error) => failures.push(format!("{step} read_row: expected NoSession, got {error:?}")),
                }
            }
            match database.read_row(epoch, "DeviceNote".into(), id.clone()).await {
                Ok(row) => {
                    let found: Vec<_> = row.into_iter().map(|row| (row.id, row.cells)).collect();
                    if found != expected { failures.push(format!("device read_row, {step}: got {found:?}")); }
                }
                Err(error) => failures.push(format!("device read_row, {step}: {error:?}")),
            }
            if step != "before any refusal" {
                match database.peek_row(epoch, step.into(), id.clone()).await {
                    Err(DbError::NoSession { .. }) => {}
                    Ok(row) => failures.push(format!("{step} peek_row: expected NoSession, got a successful {}", if row.is_some() { "row" } else { "miss" })),
                    Err(error) => failures.push(format!("{step} peek_row: expected NoSession, got {error:?}")),
                }
            }
            match database.peek_row(epoch, "DeviceNote".into(), id.clone()).await {
                Ok(row) => {
                    let found: Vec<_> = row.into_iter().map(|row| (row.id, row.cells)).collect();
                    if found != expected { failures.push(format!("device peek_row, {step}: got {found:?}")); }
                }
                Err(error) => failures.push(format!("device peek_row, {step}: {error:?}")),
            }
            if step != "before any refusal" {
                match database.read_query(epoch, every(step)).await {
                    Err(DbError::NoSession { .. }) => {}
                    Ok(rows) => failures.push(format!("{step} read_query: expected NoSession, got {} rows", rows.len())),
                    Err(error) => failures.push(format!("{step} read_query: expected NoSession, got {error:?}")),
                }
            }
            match database.read_query(epoch, every("DeviceNote")).await {
                Ok(rows) => {
                    let found: Vec<_> = rows.into_iter().map(|row| (row.id, row.cells)).collect();
                    if found != expected { failures.push(format!("device read_query, {step}: got {found:?}")); }
                }
                Err(error) => failures.push(format!("device read_query, {step}: {error:?}")),
            }
        }
        database.close_database().await.expect("the database must close normally");
        assert!(failures.is_empty(), "local reads without a login:\n{}", failures.join("\n"));
    }).await;
}

struct Attached {
    label: &'static str,
    row: String,
    field: &'static str,
    bytes: Vec<u8>,
    file: WireFile,
}

async fn owned_metadata(database: &Database, own: &Attached) -> Result<(), String> {
    let file = database.file(database.session_epoch(), "Note".into(), own.row.clone(), own.field.into()).await.map_err(|error| format!("{}: metadata refused: {error:?}", own.label))?;
    if file.as_ref() == Some(&own.file) { return Ok(()); }
    Err(format!("{}: metadata missing or changed: expected {:?}, got {file:?}", own.label, own.file))
}

/// Checks metadata and resolved bytes independently and returns the path once both match.
async fn owned_path(database: &Database, own: &Attached, all: &[Attached], earlier: Option<&str>) -> Result<String, String> {
    let (metadata, label) = (owned_metadata(database, own).await, own.label);
    let content: Result<String, String> = async {
        let url = database.url(database.session_epoch(), "Note".into(), own.row.clone(), own.field.into()).await;
        let Ok(Some(path)) = url else { return Err(format!("{label}: no URL: {url:?}")) };
        let unreadable = |error: std::io::Error| format!("{label}: URL or backing file is dead: {path} ({error}), clean reopen resolved {earlier:?}");
        let mut source = std::fs::File::open(&path).map_err(unreadable)?;
        let (mut content, mut buffer) = (Vec::new(), [0_u8; 64 * 1024]);
        while content.len() <= own.bytes.len() {
            let read = source.read(&mut buffer).map_err(unreadable)?;
            if read == 0 { break; }
            content.extend_from_slice(&buffer[..read]);
        }
        if content == own.bytes { return Ok(path); }
        if let Some(other) = all.iter().find(|other| other.bytes == content) {
            return Err(format!("{label}: swapped content, {path} holds the bytes of {}", other.label));
        }
        let differs = content.iter().zip(&own.bytes).position(|(left, right)| left != right);
        let found = differs.and_then(|at| content.chunks(4096).nth(at / 4096)).and_then(|block| all.iter().find_map(|other| other.bytes.chunks(4096).position(|source| source == block).map(|number| (other.label, number))));
        Err(format!("{label}: wrong content at {path}: read {} of {} bytes, first difference {differs:?}, that 4 KiB block is (owner, block) {found:?}", content.len(), own.bytes.len()))
    }.await;
    let failures: Vec<String> = [metadata.err(), content.as_ref().err().cloned()].into_iter().flatten().collect();
    if !failures.is_empty() { return Err(failures.join("; ")); }
    content
}

#[tokio::test(flavor = "multi_thread")]
async fn device_attachments_keep_their_owner_and_bytes_across_account_reset_and_reopen() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("attachments.sqlite").to_str().unwrap().to_owned();
        let nullable_file = |name| { let mut field = FieldSpec::file(name); field.nullable = true; field };
        let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), nullable_file("first"), nullable_file("second")]);
        model.storage = Storage::Local;
        model.partition = Some(Partition::Device);
        let schema = serde_json::json!({"models": [model]}).to_string();
        let owner = OpenDatabase::new();
        let open = || owner.open(Config { path: Some(path.clone()) }, schema.clone(), OpenOptions::default(), OpenPorts::default(), None);

        let first = open().await.unwrap();
        let mut owned = Vec::new();
        // The cold row stays unresolved until after the reset: an earlier URL can leave a cached copy that hides lost bytes.
        for files in [[("warm small", "first", 3000), ("warm multi-chunk", "second", 2 * 1024 * 1024 + 17)], [("cold small", "first", 3001), ("cold multi-chunk", "second", 2 * 1024 * 1024 + 19)]] {
            let epoch = first.session_epoch();
            let row = first.create(epoch, "Note".into(), "{}".into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
            for (label, field, length) in files {
                // Every 8-byte word names its file and position, so no two 4 KiB blocks are equal.
                let seed = owned.len() as u64 + 1;
                let bytes: Vec<u8> = (0..length).map(|at: usize| (seed << 32 | (at / 8) as u64).to_le_bytes()[at % 8]).collect();
                let source = directory.path().join(format!("{label}.source"));
                std::fs::write(&source, &bytes).unwrap();
                let file = first.attach_file(epoch, "Note".into(), row.clone(), field.into(), source.to_str().unwrap().into(), label.into(), "application/octet-stream".into()).await.unwrap();
                std::fs::OpenOptions::new().write(true).open(&source).unwrap().write_all(&vec![0xFF; length]).unwrap();
                std::fs::remove_file(&source).unwrap();
                assert_eq!((file.size, file.name.as_deref(), file.mime.as_deref()), (length as u64, Some(label), Some("application/octet-stream")));
                owned.push(Attached { label, row: row.clone(), field, bytes, file });
            }
        }
        first.close_database().await.unwrap();

        let clean = open().await.unwrap();
        let (warm, cold) = owned.split_at(2);
        for own in cold { owned_metadata(&clean, own).await.expect("cold ownership not confirmed before the reset"); }
        let mut paths = Vec::new();
        for own in warm { paths.push(owned_path(&clean, own, &owned, None).await.expect("warm ownership not confirmed on a clean reopen")); }
        clean.session_reset().await.unwrap();
        let mut failures = Vec::new();
        for (own, path) in warm.iter().zip(&paths) {
            failures.extend(owned_path(&clean, own, &owned, Some(path)).await.err().map(|failure| format!("live after reset: {failure}")));
        }
        clean.close_database().await.unwrap();

        let last = open().await.unwrap();
        for (at, own) in owned.iter().enumerate() {
            failures.extend(owned_path(&last, own, &owned, paths.get(at).map(String::as_str)).await.err().map(|failure| format!("after reopen: {failure}")));
        }
        last.close_database().await.unwrap();
        assert!(failures.is_empty(), "attachments after a credential-free session reset:\n{}", failures.join("\n"));
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_local_partition_is_refused_before_any_file() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        let mut declared = serde_json::to_value(model).unwrap();
        declared.as_object_mut().unwrap().remove("partition");
        let base = declared.to_string();
        // Spliced as text: a parsed JSON map would drop the repeated member before the public reader sees it.
        let descriptor = |members: &str| {
            // No members means no partition at all, so the separator goes with them.
            let separator = if members.is_empty() { "" } else { "," };
            let text = format!(r#"{{"models":[{{{members}{separator}{}]}}"#, &base[1..]);
            serde_json::from_str::<serde_json::Value>(&text).unwrap_or_else(|error| panic!("setup: broken descriptor {text}: {error}"));
            text
        };
        let owner = OpenDatabase::new();
        let open = |folder: &str, text: String| {
            let folder = directory.path().join(folder);
            std::fs::create_dir(&folder).unwrap();
            let config = Config { path: Some(folder.join("notes.sqlite").to_str().unwrap().to_owned()) };
            owner.open(config, text, OpenOptions::default(), OpenPorts::default(), None)
        };

        for scope in ["device", "account", "subject"] {
            let control = open(scope, descriptor(&format!(r#""partition":"{scope}""#))).await.unwrap_or_else(|error| panic!("setup: the {scope} control must open: {error:?}"));
            if scope == "device" {
                control.create(control.session_epoch(), "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.expect("setup: the declared model must accept a device row");
            }
            control.close_database().await.unwrap();
        }

        let absent: serde_json::Value = serde_json::from_str(&descriptor("")).unwrap();
        assert!(absent["models"][0].get("partition").is_none(), "setup: the absent case must not carry the member, not even as null: {absent}");

        let mut keyed = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("code", ScalarKind::Str)]);
        keyed.storage = Storage::Local;
        keyed.unique_key = vec!["code".into()];
        keyed.partition = Some(Partition::Account);
        // Read from the typed serialization itself: a parsed JSON map sorts its members and loses the declaration order.
        struct Names;
        impl<'de> serde::de::Visitor<'de> for Names {
            type Value = Vec<String>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("an object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut members: A) -> Result<Vec<String>, A::Error> {
                let mut names = Vec::new();
                while let Some((name, _)) = members.next_entry::<String, serde::de::IgnoredAny>()? {
                    names.push(name);
                }
                Ok(names)
            }
        }
        let typed = serde_json::to_string(&keyed).unwrap();
        let order = serde::Deserializer::deserialize_map(&mut serde_json::Deserializer::from_str(&typed), Names).unwrap();
        let shared = ["key", "fields", "associations", "relations", "indexes", "unique_key", "actions", "ephemeral", "storage", "partition"];
        assert!(order.iter().take(shared.len()).eq(shared.iter()), "setup: the declaration order changed, the positional case no longer matches it: {typed}");
        let keyed = serde_json::to_value(keyed).unwrap();
        let values = shared.map(|member| keyed[member].clone());
        // Only these ten members, so the object and the positional case lean on the same defaults for the rest.
        let object: serde_json::Map<_, _> = shared.iter().map(|member| member.to_string()).zip(values.clone()).collect();
        let control = open("keyed", serde_json::json!({"models": [object]}).to_string()).await.unwrap_or_else(|error| panic!("setup: the ten-member object control must open, a later member may have lost its default: {error:?}"));
        control.close_database().await.unwrap();
        assert!(directory.path().join("keyed/notes.sqlite").is_file(), "setup: the keyed object control must store on disk");
        let positional = serde_json::json!({"models": [values]}).to_string();
        // A valid object ahead of the same entry: a check of the first entry alone passes this list.
        let mut lead = object.clone();
        lead.insert("key".into(), "Lead".into());
        let valid = serde_json::json!({"models": [lead, object]}).to_string();
        let pair = open("pair", valid.clone()).await.unwrap_or_else(|error| panic!("setup: the two-object control must open: {error:?}"));
        pair.close_database().await.unwrap();
        assert!(directory.path().join("pair/notes.sqlite").is_file(), "setup: the two-object control must store on disk");
        let trailing = serde_json::json!({"models": [lead, values]}).to_string();
        // Still an object, and the pair control opens: only the missing member can refuse this list.
        let mut bare = object.clone();
        assert!(bare.remove("partition").is_some(), "setup: the second model must have declared a partition to omit");
        let unowned = serde_json::json!({"models": [lead, bare]}).to_string();

        let mut failures = Vec::new();
        let named = [
            ("absent", ""),
            ("object", r#""partition":{"account":null}"#),
            ("repeated", r#""partition":"account","partition":"device""#),
            ("null", r#""partition":null"#),
            ("wrong-case", r#""partition":"Account""#),
            ("unknown", r#""partition":"tenant""#),
            ("boolean", r#""partition":true"#),
            ("number", r#""partition":1"#),
            ("array", r#""partition":["account"]"#),
        ]
        .map(|(case, members)| (case, descriptor(members)));
        for (case, text) in named.into_iter().chain([("positional", positional), ("positional-after-object", trailing), ("absent-after-object", unowned)]) {
            match open(case, text).await {
                Ok(database) => {
                    database.close_database().await.unwrap();
                    failures.push(format!("{case}: unexpected success, expected Invalid"));
                }
                Err(DbError::Invalid { .. }) => {}
                Err(error) => failures.push(format!("{case}: expected Invalid, got {error:?}")),
            }
            let left: Vec<_> = std::fs::read_dir(directory.path().join(case)).unwrap().map(|entry| entry.unwrap().file_name()).collect();
            if !left.is_empty() { failures.push(format!("{case}: left {left:?} in the destination directory")); }
            // A held opening slot also answers Invalid: the next verdict counts only if this opener still opens.
            match open(&format!("{case}-after"), valid.clone()).await {
                Ok(database) => database.close_database().await.unwrap(),
                Err(error) => failures.push(format!("{case}: the same opener then refused the valid pair: {error:?}")),
            }
        }
        assert!(failures.is_empty(), "malformed local partition:\n{}", failures.join("\n"));
    }).await;
}

/// V813: with no session ports and no login, a device-local create saves. The same create on an account or subject model
/// gives `NoSession` at the same epoch, and the handle still saves device rows after each refusal.
/// Not covered: a restricted row left by a refused create, because no restricted read is admitted without a login.
#[tokio::test(flavor = "multi_thread")]
async fn local_creates_without_session_ports_save_device_rows_and_refuse_account_and_subject_rows() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let models: Vec<_> = [("DeviceNote", "device"), ("AccountNote", "account"), ("SubjectNote", "subject")].into_iter().map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let path = directory.path().join("creates.sqlite").to_str().unwrap().to_owned();
        let schema = serde_json::json!({"models": models}).to_string();
        let database = OpenDatabase::new().open(Config { path: Some(path) }, schema, OpenOptions::default(), OpenPorts::default(), None).await.expect("setup: the mixed schema must open without a login");
        let epoch = database.session_epoch();
        // One epoch and one payload for every model: only the declared ownership differs.
        let create = |model: &str| database.create(epoch, model.into(), r#"{"text":"fresh"}"#.into(), "{}".into());
        let cells = || vec![Cell::Text { value: "fresh".into() }];

        let first = create("DeviceNote").await.expect("setup: the device create must save").optimistic_value.expect("setup: local create returned no row");
        let mut expected = vec![(first.id, cells())];
        let mut failures = Vec::new();
        for restricted in ["AccountNote", "SubjectNote"] {
            match create(restricted).await {
                Err(DbError::NoSession { .. }) => {}
                other => failures.push(format!("{restricted} create: expected NoSession, got {:?}", other.map(|_| "a receipt"))),
            }
            match create("DeviceNote").await.map(|receipt| receipt.optimistic_value) {
                Ok(Some(row)) => expected.push((row.id, cells())),
                Ok(None) => failures.push(format!("device create after {restricted}: a receipt without a row")),
                Err(error) => failures.push(format!("device create after {restricted}: {error:?}")),
            }
        }

        // The device list shows that the accepted creates were stored. It says nothing about the restricted models.
        let listed = QuerySpec { model: "DeviceNote".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: Vec::new(), limit: None, offset: None, refresh_on_connect: false };
        match database.read_query(epoch, listed).await {
            Ok(rows) => {
                let mut found: Vec<_> = rows.into_iter().map(|row| (row.id, row.cells)).collect();
                found.sort_by(|left, right| left.0.cmp(&right.0));
                expected.sort_by(|left, right| left.0.cmp(&right.0));
                if found != expected { failures.push(format!("device list: expected {expected:?}, got {found:?}")); }
            }
            Err(error) => failures.push(format!("device list: {error:?}")),
        }
        let current = database.session_epoch();
        if current != epoch { failures.push(format!("epoch changed during the creates: {epoch} became {current}")); }
        database.close_database().await.expect("the database must close normally");
        assert!(failures.is_empty(), "local creates without session ports:\n{}", failures.join("\n"));
    }).await;
}
