use super::fixtures::{booted_store, exec, failed_restore};
use crate::owners::store::StoreOp;

thread_local! { static ORIGIN_QUERIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

fn count_origin_query(event: rusqlite::trace::TraceEvent<'_>) {
    if let rusqlite::trace::TraceEvent::Stmt(_, sql) = event {
        if sql.trim_start().to_ascii_uppercase().starts_with("SELECT") { ORIGIN_QUERIES.with(|count| count.set(count.get() + 1)); }
    }
}

fn origin_work(size: usize) -> usize {
    let (store, _) = booted_store();
    let connection = store.lock();
    for index in 1..=size {
        connection.connection.execute("INSERT INTO op (seq, action_key, status, created_at, since, origin_kind, transfer_id) VALUES (?1, 'messages:upload', 'pending', 0, 0, 'transfer', ?1)", [index as i64]).unwrap();
        connection.connection.execute("INSERT INTO sync_upload (model, row_id, action, status, stage, sent, total, attempts, seq, transfer_id, cycle_id) VALUES ('messages', ?1, 'upload', 'queued', 'prepare', 0, 1, 0, ?2, ?2, 1)", rusqlite::params![format!("r{index}"), index as i64]).unwrap();
    }
    ORIGIN_QUERIES.with(|count| count.set(0));
    connection.connection.trace_v2(rusqlite::trace::TraceEventCodes::SQLITE_TRACE_STMT, Some(count_origin_query));
    let count = super::restore_read::restored_origin_count(&connection.connection).unwrap();
    connection.connection.trace_v2(rusqlite::trace::TraceEventCodes::empty(), None);
    assert_eq!(count, size);
    ORIGIN_QUERIES.with(|queries| queries.get())
}

#[test]
fn store_restore_origins_work_linear() {
    let small = origin_work(2);
    let large = origin_work(40);
    assert_eq!(small, large, "SQL query count must not grow with restored transfers");
}

fn discard(table: &str, key: &str) -> StoreOp {
    StoreOp::DiscardRestoreFailed { table: table.into(), key: key.into() }
}

#[test]
fn store_discard_restore_failed_absent() {
    let (store, _) = booted_store();
    exec(&store, "INSERT INTO restore_failed VALUES ('op', 'kept', 'constraint', '{}')");
    let before = failed_restore(&store);
    store.write_queue_ops(&[discard("op", "missing")]).unwrap();
    assert_eq!(failed_restore(&store), before, "a batch for an absent element changes no row");
}

#[test]
fn store_discard_restore_failed() {
    let (store, _) = booted_store();
    exec(&store, "INSERT INTO restore_failed VALUES ('op', 'first', 'constraint', '{}'), ('op', 'second', 'type', '{}')");
    let report = store.open_report().clone();
    store.write_queue_ops(&[discard("op", "first")]).unwrap();
    let remaining = failed_restore(&store);
    assert_eq!(remaining.iter().map(|row| (row.table.as_str(), row.key.as_str(), row.reason.as_str())).collect::<Vec<_>>(), vec![("op", "second", "type")]);
    assert_eq!(store.open_report(), &report, "the open report does not change after the commit");
}

/// lifecycle.md:519 (D-280): the held abort pair of a multipart debt survives a restart with its Orphan owner.
#[test]
fn store_pending_orphan_owner_round_trip() {
    let db = crate::store::Store::open_models(None, Vec::new(), std::sync::Arc::new(crate::runtime::SystemClock)).unwrap();
    let pending = crate::store::session_state::Pending { credential_digest: "d".into(), request_id: "r".into(), response_key: "k".into(), sequence: 7, path: "/p".into(), body: "{}".into(), document: None, owner: Some(crate::transport::RequestOwner::Orphan { upload_id: "u1".into() }), purpose: crate::transport::NetworkPurpose::Transfer, req_id: 11, renumberings: 0 };
    let inner = db.lock();
    crate::store::session_state::start(&inner.connection, "d").unwrap();
    crate::store::session_state::store_pending(&inner.connection, &pending).unwrap();
    assert_eq!(crate::store::session_state::pending(&inner.connection).unwrap(), Some(pending), "the Orphan owner is read back as stored");
}

/// store.md store_read_intents_held_orphan (D-280): the restore snapshot names the upload of the abort pair Session holds; without an Orphan pending it names none.
#[test]
fn store_read_intents_held_orphan() {
    let db = crate::store::Store::open_models(None, Vec::new(), std::sync::Arc::new(crate::runtime::SystemClock)).unwrap();
    assert_eq!(db.read_restore().unwrap().held_orphan, None, "no pending, no held pair");
    let pending = crate::store::session_state::Pending { credential_digest: "d".into(), request_id: "r".into(), response_key: "k".into(), sequence: 7, path: "/p".into(), body: "{}".into(), document: None, owner: Some(crate::transport::RequestOwner::Orphan { upload_id: "u9".into() }), purpose: crate::transport::NetworkPurpose::Transfer, req_id: 11, renumberings: 0 };
    {
        let inner = db.lock();
        crate::store::session_state::start(&inner.connection, "d").unwrap();
        crate::store::session_state::store_pending(&inner.connection, &pending).unwrap();
    }
    assert_eq!(db.read_restore().unwrap().held_orphan, Some("u9".into()), "the same snapshot names the held pair");
}

/// store_commit_control_reply_and_restart (D-277, store.md): the Control batch written before a restart is read by the restore with the same upload_id and key, in the next epoch.
#[test]
fn store_commit_control_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("control.sqlite");
    let batch = |id: u64, ops: Vec<crate::owners::store::StoreOp>| crate::owners::store::StoreBatch {
        author: crate::owners::contract::BatchAuthor::Transfer, id, stamp: crate::runtime::EpochStamp::Control, rows: Vec::new(), intents: 0, credential: None, ops,
    };
    {
        let store = crate::store::Store::open(&path, std::sync::Arc::new(crate::runtime::SystemClock)).unwrap();
        store.boot(&[super::fixtures::messages_spec(), super::fixtures::items_spec()]).unwrap();
        store.mark_ready();
        let first = batch(1, vec![StoreOp::UploadOrphan { upload_id: "u1".into(), key: "Moment:r1:upload".into() }]);
        store.write_batch(&first, store.files(), None).unwrap();
    }
    let reopened = crate::store::Store::open(&path, std::sync::Arc::new(crate::runtime::SystemClock)).unwrap();
    reopened.boot(&[super::fixtures::messages_spec(), super::fixtures::items_spec()]).unwrap();
    reopened.mark_ready();
    assert_eq!(reopened.read_restore().unwrap().orphans, vec![("u1".to_string(), "Moment:r1:upload".to_string())], "the debt of the abort survives the restart with its key");

    let removal = batch(2, vec![StoreOp::RemoveOrphan { upload_id: "u1".into() }]);
    reopened.write_batch(&removal, reopened.files(), None).unwrap();
    assert!(reopened.read_restore().unwrap().orphans.is_empty(), "RemoveOrphan of the same stamp clears the debt");
}

fn put_upload(store: &crate::store::Store, row_id: &str, action: &str, seq: i64, batch: Option<i64>, fields: Option<&str>) {
    store.lock().connection.execute(
        "INSERT INTO sync_upload (model, row_id, action, status, stage, sent, total, attempts, seq, transfer_id, cycle_id, batch, fields, completed, created_at, inline, size, sha256, mutation_path, mutation_body, on_failure) VALUES ('messages', ?1, ?5, 'queued', 'prepare', 0, 1, 0, ?2, ?2, 1, ?3, ?4, 0, 0, 0, 1, 'x', 'p', '{}', 'keep')",
        rusqlite::params![row_id, seq, batch, fields, action],
    ).unwrap();
}

#[test]
fn store_restores_a_pending_file_step_only_to_its_exact_transfer() {
    use crate::owners::write::{upload::UploadStage, upload_codec::StepsBody, wire::step_request_id};
    use crate::store::session_state::{start, store_pending, Pending};
    use crate::transport::{NetworkPurpose, RequestOwner};

    for stage in [UploadStage::Create, UploadStage::Init, UploadStage::Presign, UploadStage::Complete] {
        let complete = stage == UploadStage::Complete;
        let part = if complete { 0 } else { 1 };
        for (transfer, cycle) in [(2, 1), (1, 1), (2, 2)] {
            let (store, _) = booted_store();
            put_upload(&store, "r", "upload", 2, None, None);
            let steps = StepsBody { multipart: stage != UploadStage::Create, name: "file.jpg".into(), mime: "image/jpeg".into(), signed_variable: "signedId".into(), item: "r".into() }.steps();
            let req_id = step_request_id(transfer, cycle, stage, part);
            {
                let inner = store.lock();
                inner.connection.execute("UPDATE sync_upload SET source = '/source', steps_path = ?1, steps_body = ?2, sent = ?3 WHERE transfer_id = 2", rusqlite::params![steps.path, steps.body, u32::from(complete)]).unwrap();
                start(&inner.connection, "d").unwrap();
                store_pending(&inner.connection, &Pending {
                    credential_digest: "d".into(), request_id: "r".into(), response_key: "key".into(), sequence: 7,
                    path: "/p".into(), body: "{}".into(), document: None, purpose: NetworkPurpose::Transfer, req_id, renumberings: 0,
                    owner: Some(RequestOwner::Transfer { operation_id: 0, item_id: if complete { "messages:r:upload" } else { "r" }.into(), step: stage }),
                }).unwrap();
            }
            let restored = store.read_restore().unwrap();
            let current = restored.transfers.unwrap().into_iter().find(|row| row.transfer_id == 2).unwrap();
            let matches = transfer == 2 && cycle == 1;
            assert_eq!((current.pending_step, restored.transfer_pending_orphan), (matches.then_some(req_id), !matches), "{stage:?}, transfer {transfer}, cycle {cycle}");
        }
    }
}

fn restored_failure(store: &crate::store::Store, row_id: &str) -> Option<String> {
    let restore = store.read_restore().unwrap();
    restore.transfers.unwrap().into_iter().find(|row| row.key == format!("messages:{row_id}:upload")).unwrap().restore_failed
}

/// D-461: a stored upload whose `fields` are not JSON restores as `RestoreFailed`, the other upload restores as it was.
#[test]
fn store_restore_upload_fields_not_json_fails_the_element() {
    let (store, _) = booted_store();
    put_upload(&store, "bad", "upload", 1, None, Some("not json"));
    put_upload(&store, "good", "upload", 2, None, Some("{\"a\":1}"));
    assert!(restored_failure(&store, "bad").is_some(), "the upload with unreadable fields restored as it was written");
    assert_eq!(restored_failure(&store, "good"), None);
}

/// D-461: a group whose stored rule does not parse fails its members, the members of a group with a readable rule restore as they were.
#[test]
fn store_restore_group_rule_not_json_fails_its_members() {
    let (store, _) = booted_store();
    let rule = r#"{"minimum":2,"maximum":10,"items_key":"items","renumber":null,"mutation":{"model":"messages","row_id":"r","action":"upload","keep":true,"path":"p","body":"{}"}}"#;
    store.lock().connection.execute("INSERT INTO sync_upload_batch (batch_id, op_id, joint) VALUES (1, NULL, 'not json'), (2, NULL, ?1)", [rule]).unwrap();
    put_upload(&store, "bad", "upload", 1, Some(1), Some("{}"));
    put_upload(&store, "good", "upload", 2, Some(2), Some("{}"));
    assert!(restored_failure(&store, "bad").is_some(), "the member of a group with an unreadable rule restored as it was written");
    assert_eq!(restored_failure(&store, "good"), None);
}

fn put_split_upload(store: &crate::store::Store, row_id: &str, action: &str, seq: i64, parts: &[(i64, &str)]) {
    put_upload(store, row_id, action, seq, None, None);
    let inner = store.lock();
    for (number, etag) in parts {
        inner.connection.execute("INSERT INTO sync_upload_part (model, row_id, action, number, etag) VALUES ('messages', ?1, ?2, ?3, ?4)", rusqlite::params![row_id, action, number, etag]).unwrap();
    }
}

fn stored_identities(store: &crate::store::Store) -> Vec<(String, String, i64, Vec<(i64, String)>)> {
    let inner = store.lock();
    let rows: Vec<(String, String, i64)> = inner.connection.prepare("SELECT row_id, action, transfer_id FROM sync_upload ORDER BY transfer_id").unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap().collect::<rusqlite::Result<_>>().unwrap();
    rows.into_iter().map(|(row_id, action, transfer)| {
        let parts = inner.connection.prepare("SELECT number, etag FROM sync_upload_part WHERE row_id = ?1 AND action = ?2 ORDER BY number").unwrap().query_map([&row_id, &action], |row| Ok((row.get(0)?, row.get(1)?))).unwrap().collect::<rusqlite::Result<_>>().unwrap();
        (row_id, action, transfer, parts)
    }).collect()
}

/// D-216: a 6.59.7 transfer with a row id suffix at the start of its action reopens under the full row id and the action with its parts; an unaffected transfer and a transfer that owns the target key stay as they were.
#[test]
fn store_boot_upload_identity_split_row_id() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("split.sqlite");
    let specs = [super::fixtures::messages_spec(), super::fixtures::items_spec()];
    {
        let store = crate::store::Store::open(&path, std::sync::Arc::new(crate::runtime::SystemClock)).unwrap();
        store.boot(&specs).unwrap();
        put_split_upload(&store, "c1", "child:update_photo", 1, &[(1, "e1"), (2, "e2")]);
        put_split_upload(&store, "a", "b:c:upload", 2, &[(1, "m1")]);
        put_split_upload(&store, "c2", "upload", 3, &[(1, "n1")]);
        put_split_upload(&store, "c3", "child:upload", 4, &[(1, "old")]);
        put_split_upload(&store, "c3:child", "upload", 5, &[(1, "own")]);
    }
    let expected = vec![
        ("a:b:c".to_string(), "upload".to_string(), 2, vec![(1, "m1".to_string())]),
        ("c1:child".to_string(), "update_photo".to_string(), 1, vec![(1, "e1".to_string()), (2, "e2".to_string())]),
        ("c2".to_string(), "upload".to_string(), 3, vec![(1, "n1".to_string())]),
        ("c3".to_string(), "child:upload".to_string(), 4, vec![(1, "old".to_string())]),
        ("c3:child".to_string(), "upload".to_string(), 5, vec![(1, "own".to_string())]),
    ];
    let identities = |round: usize| {
        let store = crate::store::Store::open(&path, std::sync::Arc::new(crate::runtime::SystemClock)).unwrap();
        store.boot(&specs).unwrap();
        let mut found = stored_identities(&store);
        found.sort_by(|left, right| (&left.0, &left.1).cmp(&(&right.0, &right.1)));
        assert_eq!(found, expected, "boot {round}");
    };
    identities(1);
    identities(2);
}

/// P-DATA-23, D-216: a transfer, its parts and the abort debts saved under a temporary id whose row landed reopen under the real id with its colon; the transfer of the row `temp:child` and its debt stay.
#[test]
fn store_boot_upload_keys_follow_the_landed_row_id() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("alias.sqlite");
    let specs = [super::fixtures::messages_spec(), super::fixtures::items_spec()];
    let temp = crate::identity::RowId::generate_temp(None).as_str().to_string();
    let neighbor = format!("{temp}:child");
    {
        let store = crate::store::Store::open(&path, std::sync::Arc::new(crate::runtime::SystemClock)).unwrap();
        store.boot(&specs).unwrap();
        put_split_upload(&store, &temp, "upload", 11, &[(1, "own-etag")]);
        put_split_upload(&store, &neighbor, "upload", 12, &[(1, "neighbor-etag")]);
        let inner = store.lock();
        inner.connection.execute("INSERT INTO row_alias (model, temp, real) VALUES ('messages', ?1, 'm:1')", [&temp]).unwrap();
        inner.connection.execute("INSERT INTO upload_orphan (upload_id, key) VALUES ('orphan-own', ?1), ('orphan-lone', ?2), ('orphan-neighbor', ?3)", [format!("messages:{temp}:upload"), format!("messages:{temp}:update_photo"), format!("messages:{neighbor}:upload")]).unwrap();
    }
    let expected_identities = vec![
        ("m:1".to_string(), "upload".to_string(), 11, vec![(1, "own-etag".to_string())]),
        (neighbor.clone(), "upload".to_string(), 12, vec![(1, "neighbor-etag".to_string())]),
    ];
    let expected_orphans = vec![
        ("orphan-lone".to_string(), "messages:m:1:update_photo".to_string()),
        ("orphan-neighbor".to_string(), format!("messages:{neighbor}:upload")),
        ("orphan-own".to_string(), "messages:m:1:upload".to_string()),
    ];
    for round in 1..=2 {
        let store = crate::store::Store::open(&path, std::sync::Arc::new(crate::runtime::SystemClock)).unwrap();
        store.boot(&specs).unwrap();
        let identities = stored_identities(&store);
        let orphans: Vec<(String, String)> = store.lock().connection.prepare("SELECT upload_id, key FROM upload_orphan ORDER BY upload_id").unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap().collect::<rusqlite::Result<_>>().unwrap();
        assert_eq!((identities, orphans), (expected_identities.clone(), expected_orphans.clone()), "boot {round}");
    }
}
