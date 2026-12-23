use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::store::ddl::{fingerprint, fts_tables, manifest_stamp, manifest_write, FieldPlan, REVISION_SEQ_KEY};
use crate::store::files::{clear_all, clear_model};
use crate::identity::ListKey;
use crate::store::nodes::read_trees;
use crate::store::operation::{delete_operation, quarantine_add, read_value, QuarantineReason};
use crate::owners::write::operation_status::Operation;
use crate::schema::MergeRule;
use crate::store::sync_state::clear_sync;

use super::rows::fetch_stored;
use super::shape::leaf_value;
use super::{save_pending, Inner, ModelInfo, Store, StoreError, StoreEvent};
use crate::store::session_state::{self, Pending};

pub(crate) struct ResetCommitted<'a> {
    store: &'a Store,
    ticket: Option<u64>,
    revision: i64,
    models: Option<Vec<String>>,
}

impl ResetCommitted<'_> {
    pub(crate) fn run(mut self) {
        self.announce();
    }

    fn announce(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            let event = StoreEvent::Reset { revision: self.revision, models: self.models.clone() };
            self.store.line.run(ticket, || self.store.announce(event));
        }
    }
}

impl Drop for ResetCommitted<'_> {
    fn drop(&mut self) { self.announce(); }
}

fn like_pattern(prefix: &str) -> String {
    let mut pattern = String::new();
    for character in prefix.chars() {
        if matches!(character, '%' | '_' | '\\') {
            pattern.push('\\');
        }
        pattern.push(character);
    }
    pattern.push('%');
    pattern
}

pub(crate) fn write_intent(connection: &Connection, mode: &str, now: i64) -> Result<(), StoreError> {
    let transaction = connection.unchecked_transaction()?;
    write_intent_in_transaction(&transaction, mode, now)?;
    transaction.commit()?;
    Ok(())
}

pub(crate) fn write_intent_in_transaction(connection: &Connection, mode: &str, now: i64) -> Result<(), StoreError> {
    clear_intent(connection)?;
    connection.execute(include_str!("sql/reset/write_intent_insert_reset_intent.sql"), params![mode, now])?;
    Ok(())
}

fn bump_revision(connection: &Connection) -> Result<i64, StoreError> {
    let current = super::rows::read_revision(connection)?;
    manifest_write(connection, REVISION_SEQ_KEY, &(current + 1).to_string())?;
    Ok(current + 1)
}

/// The values of `reset_intent.mode` the writer writes: any other record is dropped by `Boot` with the cache (D-452).
pub(crate) const END_MODES: [&str; 3] = ["account", "session_end", "cloud_session_end"];

pub(crate) fn pending_intent(connection: &Connection) -> Result<Option<String>, StoreError> {
    Ok(connection.query_row(include_str!("sql/reset/pending_intent.sql"), [], |row| row.get(0)).optional()?)
}

pub(crate) fn clear_intent(connection: &Connection) -> Result<(), StoreError> {
    connection.execute(include_str!("sql/reset/clear_intent_delete_reset_intent.sql"), [])?;
    Ok(())
}

pub(crate) fn row_tables(connection: &Connection) -> Result<Vec<String>, StoreError> {
    let mut statement = connection.prepare(
        include_str!("sql/reset/row_tables.sql"),
    )?;
    let names = statement.query_map([], |row| row.get(0))?;
    Ok(names.collect::<Result<_, _>>()?)
}

fn clear_cloud_cache(connection: &Connection, model: Option<&str>) -> Result<(), StoreError> {
    let present: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cloud_record')", [], |row| row.get(0))?;
    if !present { return Ok(()); }
    connection.execute(include_str!("sql/reset/clear_cloud_progress.sql"), params![model])?;
    connection.execute(include_str!("sql/reset/clear_cloud_records.sql"), params![model])?;
    connection.execute(include_str!("sql/reset/clear_cloud_fields.sql"), params![model])?;
    Ok(())
}

pub(crate) fn wipe_model_cache(connection: &Connection, model: &str, table: &str, drop_table: bool, persisted: bool) -> Result<(), StoreError> {
    if persisted { clear_cloud_cache(connection, Some(model))?; }
    let children: Vec<String> = row_tables(connection)?.into_iter().filter(|name| name.starts_with(&format!("{table}__"))).collect();
    for name in fts_tables(connection)?.iter().filter(|name| **name == format!("fts_{table}")) {
        connection.execute_batch(&format!("{} {name}", if drop_table { include_str!("sql/reset/wipe_model_cache_drop_table_if.sql") } else { include_str!("sql/reset/wipe_model_cache_delete_from.sql") }))?;
    }
    for name in children.iter().map(String::as_str).chain([table]) {
        if drop_table {
            connection.execute_batch(&format!(include_str!("sql/reset/wipe_model_cache_drop_table_name.sql"), name = name))?;
        } else {
            connection.execute_batch(&format!(include_str!("sql/reset/wipe_model_cache_delete_name.sql"), name = name))?;
        }
    }
    connection.execute(include_str!("sql/reset/wipe_model_cache_delete_scope_member.sql"), params![model])?;
    connection.execute(include_str!("sql/reset/wipe_model_cache_delete_scope_revision.sql"), params![model])?;
    clear_model(connection, model)?;
    connection.execute(include_str!("sql/reset/wipe_model_cache_delete_tombstone.sql"), params![model])?;
    connection.execute(include_str!("sql/reset/wipe_model_cache_delete_reread_owed.sql"), params![model])?;
    connection.execute(include_str!("sql/reset/wipe_model_cache_delete_local_pending.sql"), params![model])?;
    connection.execute(include_str!("sql/reset/wipe_model_cache_delete_window_marker.sql"), params![like_pattern(ListKey::compose(&[model]).as_str())])?;
    connection.execute(include_str!("sql/reset/wipe_model_cache_delete_query_window.sql"), params![like_pattern(ListKey::compose(&[model]).as_str())])?;
    Ok(())
}

pub(crate) fn retire_operations(connection: &Connection, models: Option<&[String]>, quarantined: Option<QuarantineReason>) -> Result<(), StoreError> {
    let open: Vec<(i64, String)> = connection.prepare(include_str!("sql/reset/retire_operations_select_op.sql"))?.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect::<Result<_, _>>()?;
    for (seq, action_key) in open {
        let owner = Operation::split_action_key(&action_key).map(|(owner, _)| owner).unwrap_or_default();
        if models.is_some_and(|models| !models.contains(&owner)) {
            continue;
        }
        if let Some(reason) = quarantined {
            let input = read_value(connection, seq, "input")?.unwrap_or(serde_json::Value::Null);
            quarantine_add(connection, Some(&owner), &input, reason)?;
        }
        delete_operation(connection, seq)?;
    }
    match models {
        Some(models) => models.iter().try_for_each(|model| -> Result<(), rusqlite::Error> {
            connection.execute(include_str!("sql/reset/retire_operations_delete_outcome_of_model.sql"), params![model])?;
            clear_sync(connection, Some(model))
        })?,
        None => {
            connection.execute(include_str!("sql/reset/retire_operations_delete_outcome.sql"), [])?;
            connection.execute(include_str!("sql/reset/retire_operations_delete_sync_upload_batch.sql"), [])?;
            clear_sync(connection, None)?;
        }
    }
    Ok(())
}

pub(crate) fn wipe_all_cache(connection: &Connection, drop_tables: bool) -> Result<(), StoreError> {
    clear_cloud_cache(connection, None)?;
    for name in fts_tables(connection)? {
        connection.execute_batch(&format!("{} {name}", if drop_tables { include_str!("sql/reset/wipe_model_cache_drop_table_if.sql") } else { include_str!("sql/reset/wipe_model_cache_delete_from.sql") }))?;
    }
    for table in row_tables(connection)?.into_iter().filter(|table| table != "row_sync") {
        if drop_tables {
            connection.execute_batch(&format!(include_str!("sql/reset/wipe_all_cache_drop_table_table.sql"), table = table))?;
        } else {
            connection.execute_batch(&format!(include_str!("sql/reset/wipe_all_cache_delete_table.sql"), table = table))?;
        }
    }
    connection.execute_batch(include_str!("sql/reset/wipe_all_cache_delete_scope_member.sql"))?;
    clear_sync(connection, None)?;
    clear_all(connection)?;
    connection.execute("DELETE FROM prepared_cache", [])?;
    Ok(())
}

pub(crate) fn models_to_reset(models: &BTreeMap<String, ModelInfo>, changed: &[String]) -> Vec<String> {
    let mut reset: BTreeSet<String> = changed.iter().cloned().collect();
    if changed.iter().any(|model| models.get(model).is_none_or(|info| !info.spec.is_local())) {
        reset.extend(models.iter().filter(|(_, info)| !info.spec.is_memory() && !info.spec.is_local()).map(|(key, _)| key.clone()));
    }
    reset.into_iter().collect()
}

pub(crate) struct PendingValue {
    model: String,
    row_id: String,
    path: String,
    value: Value,
}

fn local_paths(info: &ModelInfo) -> Vec<String> {
    let mut paths = Vec::new();
    for field in &info.spec.fields {
        match &field.merge {
            Some(MergeRule::Local) => paths.push(field.name.clone()),
            Some(rule) => paths.extend(rule.local_keys().map(|key| format!("{}.{key}", field.name))),
            None => {}
        }
    }
    paths
}

pub(crate) fn stash_local_values(connection: &Connection, models: &BTreeMap<String, ModelInfo>, reset: &[String], changed: &[String]) -> Result<Vec<PendingValue>, StoreError> {
    let tables = row_tables(connection)?;
    let mut stash = Vec::new();
    for model in reset {
        let Some(info) = models.get(model).filter(|info| !info.spec.is_local()) else { continue };
        for (owner, value) in read_trees(connection, "local_pending", &["model", "row_id", "path"], "model = ?1", &[rusqlite::types::Value::Text(model.clone())])? {
            if let [_, rusqlite::types::Value::Text(row_id), rusqlite::types::Value::Text(path)] = owner.as_slice() {
                stash.push(PendingValue { model: model.clone(), row_id: row_id.clone(), path: path.clone(), value });
            }
        }
        stash_row_locals(connection, (model, info), &tables, changed.contains(model), &mut stash)?;
    }
    Ok(stash)
}

/// The `local: true` values in the stored rows of a server model; `surviving` reads a table of an unknown layout by its matching columns only.
pub(crate) fn stash_row_locals(connection: &Connection, (model, info): (&str, &ModelInfo), tables: &[String], surviving: bool, stash: &mut Vec<PendingValue>) -> Result<(), StoreError> {
    let paths = local_paths(info);
    if info.spec.is_local() || paths.is_empty() || !tables.contains(&info.table) {
        return Ok(());
    }
    if surviving {
        return stash_surviving_columns(connection, info, model, &paths, stash);
    }
    let ids: Vec<String> = connection.prepare(&format!(include_str!("sql/reset/stash_local_values.sql"), info.table))?.query_map([], |row| row.get(0))?.collect::<Result<_, _>>()?;
    for (id, stored) in fetch_stored(connection, info, &ids, false)? {
        for path in &paths {
            let found = match path.split_once('.') {
                None => stored.row.get(path),
                Some((name, key)) => stored.row.get(name).and_then(|object| object.get(key)),
            };
            if let Some(value) = found.filter(|value| !value.is_null()) {
                stash.push(PendingValue { model: model.to_string(), row_id: id.clone(), path: path.clone(), value: value.clone() });
            }
        }
    }
    Ok(())
}

fn stash_surviving_columns(connection: &Connection, info: &ModelInfo, model: &str, paths: &[String], stash: &mut Vec<PendingValue>) -> Result<(), StoreError> {
    let columns: BTreeMap<String, String> = connection
        .prepare(&format!(include_str!("sql/reset/stash_surviving_columns_select_pragma_table_info.sql"), info.table))?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for plan in &info.layout.fields {
        let FieldPlan::Leaf { field, leaf } = plan else { continue };
        if !paths.contains(field) || columns.get(&leaf.column).is_none_or(|declared| !declared.eq_ignore_ascii_case(leaf.ty.as_sql())) {
            continue;
        }
        let mut statement = connection.prepare(&format!(include_str!("sql/reset/stash_surviving_columns_select_table.sql"), column = crate::store::ddl::sql_ident(&leaf.column), table = info.table))?;
        let cells = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, rusqlite::types::Value>(1)?)))?;
        for cell in cells {
            let (row_id, cell) = cell?;
            if let Some(value) = leaf_value(leaf, Some(&cell)) {
                stash.push(PendingValue { model: model.to_string(), row_id, path: field.clone(), value });
            }
        }
    }
    Ok(())
}

pub(crate) fn restore_local_values(connection: &Connection, stash: &[PendingValue]) -> Result<(), StoreError> {
    stash.iter().try_for_each(|item| save_pending(connection, &item.model, &item.row_id, &item.path, &item.value))
}

pub(crate) fn current_fingerprints(inner: &Inner) -> Result<BTreeMap<String, String>, StoreError> {
    inner.models.iter().filter(|(_, info)| !info.spec.is_memory()).map(|(key, info)| Ok((key.clone(), fingerprint(&info.spec)?))).collect()
}

pub(crate) fn finish_interrupted_reset(inner: &mut Inner) -> Result<bool, StoreError> {
    let Some(mode) = pending_intent(inner.connection.live()?)? else { return Ok(false) };
    let transaction = inner.connection.live()?.unchecked_transaction()?;
    wipe_all_cache(&transaction, true)?;
    transaction.execute_batch(include_str!("sql/reset/clear_row_alias.sql"))?;
    retire_operations(&transaction, None, None)?;
    if mode == "session_end" || mode == "cloud_session_end" { transaction.execute_batch(include_str!("sql/reset/erase_account.sql"))?; }
    if mode == "cloud_session_end" { reset_session_cloud(&transaction)?; }
    session_state::remove_resume_answer(&transaction)?;
    manifest_stamp(&transaction, &current_fingerprints(inner)?)?;
    clear_intent(&transaction)?;
    transaction.commit()?;
    Ok(true)
}

fn reset_session_cloud(transaction: &rusqlite::Transaction<'_>) -> Result<(), StoreError> {
    if let Some(domain) = crate::store::ddl::manifest_read(transaction, "cloud_domain")? {
        super::cloud::reset(transaction, &domain)?;
    }
    Ok(())
}

impl Store {
    #[cfg(test)]
    pub fn reset_intent(&self) -> Result<Option<String>, StoreError> {
        let inner = self.lock();
        pending_intent(&inner.connection)
    }
}

const SAVED_EPOCH_KEY: &str = "saved_epoch";
const SAVED_GENERATION_KEY: &str = "saved_generation";

/// The first 8 bytes of the stored credential digest: the identity the owners compare.
pub(crate) fn identity_of(digest: &str) -> Option<u64> {
    u64::from_str_radix(digest.get(..16)?, 16).ok()
}

impl Store {
    /// `saved_epoch`, `saved_generation`, the identity of the stored session and its authentication phase, read at open.
    pub(crate) fn saved(&self) -> Result<(u64, u64, Option<u64>, bool), StoreError> {
        let inner = self.lock();
        let read = |key: &str| -> Result<u64, StoreError> {
            match crate::store::ddl::manifest_read(inner.connection.live()?, key)? {
                None => Ok(0),
                Some(value) => value.parse().map_err(|_| StoreError::CorruptManifest(format!("{key} = {value:?} is not a u64"))),
            }
        };
        let session = crate::store::session_state::session(inner.connection.live()?)?.filter(|session| session.sequence > 0);
        let identity = session.as_ref().and_then(|session| identity_of(&session.credential_digest));
        let pending_authentication = identity.is_some() && session.is_some_and(|session| session.pending_authentication);
        Ok((read(SAVED_EPOCH_KEY)?, read(SAVED_GENERATION_KEY)?, identity, pending_authentication))
    }

    /// The effect `SavePublished`.
    pub(crate) fn save_published(&self, epoch: u64, generation: u64) -> Result<(), StoreError> {
        let inner = self.lock();
        let transaction = inner.connection.live()?.unchecked_transaction()?;
        manifest_write(&transaction, SAVED_EPOCH_KEY, &epoch.to_string())?;
        manifest_write(&transaction, SAVED_GENERATION_KEY, &generation.to_string())?;
        transaction.commit()?;
        Ok(())
    }

    /// The effect `EraseAccount`: the data of the account goes in one transaction. Returns the new revision.
    pub(crate) fn erase_account(&self, generation: crate::identity::Generation, erase_encrypted: bool, session_cloud: bool) -> Result<i64, StoreError> {
        let readers = self.models.write().unwrap_or_else(|error| error.into_inner());
        let mut inner = self.lock();
        let reset_cloud = erase_encrypted && session_cloud;
        if reset_cloud {
            if let Some(attachment) = &mut inner.cloud_scope { attachment.mode = super::CloudAttachmentMode::Erased; }
        }
        inner.generation = generation;
        self.generation_now.store(generation.value(), std::sync::atomic::Ordering::SeqCst);
        let now = inner.now_ms();
        write_intent(inner.connection.live()?, if reset_cloud { "cloud_session_end" } else if erase_encrypted { "session_end" } else { "account" }, now)?;
        let transaction = inner.connection.live()?.unchecked_transaction()?;
        wipe_all_cache(&transaction, false)?;
        transaction.execute_batch(include_str!("sql/reset/clear_row_alias.sql"))?;
        retire_operations(&transaction, None, None)?;
        session_state::remove_resume_answer(&transaction)?;
        if erase_encrypted {
            transaction.execute_batch(include_str!("sql/reset/erase_account.sql"))?;
        }
        if reset_cloud { reset_session_cloud(&transaction)?; }
        manifest_stamp(&transaction, &current_fingerprints(&inner)?)?;
        let revision = bump_revision(&transaction)?;
        clear_intent(&transaction)?;
        let mut snapshot = self.overlays.next(revision - 1, true).ok_or_else(|| StoreError::Constraint("overlay revision is unavailable".into()))?;
        snapshot.clear_models();
        let journal = self.context.changed.prepare_reset(revision);
        self.overlays.commit(snapshot, transaction)?;
        journal.finish();
        self.publish_revision(revision);
        *inner.poison.lock().unwrap_or_else(|error| error.into_inner()) = None;
        drop(readers);
        let event = StoreEvent::Reset { revision, models: None };
        if let Some(log) = self.commit_log.get() { log(&event); }
        let ticket = self.line.ticket();
        drop(inner);
        let committed = ResetCommitted { store: self, ticket: Some(ticket), revision, models: None };
        self.files().remove_all()?;
        committed.run();
        Ok(revision)
    }

}

/// A write of the effect `Write` to `encrypted_*`, resolved by the executor: strings and numbers as the tables hold them.
pub(crate) enum RowOp {
    PutPending(Pending),
    RemovePending,
    PutResumeAnswer(crate::owners::session::SessionAnswer),
    RemoveResumeAnswer,
    RemoveSession,
    PutAnswer { request_id: u64, operation: Option<i64>, answer: session_state::StoredAnswer },
    RemoveAnswer { request_id: u64 },
    ReleasePendingOwner { request_id: u64 },
    ReleaseInit { request_id: u64 },
    /// `digest = None` keeps the stored digest, `sequence = None` keeps the stored sequence.
    PutSession { digest: Option<String>, sequence: Option<i64> },
    SetSessionAuthentication { pending: bool },
    PutCloudApplication { key: String, credential_digest: String },
    DiscardRestoreFailed { table: String, key: String },
}

pub(crate) fn row_op(op: &crate::owners::store::StoreOp) -> Option<RowOp> {
    use crate::owners::store::StoreOp;
    Some(match op {
        StoreOp::Pending { pending, credential_digest, wire_id, response_key } => RowOp::PutPending(Pending {
            credential_digest: credential_digest.clone(),
            request_id: wire_id.clone(),
            response_key: response_key.clone(),
            sequence: i64::try_from(pending.sequence).unwrap_or(i64::MAX),
            path: pending.path.clone(),
            body: pending.body.clone(),
            document: pending.document.clone(),
            owner: pending.owner.clone(),
            purpose: if pending.purpose == 0 { crate::transport::NetworkPurpose::Standard } else { crate::transport::NetworkPurpose::Transfer },
            req_id: pending.request_id,
            renumberings: pending.renumberings,
        }),
        StoreOp::RemovePending => RowOp::RemovePending,
        StoreOp::ResumeAnswer { answer } => RowOp::PutResumeAnswer(answer.clone()),
        StoreOp::RemoveResumeAnswer => RowOp::RemoveResumeAnswer,
        StoreOp::EraseSession => RowOp::RemoveSession,
        StoreOp::Answer { request_id, operation, result } => RowOp::PutAnswer { request_id: *request_id, operation: *operation, answer: result.clone() },
        StoreOp::RemoveAnswer { request_id } => RowOp::RemoveAnswer { request_id: *request_id },
        StoreOp::ReleasePendingOwner { request_id } => RowOp::ReleasePendingOwner { request_id: *request_id },
        StoreOp::ReleaseInit { request_id } => RowOp::ReleaseInit { request_id: *request_id },
        StoreOp::DiscardRestoreFailed { table, key } => RowOp::DiscardRestoreFailed { table: table.clone(), key: key.clone() },
        StoreOp::Session { digest, sequence } => RowOp::PutSession { digest: digest.clone(), sequence: sequence.map(|sequence| i64::try_from(sequence).unwrap_or(i64::MAX)) },
        StoreOp::SetSessionAuthentication { pending } => RowOp::SetSessionAuthentication { pending: *pending },
        StoreOp::CloudApplication { key, credential_digest } => RowOp::PutCloudApplication { key: key.clone(), credential_digest: credential_digest.clone() },
        _ => return None,
    })
}

pub(super) fn apply_row_ops(transaction: &Connection, ops: Vec<RowOp>) -> Result<(), StoreError> {
    for op in ops {
        match op {
            RowOp::PutPending(pending) => {
                transaction.execute(include_str!("sql/reset/apply_row_ops_delete_encrypted_pending.sql"), [])?;
                session_state::store_pending(transaction, &pending)?;
            }
            RowOp::RemovePending => { transaction.execute(include_str!("sql/reset/apply_row_ops_delete_encrypted_pending.sql"), [])?; }
            RowOp::PutResumeAnswer(answer) => session_state::store_resume_answer(transaction, &answer)?,
            RowOp::RemoveResumeAnswer => session_state::remove_resume_answer(transaction)?,
            RowOp::RemoveSession => { transaction.execute(include_str!("sql/reset/apply_row_ops_delete_encrypted_session.sql"), [])?; session_state::remove_resume_answer(transaction)?; }
            RowOp::PutAnswer { request_id, operation, answer } => session_state::store_answer(transaction, request_id, operation, &answer)?,
            RowOp::RemoveAnswer { request_id } => session_state::remove_answer(transaction, request_id)?,
            RowOp::ReleasePendingOwner { request_id } => session_state::release_pending_owner(transaction, request_id)?,
            RowOp::ReleaseInit { request_id } => session_state::release_init(transaction, request_id)?,
            RowOp::DiscardRestoreFailed { table, key } => { transaction.execute(include_str!("sql/reset/apply_row_ops_delete_restore_failed.sql"), params![table, key])?; }
            RowOp::PutCloudApplication { key, credential_digest } => {
                crate::store::ddl::manifest_write(transaction, "cloud_application_key", &key)?;
                crate::store::ddl::manifest_write(transaction, "cloud_application_credential", &credential_digest)?;
            }
            RowOp::SetSessionAuthentication { pending } => {
                if transaction.execute(include_str!("sql/reset/apply_row_ops_set_session_authentication.sql"), [pending])? == 0 { return Err(rusqlite::Error::QueryReturnedNoRows.into()); }
            }
            RowOp::PutSession { digest, sequence } => {
                let stored = session_state::session(transaction)?;
                let digest = digest.or_else(|| stored.as_ref().map(|session| session.credential_digest.clone())).ok_or(rusqlite::Error::QueryReturnedNoRows)?;
                let sequence = sequence.or_else(|| stored.as_ref().map(|session| session.sequence)).unwrap_or(0);
                transaction.execute(
                    include_str!("sql/reset/apply_row_ops_insert_encrypted_session.sql"),
                    params![digest, sequence],
                )?;
            }
        }
    }
    Ok(())
}
