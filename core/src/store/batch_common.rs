use crate::store::CommitResult;
use crate::owners::store::StoreOp;

use super::file_write::PreparedFile;
use super::row_write::RowWrite;
use super::StoreError;

pub(super) fn apply_common(writer: &mut RowWrite<'_>, op: &StoreOp, index: usize, files: &[PreparedFile], results: &mut Vec<CommitResult>, source: crate::schema::RowSource) -> Result<bool, StoreError> {
    match op {
        StoreOp::JournalSessionEnd => super::reset::write_intent_in_transaction(writer.connection, "session_end", writer.now)?,
        StoreOp::Rows { model, rows } | StoreOp::LocalRows { model, rows } => {
            let source = if matches!(op, StoreOp::LocalRows { .. }) { crate::schema::RowSource::Local } else { source };
            let ids: Vec<String> = rows.iter().map(|row| row.row_id.clone()).collect();
            writer.prefetch(model, &ids, &writer.closing.clone())?;
            let answer = matches!(op, StoreOp::Rows { .. });
            for row in rows {
                let written = if answer { writer.upsert_answer(model, row, source)? } else { writer.upsert(model, row, source)? };
                if let Some(result) = written { results.push(result); }
            }
        }
        StoreOp::RemoveRows { model, ids } => {
            for id in ids { results.push(writer.remove(model, id)?); }
        }
        StoreOp::RemoveServerRows { model, ids } => {
            for id in ids { results.push(writer.remove_server(model, id)?); }
        }
        StoreOp::ExpireRow { model, row_id, write_revision } => {
            let expected = i64::try_from(*write_revision).ok();
            if writer.stored(model, row_id)?.is_some_and(|row| Some(row.revision) == expected) { results.push(writer.expire(model, row_id)?); }
        }
        StoreOp::LocalPending { model, rows } => results.push(writer.local_pending(model, rows)?),
        StoreOp::LocalFields { model, row_id, values } => {
            let stored = writer.stored(model, row_id)?;
            let Some(stored) = stored else { return Err(StoreError::Constraint(format!("local fields of a row that is not stored: {model}:{row_id}"))) };
            let mut row = stored.row;
            let fields: serde_json::Map<String, serde_json::Value> = serde_json::from_str(values)?;
            for (name, value) in fields { join_local(&mut row, name, value); }
            let joined = crate::owners::store::RowValue { row_id: row_id.clone(), values: serde_json::Value::Object(row).to_string() };
            if let Some(result) = writer.upsert(model, &joined, crate::schema::RowSource::Local)? { results.push(result); }
        }
        StoreOp::StaleFamilies { families } => results.push(writer.stale_families(families)?),
        StoreOp::MarkStale { models, keys, kept } => super::windows::mark_stale(writer.connection, models, kept, &super::windows::query_window_keys(writer.connection, writer.models, keys)?)?,
        StoreOp::Numbers { model, row_id, writes } => {
            if let Some(result) = writer.numbers(model, row_id, writes)? { results.push(result); }
        }
        StoreOp::RemoveIntent { op_id } => {
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            results.push(writer.transitions(vec![crate::store::OperationTransition::Close { seq, status: crate::owners::write::operation_status::OperationStatus::Committed }])?);
        }
        StoreOp::MarkError { op_id, error } => {
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            let transition = match error {
                Some(message) => crate::store::OperationTransition::Fail { seq, status: crate::owners::write::operation_status::OperationStatus::Failed, failure: crate::owners::write::failure::parse(message) },
                None => crate::store::OperationTransition::Retry { seq },
            };
            results.push(writer.transitions(vec![transition])?);
        }
        StoreOp::MarkUnconfirmed { op_id } => {
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            results.push(writer.transitions(vec![crate::store::OperationTransition::Unconfirmed { seq }])?);
        }
        StoreOp::Consent { op_id, key, cycle_id, uploads } => {
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            let cycle_id = i64::try_from(*cycle_id).map_err(|_| StoreError::Constraint("cycle id is too large".into()))?;
            let uploads = uploads.iter().map(|&(transfer_id, cycle_id)| Ok((i64::try_from(transfer_id)?, i64::try_from(cycle_id)?))).collect::<Result<Vec<_>, std::num::TryFromIntError>>().map_err(|_| StoreError::Constraint("upload id or cycle is too large".into()))?;
            results.push(writer.transitions(vec![crate::store::OperationTransition::Consent { seq, key: key.clone(), cycle_id, uploads }])?);
        }
        StoreOp::ReplaceConsented { op_id, cycle_id } => {
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            let cycle_id = i64::try_from(*cycle_id).map_err(|_| StoreError::Constraint("cycle id is too large".into()))?;
            results.push(writer.transitions(vec![crate::store::OperationTransition::ReplaceConsented { seq, cycle_id }])?);
        }
        StoreOp::Attempt { op_id, attempts, cycle_id, cause } => {
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            let cycle_id = i64::try_from(*cycle_id).map_err(|_| StoreError::Constraint("cycle id is too large".into()))?;
            results.push(writer.transitions(vec![crate::store::OperationTransition::Attempt { seq, attempts: i64::from(*attempts), cycle_id, cause: *cause }])?);
        }
        StoreOp::Cause { op_id, cause } => {
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            let (kind, limit) = cause.and_then(|cause| cause.cause_columns()).map_or((None, None), |(kind, limit)| (Some(kind), Some(limit)));
            let written = writer.connection.execute(include_str!("sql/batch_common/op_cause.sql"), rusqlite::params![seq, kind, limit])?;
            let mut result = crate::store::CommitResult::noop(uuid::Uuid::new_v4());
            super::apply::acknowledge(writer.connection, &mut result, seq, written)?;
            results.push(result);
        }
        StoreOp::Requeue { op_id } => {
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            results.push(writer.transitions(vec![crate::store::OperationTransition::Requeue { seq }])?);
        }
        StoreOp::Pending { pending, .. } => {
            let owner = match pending.owner { Some(crate::transport::RequestOwner::Operation { seq }) => Some(seq), _ => None };
            if let Some(seq) = owner {
                use rusqlite::OptionalExtension;
                if writer.connection.query_row(include_str!("sql/batch_common/op_exists.sql"), [seq], |_| Ok(())).optional()?.is_none() {
                    return Err(StoreError::Constraint("the operation of the request was removed".into()));
                }
            }
            if let Some(seq) = owner { freeze_receipt(writer.connection, seq, pending.document.as_ref().unwrap_or(&pending.body))?; }
            if let Some(row) = super::reset::row_op(op) { super::reset::apply_row_ops(writer.connection, vec![row])?; }
            if let Some(seq) = owner { results.push(writer.transitions(vec![crate::store::OperationTransition::Sending { seq }])?); }
        }
        StoreOp::Planned { effects } => results.push(super::intent_write::planned(writer, effects)?),
        StoreOp::IntentOrigin { op_id, origin } => {
            let written = super::upload_ops::put_intent_origin(writer.connection, *op_id, origin)?;
            let mut result = crate::store::CommitResult::noop(uuid::Uuid::new_v4());
            super::apply::acknowledge(writer.connection, &mut result, i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?, usize::from(written))?;
            results.push(result);
        }
        StoreOp::Show { .. } => {}
        StoreOp::Intent { op_id, model, row_id, action, payload, effects, origin, attempts, cycle_id, created_at } => {
            let targeted = matches!(origin, crate::owners::store::IntentOrigin::Api) && action != "create" && action != "destroy" && row_id != crate::schema::SINGLETON;
            if targeted && removed_by_server(writer, model, row_id)? {
                results.push(refused_intent(writer, model, (*op_id, *cycle_id))?);
                return Ok(true);
            }
            results.push(super::intent_write::intent(writer, *op_id, (model, row_id, action), payload, effects, (false, *created_at))?);
            if !super::upload_ops::put_intent_origin(writer.connection, *op_id, origin)? { return Err(StoreError::Constraint("the intent was not written".into())); }
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            let cycle_id = i64::try_from(*cycle_id).map_err(|_| StoreError::Constraint("cycle id is too large".into()))?;
            if writer.connection.execute(include_str!("sql/batch_common/intent_attempts.sql"), rusqlite::params![seq, i64::from(*attempts), cycle_id])? != 1 { return Err(StoreError::Constraint("the intent was not written".into())); }
        }
        StoreOp::Effects { op_id, model, row_id, action, payload, effects, created_at } => {
            use rusqlite::OptionalExtension;
            let seq = i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
            let state: Option<String> = writer.connection.query_row("SELECT intent_state FROM op WHERE seq = ?1", [seq], |row| row.get(0)).optional()?;
            if state.as_deref() == Some("ready") { return Err(StoreError::Constraint("operation already has an intent".into())); }
            results.push(super::intent_write::intent(writer, *op_id, (model, row_id, action), payload, effects, (true, *created_at))?);
            writer.connection.execute(include_str!("sql/batch_common/apply_common.sql"), [i64::try_from(*op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?])?;
        }
        StoreOp::Outcome { owner, id, cycle_id, model, outcome } => {
            if super::upload_ops::put_outcome(writer.connection, (*owner, *id, *cycle_id), model, outcome, (writer.revision, writer.now))? && *owner == crate::owners::store::OutcomeOwner::Transfer { touch_transfer(writer, (*id, *cycle_id), results)?; }
        }
        StoreOp::RetireTransferOutcome { transfer_id, cycle_id } => {
            let id = i64::try_from(*transfer_id).map_err(|_| StoreError::Constraint("transfer id is too large".into()))?;
            let cycle = i64::try_from(*cycle_id).map_err(|_| StoreError::Constraint("cycle id is too large".into()))?;
            if writer.connection.execute(include_str!("sql/upload_ops/retire_transfer_outcome.sql"), rusqlite::params![id, cycle])? > 0 { touch_transfer(writer, (*transfer_id, *cycle_id), results)?; }
        }
        StoreOp::RollBack { op_id } => results.push(super::rollback::apply(writer, *op_id)?),
        StoreOp::Window { landed_at, key, model, page, replace_all, cursor, roots, related, total, base_revision, source } => {
            let key = crate::owners::read::windows::WindowKey { model: model.clone(), name: key.clone() };
            let page = super::window_values::WindowPage { key: &key, page: *page, replace_all: *replace_all, cursor: cursor.as_deref(), roots, related, total: *total, base_revision: *base_revision, landed_at: *landed_at, source: *source };
            results.push(super::window_write::land(writer, &page)?);
        }
        StoreOp::WindowAbsent { model, ids, base_revision } => results.push(super::window_write::forget(writer, model, ids, *base_revision)?),
        StoreOp::WindowMarker { landed_at, key, model, marker } => {
            let key = crate::owners::read::windows::WindowKey { model: model.clone(), name: key.clone() };
            results.push(super::window_write::mark(writer, &key, marker, *landed_at)?);
        }
        StoreOp::AttachFile { .. } | StoreOp::AttachCopied { .. } => {
            let record = files.iter().find(|file| file.index == index).ok_or_else(|| StoreError::Constraint("prepared file is missing".into()))?;
            results.push(writer.attach(&record.record)?);
        }
        StoreOp::DetachFile { model, row_id, field } => results.push(writer.detach(model, row_id, field)?),
        StoreOp::Upload { row, .. } => {
            super::upload_ops::apply_upload(writer.connection, op)?;
            results.push(writer.touch_upload(&row.key)?);
        }
        StoreOp::RemoveUploadByTransferId { transfer_id } => {
            let id = i64::try_from(*transfer_id).map_err(|_| StoreError::Constraint("transfer id is too large".into()))?;
            let key: String = writer.connection.query_row(include_str!("sql/batch_common/upload_key_by_transfer_id.sql"), [id], |row| row.get(0))?;
            super::upload_ops::remove_upload(writer.connection, &key)?;
            results.push(writer.touch_upload(&key)?);
        }
        StoreOp::RemoveUpload { key } | StoreOp::UploadRoundError { key, .. } | StoreOp::UploadShown { key, .. } | StoreOp::UploadStaged { key } => {
            super::upload_ops::apply_upload(writer.connection, op)?;
            results.push(writer.touch_upload(key)?);
        }
        other => {
            if let Some(op) = super::reset::row_op(other) {
                super::reset::apply_row_ops(writer.connection, vec![op])?;
            } else if !super::upload_ops::apply_upload(writer.connection, other)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Keeps the first receipted document of an operation for its explicit repeat: a renumbered or later pair never replaces it, a repeated pair is never the first.
fn freeze_receipt(connection: &rusqlite::Connection, seq: i64, document: &str) -> Result<(), StoreError> {
    let Some(document) = serde_json::from_str::<serde_json::Value>(document).ok().filter(|document| document.get("receipt").is_some()) else { return Ok(()) };
    let key = crate::store::operation::client_mutation_id(connection, seq)?;
    if document["receipt"]["id"] != key.as_str() { return Err(StoreError::Constraint("the receipt of the request is not the key of the operation".into())); }
    if document["receipt"]["repeat"] == false && crate::store::operation::read_value(connection, seq, "receipt")?.is_none() {
        crate::store::operation::write_value(connection, seq, "receipt", Some(&document))?;
    }
    Ok(())
}

/// The target of a write is gone by a server delete: the tombstone of an optimistic destroy does not count (D-245).
fn removed_by_server(writer: &mut RowWrite<'_>, model: &str, row_id: &str) -> Result<bool, StoreError> {
    use rusqlite::OptionalExtension;
    let asked = crate::identity::RowId::new(row_id).map_err(|error| StoreError::Constraint(error.to_string()))?;
    let target = super::readers::resolve_in(&super::Reader::new(writer.connection, writer.models), model, &asked)?;
    if writer.stored(model, target.as_str())?.is_some() { return Ok(false); }
    Ok(writer.connection.query_row(concat!(include_str!("sql/server_tombstones.sql"), "\n", include_str!("sql/batch_common/server_tombstone.sql")), [model, target.as_str()], |_| Ok(())).optional()?.is_some())
}

/// P-OUT-19: the intent is not written, its `NOT_FOUND` outcome is, and the Outbox hears that the operation is gone.
fn refused_intent(writer: &mut RowWrite<'_>, model: &str, (op_id, cycle_id): (u64, u64)) -> Result<CommitResult, StoreError> {
    let seq = i64::try_from(op_id).map_err(|_| StoreError::Constraint("operation id is too large".into()))?;
    let cycle_id = i64::try_from(cycle_id).map_err(|_| StoreError::Constraint("cycle id is too large".into()))?;
    super::apply::record_not_found(writer.connection, (seq, cycle_id), model, writer.now)?;
    let mut result = CommitResult::noop(uuid::Uuid::new_v4());
    result.removed_operations.insert((seq, crate::owners::store::OperationRemoval::TargetRemoved));
    Ok(result)
}

fn touch_transfer(writer: &mut RowWrite<'_>, (transfer_id, cycle_id): (u64, u64), results: &mut Vec<CommitResult>) -> Result<(), StoreError> {
    use rusqlite::OptionalExtension;
    let id = i64::try_from(transfer_id).map_err(|_| StoreError::Constraint("transfer id is too large".into()))?;
    let cycle = i64::try_from(cycle_id).map_err(|_| StoreError::Constraint("cycle id is too large".into()))?;
    let key: Option<String> = writer.connection.query_row(include_str!("sql/batch_common/upload_key_by_cycle.sql"), [id, cycle], |row| row.get(0)).optional()?;
    if let Some(key) = key { results.push(writer.touch_upload(&key)?); }
    Ok(())
}

fn join_local(row: &mut serde_json::Map<String, serde_json::Value>, name: String, value: serde_json::Value) {
    match (row.get_mut(&name), value) {
        (Some(serde_json::Value::Object(stored)), serde_json::Value::Object(fields)) => for (key, field) in fields { join_local(stored, key, field); },
        (_, value) => { row.insert(name, value); }
    }
}
