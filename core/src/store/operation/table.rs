use std::collections::{BTreeSet, HashSet};

use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::{Map, Value};

use super::fsck::FsckAction;
use super::stored::*;
use super::quarantine::{quarantine_add, QuarantineReason};
use crate::owners::write::operation_status::{Operation, OperationId, OperationStatus};
use crate::identity::{RowId, RowRef};

pub(crate) const QUEUE_TABLE: &str = "op";
pub(crate) const OPEN_STATUSES: &str = "('pending', 'sending', 'failed', 'unconfirmed')";
const OPERATION_COLUMNS: &str = "seq, action_key, status, temp_id, base_revision, created_at, dedupe_key, attempts, error_kind, error_message, since, client_mutation_id";

/// The key Store allocated for the operation `seq`.
pub(crate) fn client_mutation_id(connection: &Connection, seq: i64) -> rusqlite::Result<String> {
    connection.query_row(include_str!("../sql/operation/append_operation_select_op.sql"), [seq], |row| row.get(0))
}

#[cfg(test)]
pub fn append_operation(connection: &Connection, operation: &mut Operation, input: &Value) -> rusqlite::Result<i64> {
    connection.execute(
        include_str!("../sql/operation/append_operation_insert_op.sql"),
        params![
            operation.action_key,
            operation.status.as_sql(),
            operation.temp_id.as_ref().map(RowId::as_str),
            operation.base_revision,
            operation.dedupe_key,
            operation.created_at,
        ],
    )?;
    let seq = connection.last_insert_rowid();
    operation.client_mutation_id = client_mutation_id(connection, seq)?;
    write_rows(connection, seq, &operation.row_ids)?;
    write_value(connection, seq, "input", Some(input))?;
    Ok(seq)
}

#[cfg(test)]
pub fn set_status(connection: &Connection, sequence: i64, status: OperationStatus) -> rusqlite::Result<()> {
    connection.execute(include_str!("../sql/operation/set_status.sql"), params![status.as_sql(), sequence])?;
    Ok(())
}

pub fn operation_input(connection: &Connection, sequence: i64) -> rusqlite::Result<Option<Value>> {
    read_value(connection, sequence, "input")
}

pub fn open_operations(connection: &Connection) -> rusqlite::Result<Vec<Operation>> {
    let sql = format!(include_str!("../sql/operation/open_operations.sql"), OPERATION_COLUMNS = OPERATION_COLUMNS, OPEN_STATUSES = OPEN_STATUSES);
    let mut rows_of = read_all_rows(connection)?;
    let mut extensions = operation_extensions(connection, None)?;
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map([], operation_at)?;
    let mut operations = Vec::new();
    for item in rows {
        if let Some(mut operation) = item? {
            operation.row_ids = rows_of.remove(&operation.id.0).unwrap_or_default();
            attach_extensions(&mut operation.error, extensions.remove(&operation.id.0));
            operations.push(operation);
        }
    }
    Ok(operations)
}

fn operation_at(row: &Row<'_>) -> rusqlite::Result<Option<Operation>> {
    let Some(status) = OperationStatus::from_sql(&row.get::<_, String>(2)?) else { return Ok(None) };
    Ok(Some(Operation {
        id: OperationId(row.get(0)?), action_key: row.get(1)?, status, row_ids: Vec::new(),
        temp_id: row.get::<_, Option<String>>(3)?.as_deref().map(stored_row_id).transpose()?,
        base_revision: row.get::<_, Option<i64>>(4)?.unwrap_or(0), created_at: row.get(5)?, dedupe_key: row.get(6)?,
        attempts: row.get(7)?, error: failure_at(row, 8)?, since: row.get(10)?, client_mutation_id: row.get(11)?,
    }))
}

pub(crate) fn read_operation(connection: &Connection, seq: i64) -> rusqlite::Result<Option<Operation>> {
    let sql = format!(include_str!("../sql/operation/read_operation.sql"), OPERATION_COLUMNS = OPERATION_COLUMNS, OPEN_STATUSES = OPEN_STATUSES);
    let Some(mut operation) = connection.query_row(&sql, [seq], operation_at).optional()?.flatten() else { return Ok(None) };
    operation.row_ids = read_rows(connection, seq)?;
    attach_extensions(&mut operation.error, operation_extensions(connection, Some(seq))?.remove(&seq));
    Ok(Some(operation))
}

pub(in crate::store) fn row_operation_sequences_sql(model: &str, row_id: &str) -> String {
    format!(include_str!("../sql/operation/row_operation_sequences.sql"), model = model, row_id = row_id, OPEN_STATUSES = OPEN_STATUSES)
}

pub(in crate::store) fn has_open_row_operation(connection: &Connection, model: &str, row_id: &str) -> rusqlite::Result<bool> {
    let query = row_operation_sequences_sql("?1", "?2");
    connection.prepare_cached(&format!("SELECT EXISTS({query})"))?.query_row(params![model, row_id], |row| row.get(0))
}

pub(crate) fn row_operation_sequences(connection: &Connection, keys: &BTreeSet<(String, String)>) -> rusqlite::Result<BTreeSet<i64>> {
    let sql = row_operation_sequences_sql("?1", "?2");
    let mut statement = connection.prepare_cached(&sql)?;
    let mut sequences = BTreeSet::new();
    for (model, id) in keys {
        sequences.extend(statement.query_map(params![model, id], |row| row.get::<_, i64>(0))?.collect::<rusqlite::Result<Vec<_>>>()?);
    }
    Ok(sequences)
}

pub fn apply_fsck(connection: &Connection, actions: &[FsckAction], orphans: &Orphans) -> rusqlite::Result<usize> {
    let transaction = connection.unchecked_transaction()?;
    let mut applied = 0;
    for action in actions {
        match action {
            FsckAction::QuarantineOrphan(id) => {
                if quarantine_row(&transaction, id, orphans)? {
                    applied += 1;
                }
            }
            FsckAction::RebuildTempRow(_) | FsckAction::Keep(_) => {}
        }
    }
    transaction.commit()?;
    Ok(applied)
}

pub struct Orphan {
    pub tables: Vec<String>,
    pub search: Option<String>,
    pub payload: Value,
}

pub type Orphans = std::collections::HashMap<RowRef, Orphan>;

fn quarantine_row(connection: &Connection, row: &RowRef, orphans: &Orphans) -> rusqlite::Result<bool> {
    let Some(orphan) = orphans.get(row) else { return Ok(false) };
    let id = &row.id;
    quarantine_add(connection, Some(row.model.as_str()), &orphan.payload, QuarantineReason::OrphanTempRow)?;
    if let (Some(search), Some(main)) = (&orphan.search, orphan.tables.last()) {
        connection.execute(&format!(include_str!("../sql/operation/quarantine_row_delete_search.sql"), search = search, main = main), [id.as_str()])?;
    }
    for (index, table) in orphan.tables.iter().enumerate() {
        let column = if index + 1 == orphan.tables.len() { "id" } else { "row_id" };
        connection.execute(&format!(include_str!("../sql/operation/quarantine_row_delete_table.sql"), table = table, column = column), [id.as_str()])?;
    }
    connection.execute(include_str!("../sql/operation/quarantine_row_delete_scope_member.sql"), params![row.model.as_str(), id.as_str()])?;
    Ok(true)
}

#[derive(Debug, Clone, PartialEq)]
pub struct RebuiltRow {
    pub model: String,
    pub id: RowId,
    pub row: Map<String, Value>,
}

pub fn rebuilt_rows(
    connection: &Connection,
    actions: &[FsckAction],
    operations: &[Operation],
    known_models: &HashSet<String>,
) -> rusqlite::Result<Vec<RebuiltRow>> {
    let mut rows = Vec::new();
    for action in actions {
        let FsckAction::RebuildTempRow(sequence) = action else { continue };
        let Some(operation) = operations.iter().find(|operation| operation.id == *sequence) else { continue };
        let Some((model, _)) = Operation::split_action_key(&operation.action_key).filter(|(model, _)| known_models.contains(model)) else {
            continue;
        };
        let Some(temp) = &operation.temp_id else { continue };
        let Some(Value::Object(row)) = operation_input(connection, sequence.0)? else { continue };
        if row.get("id").and_then(Value::as_str) == Some(temp.as_str()) {
            rows.push(RebuiltRow { model, id: temp.clone(), row });
        }
    }
    Ok(rows)
}

pub(crate) fn read_operations(connection: &Connection, sequences: &BTreeSet<i64>) -> rusqlite::Result<std::collections::BTreeMap<i64, Option<Operation>>> {
    if sequences.is_empty() { return Ok(Default::default()); }
    let ids = serde_json::to_string(sequences).map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let sql = format!(include_str!("../sql/operation/read_operations.sql"), OPERATION_COLUMNS = OPERATION_COLUMNS, OPEN_STATUSES = OPEN_STATUSES);
    let mut operations: std::collections::BTreeMap<_, _> = sequences.iter().map(|seq| (*seq, None)).collect();
    for operation in connection.prepare_cached(&sql)?.query_map([&ids], operation_at)? {
        if let Some(operation) = operation? { operations.insert(operation.id.0, Some(operation)); }
    }
    let active: Vec<_> = operations.iter().filter_map(|(seq, operation)| operation.as_ref().map(|_| *seq)).collect();
    if active.is_empty() { return Ok(operations); }
    let ids = serde_json::to_string(&active).map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let mut statement = connection.prepare_cached(include_str!("../sql/operation/read_selected_rows.sql"))?;
    for row in statement.query_map([&ids], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))? {
        let (seq, id) = row?;
        if let Some(Some(operation)) = operations.get_mut(&seq) { operation.row_ids.push(stored_row_id(&id)?); }
    }
    let extensions = read_extensions(connection, "op_error", &["seq"], "seq IN (SELECT value FROM json_each(?1))", &[rusqlite::types::Value::Text(ids)])?;
    for (owner, extensions) in extensions {
        if let Some(rusqlite::types::Value::Integer(seq)) = owner.first() {
            if let Some(Some(operation)) = operations.get_mut(seq) { attach_extensions(&mut operation.error, Some(extensions)); }
        }
    }
    Ok(operations)
}
