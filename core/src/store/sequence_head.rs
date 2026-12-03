use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{Map, Value};

use crate::identity::RowId;
use crate::schema::{PageDirection, RemoteShape, SequenceFreshnessSpec};

use super::{ddl, ModelInfo, ScopeRef, StoreError, WindowMarker};

pub(super) const HEAD_FIELD: &str = "~sequence_head";

pub(super) fn of_page(sequence: &SequenceFreshnessSpec, rows: &[Map<String, Value>]) -> WindowMarker {
    let head = rows.iter().filter_map(|row| row.get(&sequence.member_field).and_then(Value::as_i64)).max();
    WindowMarker { sequence: 0, values: head.map(|head| (HEAD_FIELD.to_string(), head)).into_iter().collect() }
}

pub(super) fn read(connection: &Connection, window_key: &str) -> Result<Option<i64>, StoreError> {
    Ok(connection.prepare_cached(include_str!("sql/sequence_head/read_head.sql"))?.query_row(params![window_key, HEAD_FIELD], |row| row.get(0)).optional()?)
}

/// The rows of `joined` entered the sequence window of `scope`: the head moves through the adjacent confirmed sequences and the window turns stale when one lies beyond a gap. Returns whether the window turned stale.
pub(super) fn cover(connection: &Connection, info: &ModelInfo, scope: &ScopeRef, joined: &[RowId]) -> Result<bool, StoreError> {
    let Some(segments) = scope.key.decompose() else { return Ok(false) };
    let Some(relation) = info.spec.relations.iter().find(|relation| segments.get(1) == Some(&relation.name)) else { return Ok(false) };
    let Some(sequence) = relation.sequence_freshness.as_ref() else { return Ok(false) };
    let direction = match relation.remote.as_ref().map(|remote| &remote.shape) { Some(RemoteShape::Connection { direction, .. }) => *direction, _ => PageDirection::Forward };
    let window_key = super::windows::window_key(scope.key.as_str(), direction);
    let head = read(connection, &window_key)?;
    let sql = format!(
        include_str!("sql/sequence_head/joined_sequence.sql"),
        child = ddl::sql_ident(&ddl::table_name(scope.model.as_str())),
        id = ddl::sql_ident("id"),
        sequence = ddl::sql_ident(&ddl::column_name(&sequence.member_field)),
        permanent = crate::identity::permanent_row_flag(&ddl::sql_ident("id")),
    );
    let mut statement = connection.prepare_cached(&sql)?;
    let mut sequences = BTreeSet::new();
    for row in joined {
        if let Some(found) = statement.query_row(params![row.as_str()], |found| found.get::<_, i64>(0)).optional()? { sequences.insert(found); }
    }
    let Some(head) = head else {
        let gap = !sequences.is_empty();
        if gap { super::windows::mark_stale(connection, &[], &[], &[window_key])?; }
        return Ok(gap);
    };
    let mut covered = head;
    let mut gap = false;
    for found in sequences {
        if found <= covered { continue; }
        if covered.checked_add(1) != Some(found) { gap = true; break; }
        covered = found;
    }
    if covered != head { connection.prepare_cached(include_str!("sql/sequence_head/write_head.sql"))?.execute(params![window_key, HEAD_FIELD, covered])?; }
    if gap { super::windows::mark_stale(connection, &[], &[], &[window_key])?; }
    Ok(gap)
}
