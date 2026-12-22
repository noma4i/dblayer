use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use rusqlite::params;
use serde_json::{Map, Value};

use crate::store::plan::PriorRow;
use crate::schema::ModelSpec;
use crate::value::read_id;

use super::{admit_upsert, Reader, StoreError, UpsertAdmission};

#[derive(Clone, Copy, Default)]
pub(crate) struct Admission<'a> {
    pub base: Option<i64>,
    /// The operations the batch ends: their values give way to the server row.
    pub closing: &'a [i64],
}

pub(crate) fn unconfirmed_fields(reader: &Reader<'_>, closing: &[i64], model: &str, ids: &[String]) -> Result<HashMap<String, HashSet<String>>, StoreError> {
    if ids.is_empty() { return Ok(HashMap::new()); }
    let sql = format!(include_str!("sql/merge/unconfirmed_fields.sql"), crate::store::operation::OPEN_STATUSES);
    let ids_json = serde_json::to_string(ids)?;
    let sequences = reader.connection().prepare_cached(&sql)?.query_map(params![model, ids_json], |row| row.get::<_, i64>(0))?.collect::<Result<Vec<_>, _>>()?;
    let sequences: Vec<i64> = sequences.into_iter().filter(|seq| !closing.contains(seq)).collect();
    if sequences.is_empty() { return Ok(HashMap::new()); }
    let sequence_json = serde_json::to_string(&sequences)?;
    let values = crate::store::nodes::read_trees(reader.connection(), "op_effect_value", &["seq", "position"], "seq IN (SELECT value FROM json_each(?1))", &[rusqlite::types::Value::Text(sequence_json)])?;
    let mut fields = HashMap::<String, HashSet<String>>::new();
    for (_, value) in values {
        let prior: PriorRow = serde_json::from_value(value)?;
        crate::identity::RowId::new(prior.id()).map_err(|error| StoreError::Constraint(error.to_string()))?;
        if let PriorRow::Edited { model: owner, id, owned, .. } = prior {
            if owner == model { fields.entry(id).or_default().extend(owned.into_keys()); }
        }
    }
    Ok(fields)
}

/// A row written by the device (`Local`) or one the server sent: a server row is checked against the stored revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowKind {
    Local,
    Server,
}

/// `written`: what writes committed after the start of the query that answered `patch` supplied (O03a).
/// The outer `None`: a server `patch` omits the declared revision or is below the stored one (P-DATA-82), the whole row is dropped.
pub(crate) fn admitted_with_fields(reader: &Reader<'_>, kind: RowKind, admission: Admission<'_>, model: &str, patch: &Map<String, Value>, written: &[(String, Value)], spec: &ModelSpec, fields: Option<&HashMap<String, HashSet<String>>>, tombstones: Option<&std::collections::BTreeMap<String, i64>>, stored: Option<&std::collections::BTreeMap<String, super::rows::StoredRow>>) -> Result<Option<Option<Map<String, Value>>>, StoreError> {
    let Some(id) = patch.get("id").and_then(read_id) else { return Ok(Some(None)) };
    if kind == RowKind::Local {
        return Ok(Some(Some(patch.clone())));
    }
    let revision = spec.server_revision.as_deref();
    if revision.is_some_and(|field| !patch.contains_key(field)) {
        return Ok(None);
    }
    let stored = match stored { Some(rows) => rows.get(id.as_str()).cloned(), None => reader.stored_row(model, id.as_str())? };
    let incoming = revision.and_then(|field| patch.get(field)).and_then(Value::as_i64);
    let held = revision.and_then(|field| match &stored {
        Some(stored) => stored.row.get(field),
        None => written.iter().find(|(name, _)| name == field).map(|(_, value)| value),
    }).and_then(Value::as_i64);
    let order = incoming.zip(held).map(|(incoming, held)| incoming.cmp(&held));
    if stored.is_some() && order == Some(Ordering::Less) {
        return Ok(None);
    }
    let mut answer = patch.clone();
    if order != Some(Ordering::Greater) {
        for (field, value) in written {
            if stored.is_some() { answer.remove(field); } else { answer.insert(field.clone(), value.clone()); }
        }
    }
    let tombstone = match tombstones { Some(tombstones) => tombstones.get(id.as_str()).copied(), None => reader.tombstone_seq(model, id.as_str())? };
    let mut row = match admit_upsert(admission.base, stored.as_ref(), tombstone, answer) {
        UpsertAdmission::Row { row, .. } => row,
        UpsertAdmission::DropExistence => { return Ok(Some(stored.map(|stored| stored.row))); }
    };
    let loaded;
    let fields = match fields { Some(fields) => fields, None => { loaded = unconfirmed_fields(reader, admission.closing, model, &[id.as_str().to_string()])?; &loaded } };
    for field in fields.get(id.as_str()).into_iter().flatten().filter(|_| stored.is_some()) {
        match stored.as_ref().and_then(|stored| stored.row.get(field)) {
            Some(value) => row.insert(field.clone(), value.clone()),
            None => row.remove(field),
        };
    }
    Ok(Some(spec.merged(stored.as_ref().map(|stored| &stored.row), &row)))
}
