use super::*;
use crate::owners::store::OperationRemoval;
use crate::owners::write::operation_status::Operation;

/// A server row of a declared landing model that carries the key of exactly one API intent of the declared action confirms that intent: an unconfirmed one leaves the queue, one still awaiting its answer keeps the evidence.
pub(super) fn confirm_rows(connection: &Connection, models: &BTreeMap<String, ModelInfo>, envelope: &BatchPlan, hidden: &HiddenRows, synced: &mut BTreeSet<SyncKey>, result: &mut CommitResult) -> Result<bool, StoreError> {
    use crate::schema::RowSource;
    if !matches!(envelope.source, RowSource::Page | RowSource::NodeReread | RowSource::Event | RowSource::Response) { return Ok(false); }
    let mut wrote = false;
    for operation in &envelope.entity_ops {
        let EntityOp::Upsert { model, id, row } = operation else { continue };
        let Some(info) = models.get(model.as_str()).filter(|info| !info.confirmations.is_empty()) else { continue };
        if hidden.contains(&(model.to_string(), id.as_str().to_string())) { continue; }
        for (action_key, rule) in &info.confirmations {
            let Some(key) = row.get(&rule.key).and_then(Value::as_str).filter(|key| !key.is_empty()) else { continue };
            if !rule.conditions.iter().all(|(field, value)| row.get(field).and_then(Value::as_str) == Some(value.as_str())) { continue; }
            let Some(author) = row.get(&rule.author).and_then(Value::as_str) else { continue };
            if Reader::new(connection, models).singleton_member(&rule.account)?.as_deref() != Some(author) { continue; }
            let mut statement = connection.prepare_cached(include_str!("../sql/apply_transitions/confirmation_candidates.sql"))?;
            let found = statement.query_map(params![key, action_key], |found| Ok((found.get::<_, i64>(0)?, found.get::<_, String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let [(seq, status)] = found.as_slice() else { continue };
            if status == "unconfirmed" {
                synced.extend(op_keys_of(connection, *seq)?);
                remove_confirmed(connection, *seq, result)?;
            } else {
                write_value(connection, *seq, "confirmed", Some(&Value::Bool(true)))?;
            }
            wrote = true;
        }
    }
    Ok(wrote)
}

/// The operation leaves with its values and its key history; its recorded outcomes stay.
pub(super) fn remove_confirmed(connection: &Connection, seq: i64, result: &mut CommitResult) -> Result<(), StoreError> {
    delete_operation(connection, seq)?;
    result.operations.insert(seq);
    result.removed_operations.insert((seq, OperationRemoval::IndependentlyConfirmed));
    Ok(())
}

/// Whether the action of the operation declares an independent confirmation.
pub(super) fn declares(connection: &Connection, models: &BTreeMap<String, ModelInfo>, seq: i64) -> Result<bool, StoreError> {
    let found: Option<(String, Option<String>)> = connection.query_row(include_str!("../sql/apply_envelope/op_keys_of.sql"), params![seq], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    let Some((model, action)) = found.and_then(|(action_key, _)| Operation::split_action_key(&action_key)) else { return Ok(false) };
    Ok(models.get(&model).is_some_and(|info| info.spec.actions.iter().any(|declared| declared.name == action && declared.confirmation.is_some())))
}
