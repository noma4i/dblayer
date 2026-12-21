use super::*;
use crate::owners::write::operation_status::Operation;

pub(super) fn apply_transitions(
    connection: &Connection,
    models: &BTreeMap<String, ModelInfo>,
    transitions: &[OperationTransition],
    now_ms: i64,
    synced: &mut BTreeSet<SyncKey>,
    result: &mut CommitResult,
    parents: &mut BTreeSet<RowRef>,
) -> Result<bool, StoreError> {
    let mut wrote = false;
    for transition in transitions {
        match transition {
            OperationTransition::Begin(record) => {
                if let Some(seq) = record.seq {
                    synced.extend(op_keys_of(connection, seq)?);
                }
                let seq = begin_operation(connection, record)?;
                synced.extend(operation_keys(&record.action_key, &record.row_ids, record.temp_id.as_ref()));
                result.operations.insert(seq);
                wrote = true;
            }
            OperationTransition::Close { seq, status } => {
                let guard = operation_guard(OperationEvent::Close(*status))?;
                let open: Option<i64> = connection.query_row(&format!(include_str!("../sql/apply_transitions/apply_transitions_select_op_2.sql"), guard = guard), params![seq], |row| row.get(0)).optional()?;
                if open.is_none() {
                    result.unknown_operation_acks += 1;
                    continue;
                }
                synced.extend(op_keys_of(connection, *seq)?);
                destroyed_parents(connection, models, *seq, parents, result)?;
                delete_operation(connection, *seq)?;
                result.operations.insert(*seq);
                wrote = true;
            }
            OperationTransition::Fail { seq, .. } | OperationTransition::Unconfirmed { seq } => {
                let (status, failure) = match transition {
                    OperationTransition::Fail { status, failure, .. } => (*status, Some(failure)),
                    _ => (OperationStatus::Unconfirmed, None),
                };
                synced.extend(op_keys_of(connection, *seq)?);
                if set_open_status(connection, *seq, status, failure, now_ms)? == 0 {
                    result.unknown_operation_acks += 1;
                    continue;
                }
                if failure.is_none() { connection.execute(include_str!("../sql/batch_common/op_cause.sql"), params![seq, None::<String>, None::<i64>])?; }
                if failure.is_none() && crate::store::operation::read_value(connection, *seq, "confirmed")?.is_some() {
                    super::confirmation::remove_confirmed(connection, *seq, result)?;
                    wrote = true;
                    continue;
                }
                result.operations.insert(*seq);
                wrote = true;
            }
            OperationTransition::Attempt { seq, attempts, cycle_id, cause } => {
                synced.extend(op_keys_of(connection, *seq)?);
                let written = connection.execute(
                    &format!(include_str!("../sql/apply_transitions/attempt_operation.sql"), operation_guard(OperationEvent::Attempt)?),
                    params![seq, attempts, cycle_id, cause.and_then(|cause| cause.cause_columns().map(|(kind, _)| kind)), cause.and_then(|cause| cause.cause_columns().map(|(_, limit)| limit))],
                )?;
                wrote |= acknowledge(connection, result, *seq, written)?;
            }
            OperationTransition::Sending { seq } => {
                synced.extend(op_keys_of(connection, *seq)?);
                let written = connection.execute(&format!(include_str!("../sql/apply_transitions/sending_operation.sql"), operation_guard(OperationEvent::Attempt)?), params![seq])?;
                wrote |= acknowledge(connection, result, *seq, written)?;
            }
            OperationTransition::Requeue { seq } => {
                synced.extend(op_keys_of(connection, *seq)?);
                let written = connection.execute(&format!(include_str!("../sql/apply_transitions/requeue_operation.sql"), operation_guard(OperationEvent::Requeue)?), params![seq])?;
                wrote |= acknowledge(connection, result, *seq, written)?;
            }
            OperationTransition::Consent { seq, key, cycle_id, uploads } => {
                let refused = || StoreError::Constraint(format!("the operation {seq} takes no consent for this key and cycle"));
                let mut frozen = crate::store::operation::read_value(connection, *seq, "receipt")?.filter(|frozen| frozen["receipt"]["id"] == key.as_str()).ok_or_else(refused)?;
                synced.extend(op_keys_of(connection, *seq)?);
                let written = connection.execute(&format!(include_str!("../sql/apply_transitions/consent_operation.sql"), operation_guard(OperationEvent::Consent)?), params![seq, key, cycle_id, now_ms])?;
                if written != 1 { return Err(refused()); }
                for (transfer_id, upload_cycle) in uploads {
                    if connection.execute(include_str!("../sql/apply_transitions/consent_upload.sql"), params![transfer_id, upload_cycle])? != 1 { return Err(refused()); }
                }
                frozen["receipt"]["repeat"] = true.into();
                write_value(connection, *seq, "receipt", Some(&frozen))?;
                result.operations.insert(*seq);
                wrote = true;
            }
            OperationTransition::ReplaceConsented { seq, cycle_id } => {
                let refused = || StoreError::Constraint(format!("the operation {seq} has no consented repeat to replace in this cycle"));
                let key = crate::store::operation::client_mutation_id(connection, *seq)?;
                crate::store::operation::read_value(connection, *seq, "receipt")?.filter(|frozen| frozen["receipt"]["repeat"] == true && frozen["receipt"]["id"] == key.as_str()).ok_or_else(refused)?;
                synced.extend(op_keys_of(connection, *seq)?);
                let written = connection.execute(&format!(include_str!("../sql/apply_transitions/replace_consented_operation.sql"), operation_guard(OperationEvent::ReplaceConsented)?), params![seq, cycle_id, now_ms])?;
                if written != 1 { return Err(refused()); }
                if super::confirmation::declares(connection, models, *seq)? { write_value(connection, *seq, &format!("receipt_key:{cycle_id}"), Some(&Value::String(key)))?; }
                write_value(connection, *seq, "receipt", None)?;
                result.operations.insert(*seq);
                wrote = true;
            }
            OperationTransition::Retry { seq } => {
                synced.extend(op_keys_of(connection, *seq)?);
                let retried = connection.execute(
                    &format!(include_str!("../sql/apply_transitions/retry_operation.sql"), operation_guard(OperationEvent::Retry)?),
                    params![seq, now_ms],
                )?;
                if retried == 0 {
                    result.unknown_operation_acks += 1;
                    continue;
                }
                write_operation_error(connection, *seq, None)?;
                result.operations.insert(*seq);
                wrote = true;
            }
            OperationTransition::Remove { seq, expected } => {
                synced.extend(op_keys_of(connection, *seq)?);
                let matches = match expected {
                    Some(status) => connection.query_row(include_str!("../sql/apply_transitions/apply_transitions_select_op.sql"), params![seq, status.as_sql()], |row| row.get(0))?,
                    None => true,
                };
                let write = if matches { app_write(connection, *seq)? } else { None };
                let removed = if matches { delete_operation(connection, *seq)? } else { 0 };
                if removed == 0 {
                    result.unknown_operation_acks += 1;
                } else {
                    result.operations.insert(*seq);
                    wrote = true;
                    if let Some((model, cycle_id)) = write {
                        record_not_found(connection, (*seq, cycle_id), &model, now_ms)?;
                        result.removed_operations.insert((*seq, crate::owners::store::OperationRemoval::TargetRemoved));
                    }
                }
            }
        }
    }
    Ok(wrote)
}

/// P-OUT-19: a server destroy of a row removes the pending writes of the app on it, unless the batch itself completes them.
pub(super) fn remove_writes_of_destroyed(connection: &Connection, plan: &mut BatchPlan, closing: &[i64]) -> Result<(), StoreError> {
    let keys: BTreeSet<(String, String)> = plan.entity_ops.iter().filter(|op| matches!(op, EntityOp::Destroy { reason: DestroyReason::Server, .. })).map(|op| { let row = op.row_ref(); (row.model.to_string(), row.id.to_string()) }).collect();
    for sequence in crate::store::operation::row_operation_sequences(connection, &keys)? {
        let completed = closing.contains(&sequence) || plan.operation_transitions.iter().any(|transition| matches!(transition, OperationTransition::Close { seq, .. } | OperationTransition::Remove { seq, .. } if *seq == sequence));
        if !completed && app_write(connection, sequence)?.is_some() && !crate::store::session_state::operation_owns_request(connection, sequence)? { plan.operation_transitions.push(OperationTransition::Remove { seq: sequence, expected: None }); }
    }
    Ok(())
}

/// P-OUT-19: a write of the app whose request or answer is stored stays through a server removal of its row.
pub(crate) fn keeps_request(connection: &Connection, seq: i64) -> Result<bool, StoreError> {
    Ok(app_write(connection, seq)?.is_some() && crate::store::session_state::operation_owns_request(connection, seq)?)
}

/// The model and the cycle of a write of the app other than `destroy`.
fn app_write(connection: &Connection, seq: i64) -> Result<Option<(String, i64)>, StoreError> {
    let found: Option<(String, i64)> = connection.query_row(include_str!("../sql/apply_transitions/app_write.sql"), params![seq], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    Ok(found.and_then(|(action_key, cycle_id)| Operation::split_action_key(&action_key).filter(|(_, action)| action != "destroy").map(|(model, _)| (model, cycle_id))))
}

pub(in crate::store) fn record_not_found(connection: &Connection, (seq, cycle_id): (i64, i64), model: &str, now_ms: i64) -> Result<(), StoreError> {
    let id = u64::try_from(seq).map_err(|_| StoreError::Constraint("operation id is negative".into()))?;
    let cycle_id = u64::try_from(cycle_id).map_err(|_| StoreError::Constraint("cycle id is negative".into()))?;
    let outcome = crate::owners::write::outbox::OutboxOutcome::Rejected { error: crate::owners::write::failure::target_not_found() };
    crate::store::upload_ops::put_outcome(connection, (crate::owners::store::OutcomeOwner::Operation, id, cycle_id), model, &outcome, (0, now_ms))?;
    Ok(())
}

pub(crate) fn acknowledge(connection: &Connection, result: &mut CommitResult, seq: i64, written: usize) -> Result<bool, StoreError> {
    if written > 0 {
        result.operations.insert(seq);
        return Ok(true);
    }
    if connection.query_row(include_str!("../sql/batch_common/op_exists.sql"), params![seq], |_| Ok(())).optional()?.is_none() {
        result.unknown_operation_acks += 1;
    }
    Ok(false)
}

fn destroyed_parents(connection: &Connection, models: &BTreeMap<String, ModelInfo>, seq: i64, parents: &mut BTreeSet<RowRef>, result: &mut CommitResult) -> Result<(), StoreError> {
    let Some(prior) = crate::store::plan::op_effect::read_prior(connection, seq)? else { return Ok(()) };
    for row in crate::store::plan::Prior::decode(prior)?.rows {
        if let crate::store::plan::PriorRow::Destroyed { model, id, before, .. } = row {
            if let Some(info) = models.get(&model) {
                crate::store::follow_pointer::parents_of(&info.spec, &before, parents)?;
                result.stale.extend(crate::store::follow_pointer::named_parents(&Reader::new(connection, models), info, &id, &before)?);
            }
        }
    }
    Ok(())
}

pub(crate) fn operation_guard(event: OperationEvent) -> Result<String, StoreError> {
    event.guard_sql().ok_or_else(|| StoreError::Constraint(format!("the operation machine accepts {event:?} from no status")))
}

pub(super) fn set_open_status(connection: &Connection, seq: i64, status: OperationStatus, error: Option<&OperationFailure>, now_ms: i64) -> Result<usize, StoreError> {
    let dedupe = if status == OperationStatus::Failed { ", dedupe_key = NULL" } else { "" };
    let [kind, message] = failure_cells(error);
    let changed = connection.execute(
        &format!(include_str!("../sql/apply_transitions/set_open_status.sql"), operation_guard(OperationEvent::Fail(status))?, dedupe = dedupe),
        params![status.as_sql(), kind, message, now_ms, seq],
    )?;
    if changed > 0 {
        write_operation_error(connection, seq, error)?;
    }
    Ok(changed)
}

pub(in super::super) fn begin_operation(connection: &Connection, record: &OperationRecord) -> Result<i64, StoreError> {
    let dedupe_key = if record.status == OperationStatus::Failed { None } else { record.dedupe_key.clone() };
    connection.execute(
        include_str!("../sql/apply_transitions/begin_operation_insert_op.sql"),
        params![
            record.seq,
            record.action_key,
            record.status.as_sql(),
            record.temp_id.as_ref().map(|id| id.as_str().to_string()),
            record.base_revision,
            record.created_at,
            dedupe_key,
        ],
    )?;
    let seq = record.seq.unwrap_or_else(|| connection.last_insert_rowid());
    write_rows(connection, seq, &record.row_ids)?;
    write_value(connection, seq, "input", Some(&record.input))?;
    let revision = connection.query_row(include_str!("../sql/apply_transitions/begin_operation_select_manifest.sql"), [], |row| row.get(0))?;
    crate::store::plan::op_effect::write_prior(connection, seq, revision, record.rollback.as_ref())?;
    Ok(seq)
}

pub(crate) fn save_pending(connection: &Connection, model: &str, row_id: &str, path: &str, value: &Value) -> Result<(), StoreError> {
    let owner = texts(&[model, row_id, path]);
    if read_trees(connection, "local_pending", &["model", "row_id", "path"], "model = ?1 AND row_id = ?2 AND path = ?3", &owner)?.iter().any(|(_, stored)| stored == value) { return Ok(()); }
    delete_trees(connection, "local_pending", "model = ?1 AND row_id = ?2 AND path = ?3", &owner)?;
    Ok(write_tree(connection, "local_pending", &["model", "row_id", "path"], &owner, value)?)
}
