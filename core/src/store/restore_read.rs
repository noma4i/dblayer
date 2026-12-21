//! The intents of the queue as `Restored` gives them to the owner Outbox.

use crate::owners::write::operation_status::OperationStatus;
use crate::owners::write::outbox::{NewOp, OpSource, StoredOp, TransferMember};
use crate::schema::OnFailure;
use crate::transport::RequestOwner;

use super::db_error::CoreError;
use super::plan::read_outbox;
use super::Store;
use super::upload_rows::UploadRaw;

#[derive(Default)]
struct Origins {
    valid: std::collections::BTreeMap<i64, OpSource>,
    invalid_ops: std::collections::BTreeSet<i64>,
    invalid_transfers: std::collections::BTreeSet<u64>,
    invalid_groups: std::collections::BTreeSet<u64>,
}

#[cfg(test)]
pub(super) fn restored_origin_count(connection: &rusqlite::Connection) -> Result<usize, super::StoreError> {
    Ok(read_origins(connection)?.valid.len())
}

fn read_origins(connection: &rusqlite::Connection) -> Result<Origins, super::StoreError> {
    let rows = connection.prepare(include_str!("sql/restore_read/read_origins_select_op.sql"))?.query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<i64>>(2)?, row.get::<_, Option<i64>>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let singles = connection.prepare(include_str!("sql/restore_read/read_origins_singles.sql"))?.query_map([], |row| {
        Ok((row.get::<_, i64>(0)?, (row.get::<_, i64>(1), row.get::<_, String>(2))))
    })?.collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()?;
    let groups = connection.prepare(include_str!("sql/restore_read/read_origins_groups.sql"))?.query_map([], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?, row.get::<_, bool>(3)?, row.get::<_, bool>(4)?, row.get::<_, i64>(5), row.get::<_, String>(6), row.get::<_, Option<i64>>(7)?))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut grouped = std::collections::BTreeMap::<i64, Vec<_>>::new();
    for (seq, position, id, valid_group, belongs, cycle, row_id, member_op) in groups {
        grouped.entry(seq).or_default().push((position, id, valid_group, belongs, cycle.ok(), row_id.ok(), member_op));
    }
    let mut origins = Origins::default();
    for (seq, kind, transfer, batch) in rows {
        let origin = match (kind.as_str(), transfer, batch) {
            ("api", None, None) => Some(OpSource::Api),
            ("transfer", Some(id), None) => {
                let found = singles.get(&seq).and_then(|(cycle, row_id)| Some(TransferMember {
                    transfer_id: u64::try_from(id).ok()?, cycle_id: u64::try_from(*cycle.as_ref().ok()?).ok()?, row_id: row_id.as_ref().ok()?.clone(), op_id: None,
                }));
                match found {
                    Some(found) => Some(OpSource::Transfer { transfer_id: found.transfer_id, cycle_id: found.cycle_id }),
                    None => { if let Ok(id) = u64::try_from(id) { origins.invalid_transfers.insert(id); } None },
                }
            },
            ("transfer_group", None, Some(batch_id)) => {
                let entries = grouped.remove(&seq).unwrap_or_default();
                let ordered = entries.iter().enumerate().all(|(index, (position, _, _, _, _, _, _))| *position == index as i64);
                let members: Option<Vec<_>> = entries.iter().map(|(_, id, _, _, cycle, row_id, member_op)| Some(TransferMember {
                    transfer_id: u64::try_from(*id).ok()?, cycle_id: u64::try_from((*cycle)?).ok()?, row_id: row_id.clone()?, op_id: member_op.and_then(|seq| u64::try_from(seq).ok()),
                })).collect();
                match (u64::try_from(batch_id), members) {
                    (Ok(batch_id), Some(members)) if ordered && !members.is_empty() && entries.iter().all(|(_, _, valid, belongs, _, _, _)| *valid && *belongs) && members.iter().map(|member| member.transfer_id).collect::<std::collections::BTreeSet<_>>().len() == members.len() => Some(OpSource::TransferGroup { batch_id, members }),
                    (group, _) => {
                        if let Ok(group) = group { origins.invalid_groups.insert(group); }
                        origins.invalid_transfers.extend(entries.into_iter().filter_map(|(_, id, _, _, _, _, _)| u64::try_from(id).ok()));
                        None
                    }
                }
            }
            _ => None,
        };
        if let Some(origin) = origin { origins.valid.insert(seq, origin); } else { origins.invalid_ops.insert(seq); }
    }
    Ok(origins)
}

pub(crate) struct Restore {
    pub transfer_id_floor: u64,
    pub orphan_transfer_ops: Vec<u64>,
    pub aliases: std::collections::BTreeMap<(String, String), String>,
    pub ended_temps: std::collections::BTreeSet<String>,
    pub ops: Result<Vec<StoredOp>, CoreError>,
    pub transfers: Result<Vec<crate::owners::write::transfer::StoredTransfer>, CoreError>,
    pub transfer_outcomes: std::collections::BTreeMap<u64, std::collections::BTreeMap<u64, crate::owners::write::outbox::OutboxOutcome>>,
    /// `(upload_id, key)` of the multipart uploads of removed transfers that wait for the answer of `abort`.
    pub orphans: Vec<(String, String)>,
    /// The rule of every batch that still has an element in the base.
    pub batches: std::collections::BTreeMap<u64, crate::owners::write::transfer::StoredGroup>,
    /// The highest `op_id` a transfer reserved: Outbox gives no `op_id` at or below it.
    pub reserved: Option<u64>,
    /// The saved answers that no operation of the queue owns.
    pub orphan_answers: Vec<u64>,
    pub transfer_answers: Vec<(u64, Option<String>)>,
    pub transfer_pending_orphan: bool,
    /// The `upload_id` of the abort pair Session restores: the saved pending whose owner is `Orphan`.
    pub held_orphan: Option<String>,
}

/// The steps a row may send next, each with the id its request carries.
fn next_step_ids(row: &crate::owners::write::transfer::StoredTransfer) -> Vec<(crate::owners::write::upload::UploadStage, u64)> {
    use crate::owners::write::upload::UploadStage;
    let Some(source) = row.source.as_ref() else { return Vec::new() };
    if row.restore_failed.is_some() || row.failed.is_some() || row.completed || row.aborted || row.copying { return Vec::new(); }
    let part = row.confirmed_parts + 1;
    let steps: &[(UploadStage, u32)] = if row.confirmed_parts >= source.parts { &[(UploadStage::Complete, 0)] } else { &[(UploadStage::Create, part), (UploadStage::Init, part), (UploadStage::Presign, part)] };
    steps.iter().map(|&(step, part)| (step, crate::owners::write::wire::step_request_id(row.transfer_id, row.cycle_id.max(1), step, part))).collect()
}

/// The answer Session saved for the step this row would send next, found by the id the step carries.
fn saved_answer_of(row: &crate::owners::write::transfer::StoredTransfer, answers: &std::collections::BTreeMap<u64, crate::store::session_state::StoredAnswer>, held_step: Option<u64>) -> Option<(u64, crate::store::session_state::StoredAnswer)> {
    next_step_ids(row).into_iter().find_map(|(_, id)| answers.get(&id).filter(|_| held_step.is_none_or(|held| held == id)).map(|answer| (id, answer.clone())))
}

fn transfer_asking_again<'a>(rows: &'a [crate::owners::write::transfer::StoredTransfer], owner: &crate::transport::RequestOwner, req_id: u64) -> Option<&'a crate::owners::write::transfer::StoredTransfer> {
    use crate::owners::write::upload::UploadStage;
    let crate::transport::RequestOwner::Transfer { item_id, step, .. } = owner else { return None };
    rows.iter().find(|row| {
        if !next_step_ids(row).contains(&(*step, req_id)) { return false; }
        match step {
            UploadStage::Create | UploadStage::Init | UploadStage::Presign => row.steps.as_ref().is_some_and(|steps| serde_json::from_str::<crate::owners::write::upload_codec::StepsBody>(&steps.body).is_ok_and(|body| body.item == *item_id)),
            UploadStage::Complete => row.key == *item_id,
            UploadStage::Prepare | UploadStage::Put | UploadStage::Part | UploadStage::Abort | UploadStage::Mutation => false,
        }
    })
}

impl Store {
    pub(crate) fn read_restore(&self) -> Result<Restore, CoreError> {
        let (entries, mut origins, cycles, causes, effects_only, pending, uploads, outcomes, answers, orphans, batches, orphan_answers, (aliases, ended_temps, answers_by_id, released), transfer_id_floor, orphan_transfer_ops, removed_rows, failed_uploads) = self.read_models(&[], |reader| {
            let connection = reader.connection();
            let failed_uploads = super::restore::read_failed(connection)?;
            let transfer_id_floor: Option<i64> = connection.query_row(include_str!("sql/restore_read/transfer_id_floor.sql"), [crate::store::ddl::TRANSFER_ID_KEY], |row| row.get(0))?;
            let orphan_transfer_ops = connection.prepare(include_str!("sql/restore_read/orphan_transfer_ops.sql"))?.query_map([], |row| row.get::<_, i64>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let aliases = connection.prepare(include_str!("sql/restore_read/read_aliases.sql"))?.query_map([], |row| Ok(((row.get::<_, String>(0)?, row.get::<_, String>(1)?), row.get::<_, String>(2)?)))?.collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()?;
            let ended_temps = connection.prepare(include_str!("sql/restore_read/read_ended_temps.sql"))?.query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()?;
            let pending = crate::store::session_state::pending(connection).map_err(crate::store::StoreError::from)?;
            let answers = crate::store::session_state::answers_of_operations(connection).map_err(crate::store::StoreError::from)?;
            let answers_by_id = crate::store::session_state::answers(connection).map_err(crate::store::StoreError::from)?;
            let released = crate::store::session_state::released_inits(connection).map_err(crate::store::StoreError::from)?;
            let effects_only = connection.prepare(include_str!("sql/restore_read/read_restore_select_op.sql")).and_then(|mut statement| statement.query_map([], |row| row.get::<_, i64>(0))?.collect::<rusqlite::Result<Vec<_>>>()).map_err(crate::store::StoreError::from)?;
            let cycles = connection.prepare(include_str!("sql/restore_read/read_restore_select_op_2.sql")).and_then(|mut statement| statement.query_map([], |row| Ok((row.get::<_, i64>(0)?, (row.get::<_, i64>(1)?, row.get::<_, bool>(2)?))))?.collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()).map_err(crate::store::StoreError::from)?;
            let causes = connection.prepare(include_str!("sql/restore_read/read_restore_select_op_cause.sql")).and_then(|mut statement| statement.query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()).map_err(crate::store::StoreError::from)?.into_iter().filter_map(|(seq, kind, limit)| Some((seq, crate::value::sync::FailureKind::from_cause_columns(&kind, limit)?))).collect::<std::collections::BTreeMap<_, _>>();
            let uploads = super::upload_rows::upload_rows(connection).map_err(crate::store::StoreError::from)?;
            let origins = read_origins(connection)?;
            let removed_rows = connection.prepare(concat!(include_str!("sql/server_tombstones.sql"), "\n", include_str!("sql/restore_read/read_removed_intent_rows.sql")))?.query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let outcomes = connection.prepare(include_str!("sql/restore_read/read_restore_select_live_transfer_outcome.sql")).and_then(|mut statement| statement.query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?, row.get::<_, Option<i64>>(3)?, row.get::<_, Option<String>>(4)?, row.get::<_, Option<String>>(5)?, row.get::<_, i64>(6)?)))?.collect::<rusqlite::Result<Vec<_>>>()).map_err(crate::store::StoreError::from)?;
            let orphans = connection.prepare(include_str!("sql/restore_read/read_restore_select_upload_orphan.sql")).and_then(|mut statement| statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()).map_err(crate::store::StoreError::from)?;
            let batches = connection.prepare(include_str!("sql/restore_read/read_restore_select_sync_upload_batch.sql")).and_then(|mut statement| statement.query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<i64>>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()).map_err(crate::store::StoreError::from)?;
            let orphan_answers = connection.prepare(include_str!("sql/restore_read/read_restore_select_encrypted_answer.sql")).and_then(|mut statement| statement.query_map([], |row| row.get::<_, i64>(0))?.collect::<rusqlite::Result<Vec<_>>>()).map_err(crate::store::StoreError::from)?;
            Ok((read_outbox(reader)?, origins, cycles, causes, effects_only, pending, uploads, outcomes, answers, orphans, batches, orphan_answers, (aliases, ended_temps, answers_by_id, released), transfer_id_floor, orphan_transfer_ops, removed_rows, failed_uploads))
        })?;
        let unreadable_rules = batches.iter().filter(|(_, text, _)| crate::owners::write::transfer::Joint::from_text(text).is_none()).map(|(id, _, _)| u64::try_from(*id).map_err(|_| CoreError::Internal("invalid batch id".into()))).collect::<Result<Vec<_>, _>>()?;
        origins.invalid_groups.extend(unreadable_rules.iter().copied());
        let broken: Vec<i64> = origins.valid.iter().filter(|(_, origin)| matches!(origin, OpSource::TransferGroup { batch_id, .. } if unreadable_rules.contains(batch_id))).map(|(seq, _)| *seq).collect();
        for seq in broken {
            if let Some(OpSource::TransferGroup { members, .. }) = origins.valid.remove(&seq) { origins.invalid_transfers.extend(members.iter().map(|member| member.transfer_id)); }
            origins.invalid_ops.insert(seq);
        }
        let owned: Vec<i64> = uploads.iter().filter_map(UploadRaw::owned_op).collect();
        let recorded: Option<i64> = self.read_disk(|connection| Ok(connection.query_row(include_str!("sql/restore_read/operation_id_floor.sql"), [], |row| row.get(0))?)).map_err(CoreError::from)?;
        let reserved = uploads.iter().filter_map(UploadRaw::reserved_op).chain(batches.iter().filter_map(|(_, _, op)| *op)).chain(recorded).max().and_then(|op| u64::try_from(op).ok());
        let operation_ids: std::collections::BTreeSet<i64> = entries.iter().map(|entry| entry.operation.id.0).chain(effects_only.iter().copied()).collect();
        let entries = entries.into_iter().filter(|entry| !effects_only.contains(&entry.operation.id.0) && !owned.contains(&entry.operation.id.0)).collect();
        let mut ops = self.stored_intents(entries, pending.clone(), answers, &origins.valid, &origins.invalid_ops, (&cycles, &causes), &failed_uploads);
        if let Ok(ops) = &mut ops {
            let mut removed = std::collections::BTreeMap::<u64, Vec<(String, String, u64)>>::new();
            for (seq, model, row_id, revision) in removed_rows {
                let seq = u64::try_from(seq).map_err(|_| CoreError::Internal("invalid operation id".into()))?;
                let revision = u64::try_from(revision).map_err(|_| CoreError::Internal("invalid tombstone revision".into()))?;
                removed.entry(seq).or_default().push((model, row_id, revision));
            }
            for op in ops { op.removed_rows = removed.remove(&op.op_id).unwrap_or_default(); }
        }
        let intent_ids: std::collections::BTreeSet<u64> = origins.valid.values().flat_map(|origin| match origin {
            OpSource::Transfer { transfer_id, .. } => vec![*transfer_id],
            OpSource::TransferGroup { members, .. } => members.iter().map(|member| member.transfer_id).collect(),
            OpSource::Api => Vec::new(),
        }).collect();
        let mut transfer_id_floor = u64::try_from(transfer_id_floor.unwrap_or(0)).map_err(|_| CoreError::Internal("invalid transfer id floor".into()))?;
        transfer_id_floor = failed_uploads.iter().filter_map(|row| row.transfer_id()).max().unwrap_or(0).max(transfer_id_floor);
        let mut transfers = self.stored_transfers(uploads).and_then(|mut rows| {
            for row in &mut rows {
                row.has_intent = intent_ids.contains(&row.transfer_id);
                row.has_operation = row.op_id.is_some_and(|id| i64::try_from(id).ok().is_some_and(|id| operation_ids.contains(&id)));
                if origins.invalid_transfers.contains(&row.transfer_id) || row.batch.is_some_and(|group| origins.invalid_groups.contains(&group)) { row.restore_failed = Some("invalid intent origin".into()); }
            }
            for row in failed_uploads.iter().filter(|row| row.table == "sync_upload") {
                let id = match row.transfer_id() {
                    Some(id) => id,
                    None => { transfer_id_floor = transfer_id_floor.checked_add(1).ok_or_else(|| CoreError::Internal("transfer id overflow".into()))?; transfer_id_floor }
                };
                if let Some(mut transfer) = self.failed_transfer(row, id)? {
                    transfer.has_operation = transfer.op_id.is_some_and(|op| i64::try_from(op).ok().is_some_and(|op| operation_ids.contains(&op)));
                    transfer.has_intent = intent_ids.contains(&id);
                    rows.push(transfer);
                }
            }
            Ok(rows)
        });
        if let (Ok(ops), Ok(transfers)) = (&mut ops, &transfers) {
            for stored in ops {
                let transfer = match &stored.op.origin {
                    OpSource::Transfer { transfer_id, .. } => transfers.iter().find(|row| row.transfer_id == *transfer_id),
                    OpSource::TransferGroup { members, .. } => members.iter().find_map(|member| transfers.iter().find(|row| row.transfer_id == member.transfer_id)),
                    OpSource::Api => None,
                };
                if let Some(transfer) = transfer { stored.op.on_failure = transfer.mutation.on_failure; }
            }
        }
        let mut transfer_outcomes = std::collections::BTreeMap::<u64, std::collections::BTreeMap<u64, crate::owners::write::outbox::OutboxOutcome>>::new();
        let mut failure_times = std::collections::BTreeMap::new();
        for (id, cycle, kind, revision, value, row_id, terminal_at) in outcomes {
            let id = u64::try_from(id).map_err(|_| CoreError::Internal("invalid transfer outcome id".into()))?;
            let cycle = u64::try_from(cycle).map_err(|_| CoreError::Internal("invalid transfer outcome cycle".into()))?;
            if matches!(kind.as_str(), "failed" | "rejected") {
                let terminal_at = u64::try_from(terminal_at).map_err(|_| CoreError::Internal("invalid transfer outcome time".into()))?;
                failure_times.insert((id, cycle), crate::runtime::Time(terminal_at));
            }
            let outcome = super::upload_ops::outcome_of(&kind, revision, value, row_id).ok_or_else(|| CoreError::Internal("invalid transfer outcome".into()))?;
            transfer_outcomes.entry(id).or_default().insert(cycle, outcome);
        }
        if let Ok(rows) = &mut transfers {
            for row in rows {
                if row.failed_at.is_none() { row.failed_at = failure_times.get(&(row.transfer_id, row.cycle_id.max(1))).copied(); }
            }
        }
        let batches: std::collections::BTreeMap<_, _> = batches.into_iter().map(|(id, text, op_id)| {
            let id = u64::try_from(id).map_err(|_| CoreError::Internal("invalid batch id".into()))?;
            let op_id = op_id.map(|op| u64::try_from(op).map_err(|_| CoreError::Internal("invalid batch operation id".into()))).transpose()?;
            let intent_members = origins.valid.values().find_map(|origin| match origin { OpSource::TransferGroup { batch_id, members } if *batch_id == id => Some(members.iter().map(|member| member.transfer_id).collect()), _ => None }).unwrap_or_default();
            Ok(crate::owners::write::transfer::Joint::from_text(&text).map(|joint| (id, crate::owners::write::transfer::StoredGroup { joint, op_id, intent_members })))
        }).collect::<Result<Vec<_>, CoreError>>()?.into_iter().flatten().collect();
        let mut orphan_answers: Vec<u64> = orphan_answers.into_iter().map(|id| u64::try_from(id).map_err(|_| CoreError::Internal("invalid saved answer id".into()))).collect::<Result<_, _>>()?;
        let transfer_pending_orphan = match (&pending, &transfers) {
            (Some(held), Ok(rows)) => held.owner.as_ref().is_some_and(|owner| match owner {
                crate::transport::RequestOwner::Transfer { .. } => transfer_asking_again(rows, owner, held.req_id).is_none(),
                crate::transport::RequestOwner::Operation { seq } => origins.invalid_ops.contains(seq),
                _ => false,
            }),
            _ => false,
        };
        let mut claimed = Vec::new();
        let transfers = transfers.map(|mut rows| {
            let asking = pending.as_ref().and_then(|held| held.owner.as_ref().and_then(|owner| transfer_asking_again(&rows, owner, held.req_id)).map(|row| (row.transfer_id, held.req_id)));
            for row in &mut rows {
                let held_step = asking.filter(|(id, _)| *id == row.transfer_id).map(|(_, req_id)| req_id);
                if let Some((id, answer)) = saved_answer_of(row, &answers_by_id, held_step) {
                    claimed.push(id);
                    row.saved_answer = Some((id, answer));
                }
            }
            if let Some((id, req_id)) = asking {
                if let Some(row) = rows.iter_mut().find(|row| row.transfer_id == id) { row.pending_step = Some(req_id); }
            }
            rows
        });
        orphan_answers.retain(|id| !claimed.contains(id));
        let (transfer_ids, orphan_answers): (Vec<u64>, Vec<u64>) = orphan_answers.into_iter().partition(|id| crate::owners::write::wire::is_transfer_request_id(*id));
        let held_request = pending.as_ref().map(|held| held.req_id);
        let spent_marks = released.iter().copied().filter(|id| !answers_by_id.contains_key(id) && held_request != Some(*id));
        let transfer_answers = transfer_ids.into_iter().map(|id| (id, match answers_by_id.get(&id) { Some(crate::store::session_state::StoredAnswer::Ok(body)) if released.contains(&id) => Some(body.clone()), _ => None })).chain(spent_marks.map(|id| (id, None))).collect();
        let held_orphan = pending.as_ref().and_then(|held| match &held.owner { Some(crate::transport::RequestOwner::Orphan { upload_id }) => Some(upload_id.clone()), _ => None });
        let orphan_transfer_ops = orphan_transfer_ops.into_iter().map(|id| u64::try_from(id).map_err(|_| CoreError::Internal("invalid orphan operation id".into()))).collect::<Result<Vec<_>, _>>()?;
        Ok(Restore { transfer_id_floor, orphan_transfer_ops, aliases, ended_temps, ops, transfers, transfer_outcomes, orphans, batches, reserved, orphan_answers, transfer_answers, transfer_pending_orphan, held_orphan })
    }

    fn stored_intents(&self, entries: Vec<super::plan::OutboxOperation>, pending: Option<crate::store::session_state::Pending>, mut answers: std::collections::BTreeMap<i64, (u64, crate::store::session_state::StoredAnswer)>, origins: &std::collections::BTreeMap<i64, OpSource>, invalid: &std::collections::BTreeSet<i64>, (cycles, causes): (&std::collections::BTreeMap<i64, (i64, bool)>, &std::collections::BTreeMap<i64, crate::value::sync::FailureKind>), failed: &[super::restore::RestoreFailedRow]) -> Result<Vec<StoredOp>, CoreError> {
        let mut stored = Vec::with_capacity(entries.len());
        for entry in entries {
            let operation = &entry.operation;
            let Some((model, action)) = operation.action_key.split_once(':') else {
                return Err(CoreError::Internal(format!("the action key `{}` is not model:action", operation.action_key)));
            };
            let Some(row_id) = operation.temp_id.as_ref().or_else(|| operation.row_ids.first()) else {
                return Err(CoreError::Internal(format!("the operation {} has no row", operation.id.0)));
            };
            let declared = self.spec(model)?.actions.iter().find(|declaration| declaration.name == action);
            let mutation = declared.and_then(|declaration| declaration.mutation.as_deref());
            if mutation.is_none() {
                return Err(CoreError::Internal(format!("the operation {} ({model}.{action}) declares no mutation to restore it with", operation.id.0)));
            }
            let op = NewOp {
                model: model.to_string(),
                row_id: row_id.as_str().to_string(),
                action: action.to_string(),
                on_failure: declared.map_or(OnFailure::Rollback, |declaration| declaration.on_failure),
                origin: if invalid.contains(&operation.id.0) { OpSource::Api } else { origins.get(&operation.id.0).cloned().ok_or_else(|| CoreError::Internal("missing intent origin".into()))? },
                path: String::new(),
                body: entry.input.to_string(),
                effects: Default::default(),
                expires_after: declared.and_then(|declaration| declaration.expires_after).map(std::time::Duration::from_secs),
            };
            let seq = operation.id.0;
            let resume = pending.as_ref().filter(|pending| pending.owner == Some(RequestOwner::Operation { seq })).and_then(|pending| Some((pending.req_id, u64::try_from(pending.sequence).ok()?)));
            let answered = answers.remove(&seq);
            let restore_failed = invalid.contains(&seq).then(|| "invalid intent origin".to_string());
            let restore_element = restore_failed.as_ref().map(|_| ("op".to_string(), seq.to_string()));
            let (cycle_id, consented) = cycles.get(&seq).copied().and_then(|(cycle, consented)| Some((u64::try_from(cycle).ok()?, consented))).ok_or_else(|| CoreError::Internal("invalid operation cycle".into()))?;
            stored.push(StoredOp { answered, op_id: u64::try_from(seq).map_err(|_| CoreError::UnknownOperation(seq))?, op, created_at: u64::try_from(operation.created_at).unwrap_or(0), status: operation.status, pending: resume, attempts: operation.attempts, cycle_id, cause: causes.get(&seq).copied(), restore_failed, restore_element, removed_rows: Vec::new(), consented });
        }
        stored.extend(Self::dropped_intents(failed));
        Ok(stored)
    }

    /// The operations the layout move could not carry: each stays in the queue as `Failed{RestoreFailed}` until its element is discarded.
    fn dropped_intents(failed: &[super::restore::RestoreFailedRow]) -> Vec<StoredOp> {
        let mut dropped = Vec::new();
        for row in failed.iter().filter(|row| row.table == "op") {
            let Ok(columns) = serde_json::from_str::<serde_json::Value>(&row.columns) else { continue };
            let Some(op_id) = columns.get("seq").and_then(serde_json::Value::as_u64) else { continue };
            let Some((model, action)) = columns.get("action_key").and_then(serde_json::Value::as_str).and_then(|key| key.split_once(':')) else { continue };
            let row_id = columns.get("temp_id").and_then(serde_json::Value::as_str).unwrap_or(&row.key).to_string();
            let op = NewOp { model: model.to_string(), row_id, action: action.to_string(), on_failure: OnFailure::Keep, origin: OpSource::Api, path: String::new(), body: String::new(), effects: Default::default(), expires_after: None };
            dropped.push(StoredOp { answered: None, op_id, op, created_at: 0, status: OperationStatus::Pending, pending: None, attempts: 1, cycle_id: 0, cause: None, restore_failed: Some(row.reason.clone()), restore_element: Some((row.table.clone(), row.key.clone())), removed_rows: Vec::new(), consented: false });
        }
        dropped
    }
}

impl Store {
    /// The recorded outcome of a receipt, read from the pool of readers: `None` when no record of the cycle exists.
    pub(crate) fn read_outcome(&self, owner: crate::owners::store::OutcomeOwner, id: u64, cycle_id: u64) -> Result<Option<crate::owners::write::outbox::OutboxOutcome>, CoreError> {
        let (id, cycle) = (i64::try_from(id).map_err(|_| CoreError::Internal("invalid outcome id".into()))?, i64::try_from(cycle_id).map_err(|_| CoreError::Internal("invalid outcome cycle".into()))?);
        let found = self.read_disk(|connection| {
            let mut statement = connection.prepare_cached(include_str!("sql/restore_read/read_outcome.sql")).map_err(crate::store::StoreError::from)?;
            let found = rusqlite::OptionalExtension::optional(statement.query_row(rusqlite::params![owner.column(), id, cycle], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, Option<String>>(3)?)))).map_err(crate::store::StoreError::from)?;
            Ok(found)
        })?;
        found.map(|(kind, revision, value, row_id)| super::upload_ops::outcome_of(&kind, revision, value, row_id).ok_or_else(|| CoreError::Internal("invalid outcome record".into()))).transpose()
    }
}
