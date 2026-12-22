//! Owner `Transfer`: the elements of a batch. They wait in `BatchReady` until every remaining element has its file on the server, then the mutation of the batch goes out as one request, or as one request per element when fewer than `minimum` remain.

use serde_json::{Map, Value};

use super::outbox::{NewOp, OpSource, OutboxInput, OutboxOutcome, TransferMember};
use super::transfer::{reply, Fx, TransferState};
use super::transfer_types::*;
use crate::owners::contract::BatchAuthor;
use crate::owners::store::{IntentOrigin, StoreBatch, StoreInput, StoreOp, UploadKind};
use crate::runtime::{Effect, Outbound};

/// The key Outbox returns with the outcome of the mutation of a whole batch.
fn set_path(root: &mut Value, path: &str, value: Value) {
    let mut at = root;
    let keys: Vec<&str> = path.split('.').collect();
    for (index, key) in keys.iter().enumerate() {
        if !at.is_object() {
            *at = Value::Object(Map::new());
        }
        let Some(object) = at.as_object_mut() else { return };
        if index + 1 == keys.len() {
            object.insert((*key).to_string(), value);
            return;
        }
        at = object.entry((*key).to_string()).or_insert_with(|| Value::Object(Map::new()));
    }
}

fn with_signed_id(fields: &Map<String, Value>, signed: &str) -> Value {
    Value::Object(fields.iter().map(|(name, value)| (name.clone(), if value.as_str() == Some(SIGNED_ID_SENTINEL) { Value::String(signed.into()) } else { value.clone() })).collect())
}

/// Puts `number` under `key` in the variables of a stored body, also inside the object that wraps them.
fn set_number(body: &str, key: &str, number: usize) -> Option<String> {
    let mut parsed: Value = serde_json::from_str(body).ok()?;
    let variables = parsed.get_mut("variables")?.as_object_mut()?;
    if variables.contains_key(key) {
        variables.insert(key.into(), Value::from(number));
    } else {
        let wrapped = variables.values_mut().filter_map(Value::as_object_mut).find(|object| object.contains_key(key))?;
        wrapped.insert(key.into(), Value::from(number));
    }
    Some(parsed.to_string())
}

impl TransferState {
    pub(super) fn group_entry(&self, id: TransferId) -> Option<u64> {
        let group = self.transfers.get(&id)?.batch_id?;
        self.groups.contains_key(&group).then_some(group)
    }

    /// The elements that still take part in the batch, in the original order.
    pub(super) fn remaining(&self, group: u64) -> Vec<TransferId> {
        let Some(entry) = self.groups.get(&group) else { return Vec::new() };
        entry.ids.iter().copied().filter(|id| !matches!(self.stage_of(*id), None | Some(TransferStage::Done | TransferStage::Removing))).collect()
    }

    pub(super) fn phase_of(&self, group: u64) -> Option<BatchPhase> { self.groups.get(&group).map(|entry| entry.phase) }

    /// `PersistingComplete x Committed` of an element: it waits for the others.
    pub(super) fn batch_ready(&mut self, now: crate::runtime::Time, id: TransferId, group: u64, fx: &mut Fx) {
        self.set(id, TransferStage::BatchReady);
        self.show(id, Shown::Uploading { progress: 100 }, fx);
        self.batch_release(now, group, fx);
        if self.stage_of(id) == Some(TransferStage::BatchReady) { self.rounds_idle(id, fx); }
    }

    /// The mutation goes out when every remaining element is in `BatchReady`.
    pub(super) fn batch_release(&mut self, now: crate::runtime::Time, group: u64, fx: &mut Fx) {
        let Some(entry) = self.groups.get(&group) else { return };
        if entry.phase != BatchPhase::Collecting {
            return;
        }
        let minimum = entry.joint.minimum;
        let remaining = self.remaining(group);
        if remaining.is_empty() || !remaining.iter().all(|id| self.stage_of(*id) == Some(TransferStage::BatchReady)) {
            return;
        }
        if remaining.len() >= minimum {
            self.submit_joint(now, group, &remaining, fx);
        } else {
            if let Some(entry) = self.groups.get_mut(&group) {
                entry.phase = BatchPhase::Singles;
            }
            self.single_next(group, fx);
        }
    }

    fn submit_joint(&mut self, now: crate::runtime::Time, group: u64, remaining: &[TransferId], fx: &mut Fx) {
        let Some(entry) = self.groups.get(&group) else { return };
        let joint = entry.joint.clone();
        let mut body: Value = match serde_json::from_str(&joint.mutation.body) {
            Ok(body) => body,
            Err(error) => {
                for &id in remaining { self.mark_failure(now, id, format!("Internal(Invalid): the joint mutation body is not JSON: {error}"), fx); }
                return self.store(remaining, StoreKind::Failed, fx);
            }
        };
        let items: Vec<Value> = remaining.iter().filter_map(|id| self.transfers.get(id)).map(|transfer| with_signed_id(&transfer.fields, transfer.signed_id.as_deref().unwrap_or_default())).collect();
        set_path(&mut body, &format!("variables.{}", joint.items_key), Value::Array(items));
        let first = self.transfers.get(&remaining[0]).map(|transfer| (transfer.mutation.model.clone(), transfer.mutation.row_id.clone())).unwrap_or_default();
        for &id in remaining { self.set(id, TransferStage::PersistingBatchIntent); }
        if let Some(entry) = self.groups.get_mut(&group) {
            entry.phase = BatchPhase::Mutating;
            entry.op_row = Some(first.clone());
        }
        let members = remaining.iter().filter_map(|id| self.transfers.get(id)).map(|transfer| TransferMember { transfer_id: transfer.transfer_id, cycle_id: transfer.cycle_id, row_id: transfer.mutation.row_id.clone(), op_id: transfer.op_id }).collect();
        let op = NewOp { model: first.0, row_id: first.1, origin: OpSource::TransferGroup { batch_id: group, members }, body: body.to_string(), ..joint.mutation };
        if let Some(entry) = self.groups.get_mut(&group) { entry.pending_op = Some(op); }
        self.store(remaining, StoreKind::BatchIntent, fx);
    }

    /// `Singles`: the next element by order goes with its own mutation.
    pub(super) fn single_next(&mut self, group: u64, fx: &mut Fx) {
        let remaining = self.remaining(group);
        if remaining.iter().any(|id| matches!(self.stage_of(*id), Some(TransferStage::PersistingBatchIntent | TransferStage::Mutating))) {
            return;
        }
        let Some(&next) = remaining.iter().find(|id| self.stage_of(**id) == Some(TransferStage::BatchReady)) else { return };
        let Some(transfer) = self.transfers.get(&next) else { return };
        let signed = transfer.signed_id.clone().unwrap_or_default();
        let op = NewOp { origin: OpSource::Transfer { transfer_id: next, cycle_id: transfer.cycle_id }, body: transfer.mutation.body.replace(SIGNED_ID_SENTINEL, &signed), effects: Default::default(), ..transfer.mutation.clone() };
        self.set(next, TransferStage::PersistingBatchIntent);
        if let Some(entry) = self.groups.get_mut(&group) { entry.pending_op = Some(op); }
        self.store(&[next], StoreKind::BatchIntent, fx);
    }

    pub(super) fn store_batch_intent(&mut self, ids: &[TransferId], fx: &mut Fx) {
        let Some(&first) = ids.first() else { return };
        let Some(transfer) = self.transfers.get(&first) else { return };
        let group = self.group_entry(first);
        let entry = group.and_then(|group| self.groups.get(&group));
        let standalone = NewOp { body: transfer.mutation.body.replace(SIGNED_ID_SENTINEL, transfer.signed_id.as_deref().unwrap_or_default()), ..transfer.mutation.clone() };
        let op = if let Some(entry) = entry { let Some(op) = entry.pending_op.as_ref() else { return }; op } else { &standalone };
        let joint = entry.is_some_and(|entry| entry.phase == BatchPhase::Mutating);
        let op_id = if joint { entry.and_then(|entry| entry.op_id) } else { transfer.op_id };
        let Some(op_id) = op_id else { return };
        let origin = match (joint, group) { (true, Some(batch_id)) => IntentOrigin::TransferGroup { batch_id, transfer_ids: ids.to_vec() }, (false, _) => IntentOrigin::Transfer { transfer_id: first }, (true, None) => return };
        let op = StoreOp::Intent { op_id, created_at: transfer.created_at.0, model: op.model.clone(), row_id: op.row_id.clone(), action: op.action.clone(), payload: op.body.clone(), effects: Default::default(), origin, attempts: 1, cycle_id: cycle_of(transfer, StoreKind::BatchIntent) };
        let batch_id = self.next_batch;
        self.next_batch += 1;
        self.pending.insert(batch_id, Pending { ids: ids.to_vec(), kind: StoreKind::BatchIntent, orphan: None, answer: None, written: Default::default() });
        if group.is_some() { self.rounds_cover(ids.to_vec(), fx); }
        let batch = StoreBatch { author: BatchAuthor::Transfer, id: batch_id, stamp: crate::runtime::EpochStamp::Epoch(self.epoch), rows: Vec::new(), intents: 1, credential: None, ops: vec![op] };
        fx.push(Effect::Send(Outbound::new(self.peers.store, StoreInput::Commit(batch))));
    }

    pub(super) fn batch_intent_committed(&mut self, now: crate::runtime::Time, ids: &[TransferId], fx: &mut Fx) {
        let Some(&first) = ids.first() else { return };
        let Some(group) = self.group_entry(first) else {
            self.set(first, TransferStage::Mutating);
            if let Some(transfer) = self.transfers.get_mut(&first) { transfer.intent_live = true; transfer.has_operation = true; }
            self.show(first, Shown::Uploading { progress: 100 }, fx);
            self.submit_mutation(first, fx);
            return self.start_in_order(now, fx);
        };
        let Some(created_at) = self.transfers.get(&first).map(|transfer| transfer.created_at.0) else { return };
        let Some(entry) = self.groups.get_mut(&group) else { return };
        let joint = entry.phase == BatchPhase::Mutating;
        let op_id = if joint { entry.op_id } else { self.transfers.get(&first).and_then(|transfer| transfer.op_id) };
        let Some((op_id, op)) = op_id.zip(entry.pending_op.take()) else { return };
        for &id in ids {
            self.set(id, TransferStage::Mutating);
            if let Some(transfer) = self.transfers.get_mut(&id) { transfer.submitted = !joint; transfer.intent_live = true; if !joint { transfer.has_operation = true; } }
            self.show(id, Shown::Uploading { progress: 100 }, fx);
        }
        fx.push(Effect::Send(Outbound::new(self.peers.outbox, OutboxInput::SubmitReserved { epoch: self.epoch, op_id, op, created_at })));
        self.start_in_order(now, fx);
    }

    /// The outcome of the mutation of the whole batch.
    pub(super) fn finish_batch(&mut self, now: crate::runtime::Time, group: u64, outcomes: std::collections::BTreeMap<TransferId, OutboxOutcome>, intent_removed: bool, fx: &mut Fx) {
        if self.phase_of(group) != Some(BatchPhase::Mutating) {
            return;
        }
        let ids: Vec<TransferId> = self.remaining(group).into_iter().filter(|id| outcomes.get(id).is_some_and(|outcome| matches!(outcome, OutboxOutcome::Unconfirmed | OutboxOutcome::CompletedWithoutData { .. }) || self.stage_of(*id) == Some(TransferStage::Mutating))).collect();
        for &id in &ids {
            match &outcomes[&id] {
                OutboxOutcome::Unconfirmed => self.unconfirmed(id, fx),
                outcome @ (OutboxOutcome::Confirmed { .. } | OutboxOutcome::CompletedWithoutData { .. }) => self.remove_with(id, Removal::Confirmed(outcome.clone()), fx),
                OutboxOutcome::Discarded => self.remove_with(id, Removal::Discarded, fx),
                OutboxOutcome::UploadCancelled => self.remove_with(id, Removal::UploadCancelled, fx),
                OutboxOutcome::Rejected { error } | OutboxOutcome::Failed { error } => {
                    self.mark_failure(now, id, error.clone(), fx);
                    if intent_removed {
                        if let Some(transfer) = self.transfers.get_mut(&id) { transfer.intent_live = false; }
                    }
                }
                OutboxOutcome::Ended(cause) => { self.interrupt(id, cause.clone(), fx); self.rounds_idle(id, fx); }
            }
        }
        let changed: Vec<_> = ids.into_iter().filter(|id| matches!(self.stage_of(*id), Some(TransferStage::Removing | TransferStage::PersistingFailure))).collect();
        if !changed.is_empty() { self.store(&changed, StoreKind::MixedOutcomes, fx); }
    }

    /// After an element left: the others may be ready now, or the next single goes.
    pub(super) fn batch_after_removal(&mut self, now: crate::runtime::Time, id: TransferId, fx: &mut Fx) {
        let Some(group) = self.group_entry(id) else { return };
        match self.phase_of(group) {
            Some(BatchPhase::Collecting) => self.batch_release(now, group, fx),
            Some(BatchPhase::Singles) => self.single_next(group, fx),
            _ => {}
        }
    }

    /// An element of a batch in `Collecting` leaves: the others get new positions and sizes in the same write.
    pub(super) fn renumber_after(&mut self, id: TransferId) -> Vec<StoreOp> {
        let Some(group) = self.group_entry(id) else { return Vec::new() };
        let Some(entry) = self.groups.get(&group) else { return Vec::new() };
        let (joint, phase) = (entry.joint.clone(), entry.phase);
        let left: Vec<TransferId> = self.remaining(group).into_iter().filter(|other| *other != id).collect();
        let Some(renumber) = joint.renumber.filter(|_| phase == BatchPhase::Collecting && left.len() >= joint.minimum) else { return Vec::new() };
        let mut ops = Vec::new();
        for (index, other) in left.iter().enumerate() {
            let (position, size) = (renumber.start + index, left.len());
            let Some(transfer) = self.transfers.get_mut(other) else { continue };
            transfer.fields.insert(renumber.position_target.clone(), Value::from(position));
            transfer.fields.insert(renumber.size_target.clone(), Value::from(size));
            for (key, number) in [(&renumber.position_target, position), (&renumber.size_target, size)] {
                if let Some(body) = set_number(&transfer.mutation.body, key, number) {
                    transfer.mutation.body = body;
                }
                if let Some(source) = transfer.new_source.as_mut() {
                    if let Some(body) = set_number(&source.body, key, number) {
                        source.body = body;
                    }
                    if let Some(supplied) = source.request.variables.get_mut(key) {
                        *supplied = Value::from(number);
                    }
                }
            }
            ops.push(StoreOp::Numbers { model: transfer.mutation.model.clone(), row_id: transfer.mutation.row_id.clone(), writes: vec![(renumber.position.clone(), position as i64), (renumber.size.clone(), size as i64)] });
            let kind = if transfer.stage == TransferStage::AwaitingSource { UploadKind::AwaitingSource } else { UploadKind::SyncUpload };
            ops.push(StoreOp::Upload { row: upload_row(transfer, StoreKind::SyncUpload), kind });
        }
        ops
    }

    /// `Failed x Retry` of an element whose mutation failed: the file is on the server, the mutation goes again.
    pub(super) fn batch_retry_mutation(&mut self, id: TransferId, rep: crate::owners::contract::ReplyId, fx: &mut Fx) -> bool {
        let Some(group) = self.group_entry(id) else { return false };
        let Some(phase) = self.phase_of(group).filter(|phase| *phase != BatchPhase::Collecting) else { return false };
        let ids: Vec<TransferId> = if phase == BatchPhase::Mutating { self.remaining(group).into_iter().filter(|member| self.stage_of(*member) == Some(TransferStage::Failed)).collect() } else { vec![id] };
        self.enter_mutation_retry(&ids, id, rep, fx);
        self.request_mutation_retry(&ids, fx);
        true
    }

    /// The selected members hold a round from here until a refusal or the outcome of the mutation (P-XFER-05).
    pub(super) fn enter_mutation_retry(&mut self, ids: &[TransferId], waiter: TransferId, rep: crate::owners::contract::ReplyId, fx: &mut Fx) {
        for &member in ids {
            if let Some(transfer) = self.transfers.get_mut(&member) {
                transfer.next_step = NextStep::Mutation;
                transfer.stage = TransferStage::PersistingRetry;
            }
        }
        if let Some(transfer) = self.transfers.get_mut(&waiter) {
            transfer.retry_reply = Some(rep);
        }
        self.rounds_cover(ids.to_vec(), fx);
    }

    pub(super) fn request_mutation_retry(&mut self, ids: &[TransferId], fx: &mut Fx) {
        let Some(&first) = ids.first() else { return };
        for id in ids {
            if let Some(transfer) = self.transfers.get_mut(id) { transfer.waits_outbox = true; }
        }
        let Some(transfer) = self.transfers.get(&first) else { return };
        let (model, row_id) = self.groups.get(&transfer.batch_id.unwrap_or(0)).filter(|entry| entry.phase == BatchPhase::Mutating).and_then(|entry| entry.op_row.clone()).unwrap_or((transfer.mutation.model.clone(), transfer.mutation.row_id.clone()));
        let uploads = ids.iter().filter_map(|id| self.transfers.get(id)).map(|transfer| upload_row(transfer, StoreKind::Retrying)).collect();
        fx.push(Effect::Send(Outbound::new(self.peers.outbox, OutboxInput::RetryTransfer { model, row_id, reply: NO_REPLY, uploads })));
    }

    pub(super) fn retry_mutation_outcome(&mut self, cycles: &[(TransferId, CycleId)], result: Result<i64, super::outbox::Fault>, fx: &mut Fx) {
        // A committed consent of the user: the unconfirmed uploads repeat their final write.
        let consented: Vec<_> = cycles.iter().filter(|(id, cycle)| result.is_ok() && self.transfers.get(id).is_some_and(|transfer| transfer.stage == TransferStage::Unconfirmed && transfer.cycle_id.checked_add(1) == Some(*cycle))).map(|(id, _)| *id).collect();
        if !consented.is_empty() {
            self.retry_mutation_committed(&consented, fx);
            return self.rounds_cover(consented, fx);
        }
        if cycles.is_empty() || cycles.iter().any(|(id, cycle)| self.transfers.get(id).is_none_or(|transfer| transfer.stage != TransferStage::PersistingRetry || !transfer.waits_outbox || transfer.cycle_id.checked_add(1) != Some(*cycle))) { return; }
        let ids: Vec<_> = cycles.iter().map(|(id, _)| *id).collect();
        for id in &ids {
            if let Some(transfer) = self.transfers.get_mut(id) { transfer.waits_outbox = false; }
        }
        match result {
            Ok(_) => self.retry_mutation_committed(&ids, fx),
            Err(fault) => for id in ids {
                let Some(transfer) = self.transfers.get_mut(&id) else { continue };
                transfer.stage = TransferStage::Failed;
                match transfer.retry_reply.take() {
                    Some(rep) if matches!(fault, super::outbox::Fault::NotFound) && !transfer.intent_live => {
                        let key = transfer.key.clone();
                        self.retry(&key, None, rep, fx);
                    }
                    rep => {
                        if let Some(rep) = rep { reply(fx, rep, TransferAnswer::Err(fault.clone())); }
                        self.refuse_joined(id, &fault, fx);
                    }
                }
                if self.stage_of(id) == Some(TransferStage::Failed) { self.rounds_idle(id, fx); }
            },
        }
    }

    /// `PersistingRetry x Committed` with the mutation as the next step: the same stored mutation goes again.
    pub(super) fn retry_mutation_committed(&mut self, ids: &[TransferId], fx: &mut Fx) {
        for &id in ids {
            let Some(transfer) = self.transfers.get_mut(&id) else { continue };
            transfer.cycle_id += 1;
            transfer.stage = TransferStage::Mutating;
            transfer.error = None;
            transfer.failed_at = None;
            let rep = transfer.retry_reply.take();
            let receipt = self.receipt(id);
            if let Some(rep) = rep {
                reply(fx, rep, TransferAnswer::Receipt(receipt));
            }
            self.answer_joined(id, fx);
            self.show(id, Shown::Uploading { progress: 100 }, fx);
        }
    }
}
