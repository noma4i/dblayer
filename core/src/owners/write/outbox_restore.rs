//! Owner `Outbox`: the opening (`Restored`, `RegisterOperations`, `RestoreReady`) and the phase `Restoring` with the held calls.


use super::operation_status::OperationStatus;
use super::outbox::{Outbox, OutboxState};
use super::outbox_types::*;

use crate::owners::contract::{Online};


use crate::runtime::{Effect, Effects};



impl OutboxState {
    /// The class of a restored intent: every intent goes to exactly one class.
    pub(super) fn classify(&mut self, now: u64, item: StoredOp, pending_lost: bool, fx: &mut Effects<Outbox>) {
        let op_id = item.op_id;
        let (model, action) = (item.op.model.clone(), item.op.action.clone());
        if item.restore_failed.is_some() {
            self.add_operation(op_id, item.op, Stage::Failed, item.created_at);
            if let Some(operation) = self.ops.get_mut(&op_id) {
                operation.restore_element = item.restore_element;
            }
            return self.restored_failed(op_id, "RestoreFailed".into(), fx);
        }
        if item.status == OperationStatus::Unconfirmed {
            self.add_operation(op_id, item.op, Stage::Unconfirmed, item.created_at);
            if let Some(operation) = self.ops.get_mut(&op_id) {
                operation.attempts = item.attempts;
                operation.cycle_id = item.cycle_id.max(1);
                operation.sent = true;
            }
            return;
        }
        if !self.declarations.contains(&(model.clone(), action.clone())) {
            if self.complete {
                return self.fail_undeclared(item, pending_lost, fx);
            }
            self.add_operation(op_id, item.op.clone(), Stage::WaitingDeclaration, item.created_at);
            self.waiting.insert(op_id, (item, pending_lost));
            return;
        }
        let StoredOp { answered, op, created_at, status, pending, attempts, cycle_id, cause, consented, .. } = item;
        self.add_operation(op_id, op, Stage::Queued, created_at);
        if let Some(operation) = self.ops.get_mut(&op_id) {
            operation.consented = consented;
            operation.attempts = attempts;
            operation.cause = cause;
            operation.cause_stored = cause;
            operation.cycle_id = cycle_id.max(1);
            operation.sent = pending.is_some() || attempts == 0;
            operation.attempt_unsent = pending.is_none() && attempts >= 1;
            if !pending_lost { if let Some((request_id, _)) = &pending { operation.request_id = *request_id; operation.pending_owned = true; } }
        }
        if pending_lost && !matches!(answered, Some((_, crate::owners::session::StoredAnswer::Unconfirmed | crate::owners::session::StoredAnswer::CompletedWithoutData { .. }))) {
            return self.restored_failed(op_id, "StateLost".into(), fx);
        }
        if let Some((request_id, answer)) = answered {
            if let Some(operation) = self.ops.get_mut(&op_id) {
                operation.request_id = request_id;
                operation.stage = Stage::Sending;
            }
            return match crate::owners::session::session_answer(answer) {
                Ok(body) => {
                    if let Some(operation) = self.ops.get_mut(&op_id) {
                        operation.stage = Stage::Landing;
                        operation.rows_pending = true;
                    }
                    self.decode_answer(op_id, body, fx)
                }
                Err(error) => self.answered(now, request_id, crate::owners::session::AuthorOutcome::Error { class: crate::owners::contract::ErrorClass::Permanent, error, pending_retained: false }, fx),
            };
        }
        if status == OperationStatus::Failed {
            return self.restored_failed(op_id, "refused".into(), fx);
        }
        if attempts >= ATTEMPT_LIMIT {
            return self.fail_exhausted(op_id, fx);
        }
        self.try_start(now, op_id, fx);
    }

    /// The registration is complete and the operation of a saved intent is not in it: the intent fails with the refusal, the held pair goes to Session.
    fn fail_undeclared(&mut self, item: StoredOp, pending_lost: bool, fx: &mut Effects<Outbox>) {
        let StoredOp { op_id, op, created_at, pending, attempts, cycle_id, .. } = item;
        let error = super::failure::undeclared(&op.model, &op.action);
        self.add_operation(op_id, op, Stage::Queued, created_at);
        if let Some(operation) = self.ops.get_mut(&op_id) {
            operation.attempts = attempts;
            operation.cycle_id = cycle_id.max(1);
            if let (Some((request_id, _)), false) = (&pending, pending_lost) { operation.request_id = *request_id; operation.pending_owned = true; }
        }
        self.fail_with(op_id, error, fx);
    }

    /// No operation owns these answers: one batch takes them out, nothing waits for its result.
    pub(super) fn remove_orphan_answers(&mut self, request_ids: Vec<crate::owners::contract::RequestId>, fx: &mut Effects<Outbox>) {
        if request_ids.is_empty() {
            return;
        }
        let batch = self.next_batch;
        self.next_batch += 1;
        let ops = request_ids.into_iter().map(|request_id| crate::owners::store::StoreOp::RemoveAnswer { request_id }).collect();
        self.commit(batch, ops, 0, fx);
    }

    pub(super) fn restored_failed(&mut self, op_id: OpId, error: String, fx: &mut Effects<Outbox>) {
        self.hand_pair_to_session(op_id, fx);
        if let Some(operation) = self.ops.get_mut(&op_id) {
            operation.stage = Stage::Failed;
            operation.error = Some(error.clone());
            let cycle = operation.cycle_id;
            operation.failed_errors.insert(cycle, error);
        }
    }

    pub(super) fn restored(&mut self, now: u64, stored: Vec<StoredOp>, pending_lost: bool, fx: &mut Effects<Outbox>) {
        let mut stored = stored;
        stored.sort_by_key(|item| item.op_id);
        for mut item in stored {
            let api_write = Self::api_write(&item.op);
            if api_write && (item.pending.is_some() || item.answered.is_some()) { item.removed_rows.clear(); }
            if item.removed_rows.is_empty() || item.restore_failed.is_some() || (self.complete && !self.declarations.contains(&(item.op.model.clone(), item.op.action.clone()))) {
                self.classify(now, item, pending_lost, fx);
                continue;
            }
            let op_id = item.op_id;
            let rows = item.removed_rows.clone();
            self.add_operation(op_id, item.op.clone(), Stage::WaitingDeclaration, item.created_at);
            if let Some(operation) = self.ops.get_mut(&op_id) {
                operation.attempts = item.attempts;
                operation.cycle_id = item.cycle_id.max(1);
                if let Some((request_id, _)) = &item.answered { operation.request_id = *request_id; }
                if let Some((request_id, _)) = item.pending {
                    operation.request_id = request_id;
                    operation.pending_owned = true;
                }
            }
            self.waiting.insert(op_id, (item, pending_lost));
            for (model, row_id, revision) in rows { self.row_removed(&model, &row_id, revision, fx); }
            if api_write { self.leave_with_row(op_id, fx); }
        }
    }

    pub(super) fn register(&mut self, now: u64, declarations: Vec<(String, String)>, complete: bool, fx: &mut Effects<Outbox>) {
        self.declarations.extend(declarations);
        self.complete = complete;
        if self.phase == Phase::Restoring {
            return;
        }
        let ready: Vec<OpId> = self.waiting.iter().filter(|(id, (item, _))| !self.member_removals.contains_key(id) && if self.declarations.contains(&(item.op.model.clone(), item.op.action.clone())) { item.removed_rows.is_empty() } else { self.complete }).map(|(op_id, _)| *op_id).collect();
        for op_id in ready {
            if let Some((item, pending_lost)) = self.waiting.remove(&op_id) {
                self.classify(now, item, pending_lost, fx);
            }
        }
    }

    /// `RestoreReady`: the network effects of the restored operations go out in the order of `seq`.
    pub(super) fn restore_ready(&mut self, now: u64, fx: &mut Effects<Outbox>) {
        if self.phase != Phase::Classified {
            return;
        }
        self.phase = Phase::Ready;
        let orphaned: Vec<OpId> = self.orphan_transfers.iter().copied().filter(|id| self.ops.contains_key(id)).collect();
        for op_id in orphaned {
            self.waiting.remove(&op_id);
            self.start_discard(op_id, super::outbox_types::Why::Discarded, fx);
        }
        let mut deferred = std::mem::take(&mut self.deferred);
        deferred.sort_unstable();
        for op_id in deferred {
            if self.stage_of(op_id) == Some(Stage::PersistingAttempt) {
                self.store(op_id, CommitKind::Attempt, fx);
            }
        }
        self.drain(now, fx);
    }

    /// Every held call gets exactly one answer.
    pub(super) fn answer_held(&mut self, cause: crate::ffi::EndCause, fx: &mut Effects<Outbox>) {
        let fault = Fault::Ended(cause.clone());
        for input in std::mem::take(&mut self.held) {
            match input {
                OutboxInput::Submit { reply, .. } | OutboxInput::Retry { reply, .. } | OutboxInput::Discard { reply, .. } | OutboxInput::DiscardTransfer { reply, .. } | OutboxInput::SendAgain { reply, .. } => Self::reply(fx, reply, OutboxAnswer::Err(fault.clone())),
                OutboxInput::RetryTransfer { uploads, .. } => self.retry_transfer_answer(uploads.into_iter().map(|row| (row.transfer_id, row.cycle_id)).collect(), Err(fault.clone()), fx),
                OutboxInput::Outcome { reply, .. } => Self::reply(fx, reply, OutboxAnswer::Outcome(OutboxOutcome::Ended(cause.clone()))),
                OutboxInput::ReserveOp { target, .. } => self.opened(fx, target, Err(fault.clone())),
                OutboxInput::ReserveActiveReplacement { target, .. } => self.replaced(fx, target, Err(fault.clone())),
                OutboxInput::ReserveReplacement { target, .. } => if let Some(transfer) = self.peers.transfer { fx.push(Effect::Send(crate::runtime::Outbound::new(transfer, super::transfer::TransferInput::ReplacementReserved { target, result: Err(fault.clone()) }))); },
                _ => {}
            }
        }
    }

    /// `Restoring`: the owner holds the calls until `Restored`.
    pub(super) fn restoring(&mut self, now: u64, input: OutboxInput, fx: &mut Effects<Outbox>) {
        match input {
            OutboxInput::Submit { epoch, op, reply } => {
                if epoch == self.epoch {
                    self.held.push(OutboxInput::Submit { epoch, op, reply });
                } else {
                    Self::reply(fx, reply, OutboxAnswer::Err(Fault::NoSession));
                }
            }
            OutboxInput::ReservedFloor { op_id } => self.next_op = self.next_op.max(op_id + 1),
            held @ (OutboxInput::CloudRowsErased { .. } | OutboxInput::ReserveOp { .. } | OutboxInput::ReserveReplacement { .. } | OutboxInput::ReserveActiveReplacement { .. } | OutboxInput::FinishReplacement { .. } | OutboxInput::SubmitReserved { .. } | OutboxInput::RowRemoved { .. } | OutboxInput::AliasFacts { .. }) => self.held.push(held),
            held @ (OutboxInput::Retry { .. } | OutboxInput::RetryTransfer { .. } | OutboxInput::Discard { .. } | OutboxInput::DiscardTransfer { .. } | OutboxInput::CancelTransfer { .. } | OutboxInput::Outcome { .. } | OutboxInput::SendAgain { .. }) => self.held.push(held),
            OutboxInput::Online(Online(on)) => { self.online = Some(on); self.physical = on; }
            OutboxInput::Access { physical, ordinary } => { self.online = Some(ordinary); self.physical = physical; }
            OutboxInput::EpochStarted(started) => {
                fx.push(Effect::Run(OutboxEffect::Started { epoch: started.epoch }));
                fx.push(Effect::Run(OutboxEffect::SnapshotRequest { epoch: started.epoch }));
            }
            OutboxInput::RegisterOperations { declarations, complete } => { self.declarations.extend(declarations); self.complete = complete; }
            OutboxInput::AliasesRestored { aliases, ended } => { self.aliases = super::alias_map::AliasMap::restored(aliases); self.ended_creates = ended; }
            OutboxInput::OrphanTransfers { op_ids } => self.orphan_transfers.extend(op_ids),
            OutboxInput::EpochEnded(ended) => {
                self.ended = true;
                self.answer_held(crate::ffi::EndCause::of(ended.cause), fx);
            }
            OutboxInput::Closing => {
                self.answer_held(crate::ffi::EndCause::Closed, fx);
                self.closing = true;
                self.maybe_drained(fx);
            }
            OutboxInput::Restored { ops, pending_lost } if !self.ended => {
                self.phase = Phase::Classified;
                self.restored(now, ops, pending_lost, fx);
                fx.push(Effect::Run(OutboxEffect::RestoreClassified { epoch: self.epoch }));
                self.replay_held(now, fx);
            }
            OutboxInput::RestoreFailed { error } if !self.ended => {
                self.queue_error = Some(error);
                self.phase = Phase::Classified;
                fx.push(Effect::Run(OutboxEffect::RestoreClassified { epoch: self.epoch }));
                self.replay_held(now, fx);
            }
            OutboxInput::OrphanAnswers { .. } | OutboxInput::Resolve { .. } | OutboxInput::LocalWrite { .. } | OutboxInput::Expire { .. } | OutboxInput::ArmExpiry { .. } | OutboxInput::DisarmExpiry { .. } | OutboxInput::RowsGone { .. } | OutboxInput::ArmReset { .. } | OutboxInput::ResetField { .. } | OutboxInput::ExpireRow { .. } | OutboxInput::Committed(_) | OutboxInput::Rejected(_) => self.handle(now, input, fx),
            _ => {}
        }
    }

    pub(super) fn replay_held(&mut self, now: u64, fx: &mut Effects<Outbox>) {
        for input in std::mem::take(&mut self.held) {
            self.handle(now, input, fx);
        }
    }

}
