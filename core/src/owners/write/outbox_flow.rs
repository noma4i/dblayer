//! Owner `Outbox`: the rows of the table for the network, the retry timers, `retry`, `discard`, `outcome`, `Submit` and `Online`.


use super::outbox::{Batch, MemberRemoval, Outbox, OutboxState};
use super::outbox_types::*;
use crate::owners::contract::RequestId;

use crate::owners::contract::{RejectReason, ReplyId};

use crate::owners::store::RowValue;
use crate::owners::session::SessionInput;
use crate::runtime::{Effect, Effects, Epoch, Outbound, ScheduleId};



/// What the decoded answer of a mutation carries.
pub(super) struct Answered {
    pub rows: Vec<(String, Vec<RowValue>)>,
    pub swaps: Vec<(String, String)>,
    pub stale: Vec<(String, String)>,
    pub result: Option<String>,
    pub missing: Vec<String>,
    pub missing_destroy: bool,
    pub unreadable: bool,
}

impl OutboxState {
    /// The rows of a saved answer arrived: the operation goes on as one whose live answer arrived.
    pub(super) fn rows_arrived(&mut self, op_id: OpId) {
        if let Some(operation) = self.ops.get_mut(&op_id).filter(|operation| operation.rows_pending && operation.stage == Stage::Landing) {
            operation.rows_pending = false;
            operation.stage = Stage::Sending;
        }
    }

    pub(super) fn on_response(&mut self, now: u64, op_id: OpId, answer: Answered, errors: Option<bool>, fx: &mut Effects<Outbox>) {
        if self.removed.contains(&op_id) { return; }
        let Answered { rows, swaps, stale, result, missing, missing_destroy, unreadable } = answer;
        self.rows_arrived(op_id);
        if self.stage_of(op_id) != Some(Stage::Sending) {
            return;
        }
        if let Some(operation) = self.ops.get_mut(&op_id) { operation.pair_in_flight = false; operation.path_bounced = false; }
        if let Some(temporary) = errors {
            return self.transport_failed(now, op_id, temporary, None, fx);
        }
        if let Some(operation) = self.ops.get_mut(&op_id) {
            operation.stage = Stage::Landing;
            operation.landed = swaps.iter().find(|(temp, _)| *temp == operation.op.row_id).or(swaps.first()).map(|(_, real)| real.clone()).or_else(|| rows.iter().find(|(model, _)| *model == operation.op.model).and_then(|(_, rows)| rows.last()).map(|row| row.row_id.clone()));
            operation.landing = rows;
            operation.missing_destroy = missing_destroy;
            operation.swaps = swaps;
            operation.missing = missing;
            operation.stale = stale;
            operation.result = result;
        }
        if unreadable { self.without_rows(op_id, CommitKind::Land, fx) } else { self.store(op_id, CommitKind::Land, fx) }
        self.drain(now, fx);
    }

    /// The outcome of an attempt that did not answer: its cause replaces the kept one in memory and, when it differs from the row, in a Store batch before the wait of the Backoff.
    pub(super) fn transport_failed(&mut self, now: u64, op_id: OpId, temporary: bool, cause: Option<crate::value::sync::FailureKind>, fx: &mut Effects<Outbox>) {
        if self.removed.contains(&op_id) { return; }
        self.protect_request(op_id, Fault::PreviousUploadRunning, fx);
        if self.stage_of(op_id) != Some(Stage::Sending) {
            return;
        }
        if let Some(operation) = self.ops.get_mut(&op_id) { operation.pair_in_flight = false; operation.cause = cause; }
        if self.ops.get(&op_id).is_some_and(|operation| operation.cause != operation.cause_stored) {
            if let Some(operation) = self.ops.get_mut(&op_id) { operation.cause_stored = operation.cause; }
            self.store(op_id, CommitKind::Cause, fx);
        }
        if !temporary {
            self.reject_or_keep(op_id, fx);
            return self.drain(now, fx);
        }
        let attempts = self.ops[&op_id].attempts;
        if attempts >= ATTEMPT_LIMIT {
            self.fail_exhausted(op_id, fx);
        } else if self.eligible_op(op_id) && !self.ops.get_mut(&op_id).is_some_and(|operation| std::mem::take(&mut operation.path_bounced)) {
            if let Some(operation) = self.ops.get_mut(&op_id) {
                operation.waiting_retry = true;
            }
            self.retry_timer(op_id, fx);
        } else {
            self.requeue(op_id, fx);
        }
        self.drain(now, fx);
    }

    pub(super) fn retry_due(&mut self, op_id: OpId, cycle_id: u64, fx: &mut Effects<Outbox>) {
        if self.ops.get(&op_id).is_none_or(|operation| operation.cycle_id != cycle_id) {
            return;
        }
        if self.ops[&op_id].cancels.is_some_and(|created| created != op_id) && self.stage_of(op_id) == Some(Stage::RollingBack(Why::Discarded)) { return; }
        if self.removed.contains(&op_id) {
            return self.remove_row_operation(op_id, fx);
        }
        if self.reserved(op_id) { return; }
        if self.stage_of(op_id) == Some(Stage::Sending) && !self.ops[&op_id].waiting_retry {
            return;
        }
        match self.stage_of(op_id) {
            Some(Stage::Sending) if self.eligible_op(op_id) && self.slots_taken() - usize::from(!self.ops[&op_id].waiting_retry) >= DRAIN_LIMIT => {
                self.requeue(op_id, fx);
            }
            Some(Stage::Sending) if self.eligible_op(op_id) => {
                if self.ops[&op_id].attempts < ATTEMPT_LIMIT {
                    self.begin_attempt(op_id, fx);
                } else {
                    self.fail_exhausted(op_id, fx);
                }
            }
            Some(Stage::PersistingAttempt) => self.store(op_id, CommitKind::Attempt, fx),
            Some(Stage::Landing) => self.store(op_id, CommitKind::Land, fx),
            Some(Stage::RollingBack(_)) => self.store(op_id, CommitKind::Rollback, fx),
            Some(Stage::MarkingFailed) => self.store(op_id, CommitKind::ErrorMark, fx),
            Some(Stage::MarkingUnconfirmed) => self.store(op_id, CommitKind::Unconfirmed, fx),
            _ => {}
        }
    }

    pub(super) fn retry_transfer(&mut self, model: &str, row: &str, reply: ReplyId, uploads: Vec<crate::owners::store::UploadRow>, fx: &mut Effects<Outbox>) {
        let ids: Vec<_> = uploads.iter().map(|upload| (upload.transfer_id, upload.cycle_id)).collect();
        let Some(op_id) = self.open_on_row(model, row, None) else {
            self.retry_transfer_answer(ids, Err(Fault::NotFound), fx);
            return;
        };
        if Self::defers_retry(self.ops[&op_id].stage) {
            self.retry_transfer_waiting.push((op_id, model.into(), row.into(), reply, uploads));
            return;
        }
        if matches!(self.ops[&op_id].stage, Stage::Queued | Stage::PersistingAttempt | Stage::Sending | Stage::Landing | Stage::Failed) && self.retry_transfer_current(op_id, &ids, fx) { return; }
        if self.ops[&op_id].stage != Stage::Failed {
            self.retry_transfer_answer(ids, Err(Fault::InFlight), fx);
            return;
        }
        if matches!(self.ops[&op_id].error.as_deref(), Some("RestoreFailed" | "StateLost")) {
            let error = if self.ops[&op_id].error.as_deref() == Some("StateLost") { Fault::StateLost } else { Fault::RestoreFailed };
            self.retry_transfer_answer(ids, Err(error), fx);
            return;
        }
        let supplied: std::collections::BTreeMap<_, _> = uploads.iter().map(|upload| (upload.transfer_id, upload.cycle_id)).collect();
        let valid = supplied.len() == uploads.len() && match &self.ops[&op_id].op.origin {
            OpSource::Api => false,
            OpSource::Transfer { transfer_id, cycle_id } => supplied.len() == 1 && supplied.get(transfer_id).copied() == cycle_id.checked_add(1),
            OpSource::TransferGroup { members, .. } => supplied.len() == members.len() && members.iter().all(|member| supplied.get(&member.transfer_id).copied() == member.cycle_id.checked_add(1)),
        };
        if !valid { self.retry_transfer_answer(ids, Err(Fault::Invalid), fx); return; }
        let Some(operation) = self.ops.get(&op_id) else {
            self.retry_transfer_answer(ids, Err(Fault::NotFound), fx);
            return;
        };
        let mut origin = operation.op.origin.clone();
        match &mut origin {
            OpSource::Api => { self.retry_transfer_answer(ids, Err(Fault::Invalid), fx); return; }
            OpSource::Transfer { transfer_id, cycle_id } => {
                let Some(next) = supplied.get(&*transfer_id) else { self.retry_transfer_answer(ids, Err(Fault::Invalid), fx); return };
                *cycle_id = *next;
            }
            OpSource::TransferGroup { members, .. } => for member in members {
                let Some(next) = supplied.get(&member.transfer_id) else { self.retry_transfer_answer(ids, Err(Fault::Invalid), fx); return };
                member.cycle_id = *next;
            },
        }
        let Some(operation) = self.ops.get_mut(&op_id) else {
            self.retry_transfer_answer(ids, Err(Fault::NotFound), fx);
            return;
        };
        operation.op.origin = origin;
        operation.retry_uploads = uploads;
        self.retry(model, row, None, reply, fx);
    }

    pub(super) fn retry(&mut self, model: &str, row: &str, action: Option<&str>, reply: ReplyId, fx: &mut Effects<Outbox>) {
        let Some(op_id) = self.open_on_row(model, row, action) else {
            return Self::reply(fx, reply, OutboxAnswer::Err(Fault::NotFound));
        };
        self.retry_op(op_id, reply, fx);
    }

    pub(super) fn defers_retry(stage: Stage) -> bool { matches!(stage, Stage::RollingBack(_) | Stage::MarkingFailed | Stage::MarkingUnconfirmed) }

    pub(super) fn run_waiting_commands(&mut self, fx: &mut Effects<Outbox>) {
        let mut blocked: Vec<OpId> = Vec::new();
        for (op_id, reply, held) in std::mem::take(&mut self.discard_waiting) {
            let stage = self.ops.get(&op_id).map(|operation| operation.stage);
            let defers = stage.is_some_and(|stage| match held { Held::Retry => Self::defers_retry(stage), Held::Discard | Held::Cancel { .. } => Self::defers_discard(stage) });
            if defers || blocked.contains(&op_id) {
                blocked.push(op_id);
                self.discard_waiting.push((op_id, reply, held));
                continue;
            }
            match (held, stage) {
                (Held::Retry, None) => Self::reply(fx, reply, OutboxAnswer::Err(Fault::NotFound)),
                (Held::Retry, Some(_)) => self.retry_op(op_id, reply, fx),
                (Held::Discard, _) => self.discard_op(op_id, reply, fx),
                (Held::Cancel { transfer_id, cycle_id }, _) => self.cancel_transfer(self.epoch, (transfer_id, cycle_id), fx),
            }
        }
        let waiting = std::mem::take(&mut self.retry_transfer_waiting);
        for (op_id, model, row, reply, uploads) in waiting {
            match self.ops.get(&op_id).map(|operation| operation.stage) {
                Some(stage) if Self::defers_retry(stage) => self.retry_transfer_waiting.push((op_id, model, row, reply, uploads)),
                _ => self.retry_transfer(&model, &row, reply, uploads, fx),
            }
        }
    }

    /// The consent of the user to 1 repeat of an unconfirmed final write: Store checks the key and the frozen receipt.
    pub(super) fn send_again(&mut self, op_id: OpId, key: String, reply: ReplyId, fx: &mut Effects<Outbox>) {
        let Some(operation) = self.ops.get(&op_id) else { return Self::reply(fx, reply, OutboxAnswer::Err(Fault::NotFound)) };
        let pending = self.batches.values().any(|batch| matches!(batch, Batch::Consent { op_id: id, .. } if *id == op_id));
        if pending || operation.stage != Stage::Unconfirmed || self.removed.contains(&op_id) || !self.eligible_op(op_id) {
            return Self::reply(fx, reply, OutboxAnswer::Err(Fault::InFlight));
        }
        let cycle_id = operation.cycle_id + 1;
        let uploads = operation.op.origin.cycles();
        let batch = self.next_batch;
        self.next_batch += 1;
        self.batches.insert(batch, Batch::Consent { op_id, reply, cycle_id });
        self.commit(batch, vec![crate::owners::store::StoreOp::Consent { op_id, key, cycle_id, uploads }], 0, fx);
    }

    fn retry_op(&mut self, op_id: OpId, reply: ReplyId, fx: &mut Effects<Outbox>) {
        let receipt = self.receipt(op_id, 0);
        match self.ops[&op_id].stage {
            Stage::Submitting | Stage::MarkingRetry => self.retry_waiters.push((op_id, reply)),
            Stage::RollingBack(_) | Stage::MarkingFailed | Stage::MarkingUnconfirmed => self.discard_waiting.push((op_id, reply, Held::Retry)),
            Stage::Queued | Stage::PersistingAttempt | Stage::Sending | Stage::Landing => Self::reply(fx, reply, OutboxAnswer::Receipt(receipt)),
            Stage::WaitingDeclaration | Stage::Unconfirmed => Self::reply(fx, reply, OutboxAnswer::Err(Fault::InFlight)),
            Stage::Failed => match self.ops[&op_id].error.as_deref() {
                Some("RestoreFailed") => Self::reply(fx, reply, OutboxAnswer::Err(Fault::RestoreFailed)),
                Some("StateLost") => Self::reply(fx, reply, OutboxAnswer::Err(Fault::StateLost)),
                _ if self.complete && !self.declarations.contains(&(self.ops[&op_id].op.model.clone(), self.ops[&op_id].op.action.clone())) => {
                    let text = super::failure::undeclared_message(&self.ops[&op_id].op.model, &self.ops[&op_id].op.action);
                    Self::reply(fx, reply, OutboxAnswer::Err(Fault::Rejected(crate::owners::contract::RejectReason::Invalid(text))));
                }
                _ => {
                    if let Some(operation) = self.ops.get_mut(&op_id) {
                        operation.stage = Stage::MarkingRetry;
                        operation.cycle_id += 1;
                        operation.attempts = 1;
                        operation.sent = false;
                    }
                    self.retry_waiters.push((op_id, reply));
                    self.store(op_id, CommitKind::ClearMark, fx);
                }
            },
            Stage::Done => Self::reply(fx, reply, OutboxAnswer::Err(Fault::NotFound)),
        }
    }

    pub(super) fn discard(&mut self, model: &str, row: &str, action: Option<&str>, reply: ReplyId, fx: &mut Effects<Outbox>) {
        let Some(op_id) = self.open_on_row(model, row, action) else {
            return Self::reply(fx, reply, OutboxAnswer::Err(Fault::NotFound));
        };
        self.discard_op(op_id, reply, fx);
    }

    /// The stages of the internal steps of the library: a `Discard` waits in them for the stage the operation leaves to (D-392).
    pub(super) fn defers_discard(stage: Stage) -> bool { matches!(stage, Stage::Submitting | Stage::PersistingAttempt | Stage::MarkingFailed | Stage::MarkingRetry | Stage::MarkingUnconfirmed) }

    pub(super) fn discard_op(&mut self, op_id: OpId, reply: ReplyId, fx: &mut Effects<Outbox>) {
        if self.replacements.values().any(|old| *old == Some(op_id)) || self.active.values().any(|active| active.op_id == op_id) { return Self::reply(fx, reply, OutboxAnswer::Err(Fault::InFlight)); }
        match self.ops[&op_id].stage {
            Stage::Submitting | Stage::PersistingAttempt | Stage::MarkingFailed | Stage::MarkingRetry | Stage::MarkingUnconfirmed => self.discard_waiting.push((op_id, reply, Held::Discard)),
            Stage::Sending | Stage::Landing | Stage::WaitingDeclaration | Stage::Unconfirmed =>Self::reply(fx, reply, OutboxAnswer::Err(Fault::InFlight)),
            Stage::Queued | Stage::Failed => {
                self.discard_waiters.push((op_id, reply));
                self.start_discard(op_id, Why::Discarded, fx);
            }
            Stage::RollingBack(_) => self.discard_waiters.push((op_id, reply)),
            Stage::Done => Self::reply(fx, reply, OutboxAnswer::Err(Fault::NotFound)),
        }
    }

    pub(super) fn start_discard(&mut self, op_id: OpId, why: Why, fx: &mut Effects<Outbox>) {
        if let Some(operation) = self.ops.get_mut(&op_id) { operation.stage = Stage::RollingBack(why); }
        self.store(op_id, CommitKind::Rollback, fx);
    }

    /// An authoritative delete removed these intents and recorded `NOT_FOUND` for them in its transaction: each operation leaves with its row.
    /// An operation another path confirmed leaves the memory only from `Unconfirmed`: Store recorded its outcome, so nothing is answered or refused here.
    pub(super) fn rows_gone(&mut self, now: u64, ops: Vec<(OpId, crate::owners::store::OperationRemoval)>, fx: &mut Effects<Outbox>) {
        use crate::owners::store::OperationRemoval;
        for (op_id, cause) in ops {
            let Some(stage) = self.ops.get(&op_id).map(|operation| operation.stage) else { continue };
            match cause {
                OperationRemoval::TargetRemoved if stage != Stage::Done => self.leave_with_row(op_id, fx),
                OperationRemoval::IndependentlyConfirmed if stage == Stage::Unconfirmed => {
                    if let Some(operation) = self.ops.remove(&op_id) { self.bump_selection(&operation.op); }
                    self.drain(now, fx);
                }
                _ => {}
            }
        }
    }

    /// A write of the app other than `destroy`: the Store alone ends it on a server removal (`RowsGone`), because it keeps an admitted request (P-OUT-19).
    pub(super) fn api_write(op: &NewOp) -> bool { op.origin == OpSource::Api && op.action != "destroy" }

    pub(super) fn leave_with_row(&mut self, op_id: OpId, fx: &mut Effects<Outbox>) {
        self.protect_request(op_id, Fault::InFlight, fx);
        self.removed.insert(op_id);
        self.waiting.remove(&op_id);
        self.remove_row_operation(op_id, fx);
    }

    /// An operation that ended with no terminal batch writes the record of its outcome; it leaves the memory when the batch commits.
    pub(super) fn record_outcome(&mut self, op_id: OpId, outcome: &OutboxOutcome, fx: &mut Effects<Outbox>) {
        let Some(operation) = self.ops.get(&op_id) else { return };
        let record = Self::own_outcome_record(operation, outcome);
        let batch = self.next_batch;
        self.next_batch += 1;
        self.batches.insert(batch, Batch::Operation { op_id, kind: CommitKind::Record });
        self.commit(batch, vec![record], 0, fx);
    }

    pub(super) fn row_removed(&mut self, model: &str, row: &str, revision: u64, fx: &mut Effects<Outbox>) {
        let ids: Vec<_> = self.ops.values().filter(|operation| operation.stage != Stage::Done && Self::addresses_row(operation, model, row)).map(|operation| operation.op_id).collect();
        if !ids.is_empty() { self.bump_selection_row(model, row); }
        for op_id in ids {
            if let OpSource::TransferGroup { members, .. } = &self.ops[&op_id].op.origin {
                if let Some(member) = members.iter().find(|member| member.row_id == row).cloned() {
                    if let Some(pending) = self.member_removals.get_mut(&op_id) {
                        if pending.member.transfer_id != member.transfer_id { pending.deferred.push(OutboxInput::RowRemoved { model: model.into(), row_id: row.into(), revision }); }
                        continue;
                    }
                    if members.len() > 1 {
                        self.member_removals.entry(op_id).or_insert(MemberRemoval { member, in_flight: false, storage_failures: 0, land_after_storage: false, deferred: Vec::new() });
                        self.store_member(op_id, fx);
                    } else {
                        self.waiting.remove(&op_id);
                        if let Some(operation) = self.ops.get_mut(&op_id) { operation.stage = Stage::RollingBack(Why::Discarded); }
                        self.store(op_id, CommitKind::Rollback, fx);
                    }
                    continue;
                }
            }
            if !Self::api_write(&self.ops[&op_id].op) { self.leave_with_row(op_id, fx); }
        }
    }

    pub(super) fn member_leaves(&mut self, op_id: OpId, transfer_id: u64, cycle_id: u64, again: OutboxInput, fx: &mut Effects<Outbox>) -> Option<bool> {
        let OpSource::TransferGroup { members, .. } = &self.ops.get(&op_id)?.op.origin else { return None };
        let Some(member) = members.iter().find(|member| member.transfer_id == transfer_id && member.cycle_id == cycle_id).filter(|_| members.len() > 1).cloned() else { return None };
        if let Some(pending) = self.member_removals.get_mut(&op_id) {
            pending.deferred.push(again);
            return Some(false);
        }
        self.member_removals.insert(op_id, MemberRemoval { member, in_flight: false, storage_failures: 0, land_after_storage: false, deferred: Vec::new() });
        self.store_member(op_id, fx);
        Some(true)
    }

    pub(super) fn store_member(&mut self, op_id: OpId, fx: &mut Effects<Outbox>) {
        let Some(pending) = self.member_removals.get_mut(&op_id).filter(|pending| !pending.in_flight) else { return };
        pending.in_flight = true;
        let member = pending.member.clone();
        let Some(operation) = self.ops.get(&op_id) else { return };
        let OpSource::TransferGroup { batch_id, members } = &operation.op.origin else { return };
        let origin = crate::owners::store::IntentOrigin::TransferGroup { batch_id: *batch_id, transfer_ids: members.iter().filter(|other| other.transfer_id != member.transfer_id).map(|other| other.transfer_id).collect() };
        let batch = self.next_batch;
        self.next_batch += 1;
        self.batches.insert(batch, Batch::Member { op_id });
        self.commit(batch, vec![crate::owners::store::StoreOp::IntentOrigin { op_id, origin }, crate::owners::store::StoreOp::RemoveUploadByTransferId { transfer_id: member.transfer_id }, crate::owners::store::StoreOp::Outcome { owner: crate::owners::store::OutcomeOwner::Transfer, id: member.transfer_id, cycle_id: member.cycle_id, model: operation.op.model.clone(), outcome: OutboxOutcome::Discarded }], 0, fx);
    }

    pub(super) fn member_committed(&mut self, now: u64, op_id: OpId, fx: &mut Effects<Outbox>) {
        let Some(pending) = self.member_removals.remove(&op_id) else { return };
        if let Some(operation) = self.ops.get_mut(&op_id) {
            if let OpSource::TransferGroup { members, .. } = &mut operation.op.origin { members.retain(|member| member.transfer_id != pending.member.transfer_id); }
        }
        if let Some((item, _)) = self.waiting.get_mut(&op_id) {
            if let OpSource::TransferGroup { members, .. } = &mut item.op.origin { members.retain(|member| member.transfer_id != pending.member.transfer_id); }
            item.removed_rows.retain(|(_, row_id, _)| row_id != &pending.member.row_id);
        }
        if let Some(transfer) = self.peers.transfer { fx.push(Effect::Send(Outbound::new(transfer, super::transfer::TransferInput::MutationOutcome { transfer_id: pending.member.transfer_id, cycle_id: pending.member.cycle_id, outcome: OutboxOutcome::Discarded, intent_removed: false, row_never_created: false }))); }
        for input in pending.deferred { self.handle(now, input, fx); }
        if self.waiting.get(&op_id).is_some_and(|(item, _)| item.removed_rows.is_empty() && self.declarations.contains(&(item.op.model.clone(), item.op.action.clone()))) {
            if let Some((item, pending_lost)) = self.waiting.remove(&op_id) {
                self.ops.remove(&op_id);
                self.classify(now, item, pending_lost, fx);
            }
        }
    }

    pub(super) fn member_rejected(&mut self, now: u64, op_id: OpId, reason: RejectReason, fx: &mut Effects<Outbox>) {
        match &reason {
            RejectReason::NoSession | RejectReason::Closed => {
                self.member_removals.remove(&op_id);
                return self.finish(now, op_id, OutboxOutcome::Ended(end_cause(&reason)), false, fx);
            }
            RejectReason::Invalid(_) => return self.member_committed(now, op_id, fx),
            RejectReason::Storage(_) => {}
        }
        if let Some(pending) = self.member_removals.get_mut(&op_id) {
            pending.storage_failures = pending.storage_failures.saturating_add(1);
            if pending.storage_failures >= 2 && !pending.deferred.is_empty() {
                pending.land_after_storage = true;
                if let Some(operation) = self.ops.get_mut(&op_id) { if let OpSource::TransferGroup { members, .. } = &mut operation.op.origin { members.retain(|member| member.transfer_id != pending.member.transfer_id); } }
            }
        }
        if let Some(pending) = self.member_removals.get_mut(&op_id) { pending.in_flight = false; }
        let deferred = self.member_removals.get_mut(&op_id).map(|pending| std::mem::take(&mut pending.deferred)).unwrap_or_default();
        for input in deferred { self.handle(now, input, fx); }
    }

    /// The replacement batch of Transfer owns the intent of a proven reservation: no other write removes it meanwhile.
    pub(super) fn reserved(&self, op_id: OpId) -> bool { self.active.values().any(|active| active.op_id == op_id && active.proven) }

    pub(super) fn remove_row_operation(&mut self, op_id: OpId, fx: &mut Effects<Outbox>) {
        if self.reserved(op_id) || self.removing.contains(&op_id) || self.batches.values().any(|batch| matches!(batch, super::outbox::Batch::Operation { op_id: id, kind } if *id == op_id && *kind != CommitKind::Cause)) { return; }
        self.removing.insert(op_id);
        self.store(op_id, CommitKind::RemoveRow, fx);
    }

    pub(super) fn outcome(&mut self, receipt: Receipt, reply: ReplyId, discard_on_failure: bool, fx: &mut Effects<Outbox>) {
        if receipt.epoch != self.epoch {
            return Self::reply(fx, reply, OutboxAnswer::Err(Fault::NoSession));
        }
        let Some(operation) = self.ops.get(&receipt.op_id) else {
            fx.push(Effect::Run(OutboxEffect::ReadOutcome { reply, op_id: receipt.op_id, cycle_id: receipt.cycle_id }));
            return;
        };
        if let Some(error) = operation.failed_errors.get(&receipt.cycle_id).filter(|_| receipt.cycle_id != operation.cycle_id) {
            return Self::reply(fx, reply, OutboxAnswer::Outcome(OutboxOutcome::Failed { error: error.clone() }));
        }
        // An earlier cycle keeps the outcome Store saved for it.
        if receipt.cycle_id < operation.cycle_id {
            fx.push(Effect::Run(OutboxEffect::ReadOutcome { reply, op_id: receipt.op_id, cycle_id: receipt.cycle_id }));
            return;
        }
        match operation.stage {
            Stage::Done => match operation.outcome.clone() { Some(outcome) => Self::reply(fx, reply, OutboxAnswer::Outcome(outcome)), None => Self::reply(fx, reply, OutboxAnswer::Err(Fault::Internal)) },
            Stage::Failed if discard_on_failure && receipt.cycle_id == operation.cycle_id => {
                let error = operation.error.clone().unwrap_or_else(|| "refused".into());
                self.outcome_waiters.push((receipt.op_id, receipt.cycle_id, reply, true));
                self.discard_failed_outcome(receipt.op_id, receipt.cycle_id, error, fx);
            }
            Stage::Failed => Self::reply(fx, reply, OutboxAnswer::Outcome(OutboxOutcome::Failed { error: operation.error.clone().unwrap_or_else(|| "refused".into()) })),
            Stage::Unconfirmed => Self::reply(fx, reply, OutboxAnswer::Outcome(OutboxOutcome::Unconfirmed)),
            _ => self.outcome_waiters.push((receipt.op_id, receipt.cycle_id, reply, discard_on_failure)),
        }
    }

    /// `(none) x Submit`: an unsent `create` that a `destroy` of the same row cancels ends with it, the network is not called.
    pub(super) fn submit(&mut self, now: u64, epoch: Epoch, mut op: NewOp, reply: ReplyId, fx: &mut Effects<Outbox>) {
        if epoch != self.epoch {
            return Self::reply(fx, reply, OutboxAnswer::Err(Fault::NoSession));
        }
        if !self.declarations.contains(&(op.model.clone(), op.action.clone())) {
            return Self::reply(fx, reply, OutboxAnswer::Err(Fault::Invalid));
        }
        Self::resolve_operation(&self.aliases, &mut op);
        let row = op.row_id.clone();
        let unsent_create = (op.action == "destroy")
            .then(|| self.ops.values().find(|other| other.stage == Stage::Queued && !other.sent && other.op.action == "create" && other.op.model == op.model && other.op.row_id == row).map(|other| other.op_id))
            .flatten();
        let op_id = self.next_op;
        self.add_operation(op_id, op, Stage::Submitting, now);
        self.submit_replies.insert(op_id, reply);
        if let Some(created) = unsent_create {
            if let Some(operation) = self.ops.get_mut(&op_id) { operation.cancels = Some(created); }
            let sequence = self.ops[&created].sequence;
            let model = self.ops[&created].op.model.clone();
            for operation in self.ops.values_mut().filter(|other| other.op_id != op_id && other.sequence >= sequence && other.stage != Stage::Done && other.op.model == model && other.op.row_id == row) {
                operation.cancels = Some(created);
                operation.before_cancel = Some(operation.stage);
                operation.stage = Stage::RollingBack(Why::Discarded);
            }
            self.store(created, CommitKind::Rollback, fx);
        } else {
            self.store(op_id, CommitKind::Intent, fx);
        }
    }

    /// `ReserveOp`: the next `op_id` of the sequence, nothing is written. A reserved `op_id` that is not used is not given again.
    pub(super) fn reserve_op(&mut self, epoch: Epoch, target: ReserveTarget, fx: &mut Effects<Outbox>) {
        let result = if epoch == self.epoch {
            self.next_op += 1;
            Ok(self.next_op - 1)
        } else {
            Err(Fault::NoSession)
        };
        self.opened(fx, target, result);
    }

    pub(super) fn reserve_replacement(&mut self, epoch: Epoch, target: ReserveTarget, transfer_id: u64, cycle_id: u64, terminal_failure: bool, fx: &mut Effects<Outbox>) {
        let result = if epoch != self.epoch {
            Err(Fault::NoSession)
        } else if let ReserveTarget::Transfer(new_id) = target {
            let old = self.open_for_transfer(transfer_id, cycle_id);
            if old.is_some_and(|id| self.stage_of(id) != Some(Stage::Failed)) {
                Err(Fault::InFlight)
            } else if terminal_failure && old.and_then(|id| self.ops.get(&id)).is_some_and(|operation| matches!(operation.op.origin, OpSource::Transfer { .. }) && (operation.pending_owned || operation.pair_in_flight)) {
                Err(Fault::PreviousUploadRunning)
            } else if let Some(started) = old.and_then(|id| self.member_leaves(id, transfer_id, cycle_id, OutboxInput::ReserveReplacement { epoch, target, transfer_id, cycle_id, terminal_failure }, fx)) {
                if !started { return; }
                self.replacements.insert(new_id, None);
                let op_id = self.next_op;
                self.next_op += 1;
                Ok((op_id, None))
            } else {
                let operation = old.and_then(|id| self.ops.get_mut(&id)).map(|operation| {
                    operation.stage = Stage::RollingBack(Why::Discarded);
                    ReplacementOperation { op_id: operation.op_id, request_id: operation.request_id, release_pending: operation.pending_owned || operation.pair_in_flight }
                });
                self.replacements.insert(new_id, old);
                let op_id = self.next_op;
                self.next_op += 1;
                Ok((op_id, operation))
            }
        } else { Err(Fault::Invalid) };
        if let Some(transfer) = self.peers.transfer {
            fx.push(Effect::Send(Outbound::new(transfer, super::transfer::TransferInput::ReplacementReserved { target, result })));
        }
    }

    pub(super) fn finish_replacement(&mut self, now: u64, target: ReserveTarget, committed: bool, fx: &mut Effects<Outbox>) {
        let ReserveTarget::Transfer(id) = target else { return };
        let Some(Some(old)) = self.replacements.remove(&id) else { return };
        let active = self.active.remove(&id);
        if committed {
            self.removed.remove(&old);
            if let Some(operation) = self.ops.get_mut(&old) {
                if operation.pending_owned || operation.pair_in_flight {
                    operation.pending_owned = false;
                    operation.pair_in_flight = false;
                    if let Some(session) = self.peers.session { fx.push(Effect::Send(Outbound::new(session, SessionInput::Release { req_id: operation.request_id }))); }
                }
            }
            self.finish(now, old, OutboxOutcome::Discarded, true, fx);
        } else if self.removed.contains(&old) {
            self.remove_row_operation(old, fx);
        } else if let Some(active) = active {
            self.restore_active(now, active, fx);
        } else if let Some(operation) = self.ops.get_mut(&old) {
            operation.stage = Stage::Failed;
        }
    }

    pub(super) fn replaced(&self, fx: &mut Effects<Outbox>, target: ReserveTarget, result: Result<(OpId, Option<ReplacementOperation>), Fault>) {
        if let Some(transfer) = self.peers.transfer {
            fx.push(Effect::Send(Outbound::new(transfer, super::transfer::TransferInput::ReplacementReserved { target, result })));
        }
    }

    /// What `restore` of an active reservation allows: a queued operation nothing left for, or a request sent and not yet answered. Anything else is protected.
    fn active_restore(&self, op_id: OpId) -> Result<Restore, Fault> {
        let Some(operation) = self.ops.get(&op_id) else { return Err(Fault::NotFound) };
        let held = self.replacements.values().any(|old| *old == Some(op_id)) || self.active.values().any(|active| active.op_id == op_id) || self.waiting.contains_key(&op_id) || self.deferred.contains(&op_id) || self.removed.contains(&op_id);
        if held || matches!(operation.op.origin, OpSource::TransferGroup { .. }) { return Err(Fault::InFlight); }
        if operation.stage == Stage::Landing && matches!(operation.op.origin, OpSource::Transfer { .. }) { return Err(Fault::Landing); }
        if operation.pending_owned { return Err(Fault::PreviousUploadRunning); }
        // A lost path proves nothing about delivery: a sent request still asks Session.
        if operation.waiting_retry { return Err(Fault::InFlight); }
        match operation.stage {
            Stage::Queued if !operation.sent && !operation.pair_in_flight && !operation.path_bounced => Ok(Restore::Queued),
            Stage::Sending if operation.sent && operation.pair_in_flight => Ok(Restore::Sent),
            _ => Err(Fault::InFlight),
        }
    }

    pub(super) fn reserve_active_replacement(&mut self, epoch: Epoch, target: ReserveTarget, (transfer_id, cycle_id): (u64, u64), fx: &mut Effects<Outbox>) {
        let ReserveTarget::Transfer(new_id) = target else { return self.replaced(fx, target, Err(Fault::Invalid)) };
        let found = if epoch != self.epoch || self.ended { Err(Fault::NoSession) } else { self.open_for_transfer(transfer_id, cycle_id).ok_or(Fault::NotFound) };
        if let Err(fault) = found.and_then(|op_id| self.start_withdrawal(epoch, op_id, new_id, None, fx)) {
            self.replaced(fx, target, Err(fault));
        }
    }

    /// The one start of a withdrawal proof, keyed by `id`: a never sent operation is proven at once, a sent one asks Session.
    fn start_withdrawal(&mut self, epoch: Epoch, op_id: OpId, id: u64, cancel: Option<u64>, fx: &mut Effects<Outbox>) -> Result<(), Fault> {
        let restore = self.active_restore(op_id)?;
        let session = match restore {
            Restore::Sent => Some(self.peers.session.ok_or(Fault::NoSession)?),
            Restore::Queued => None,
        };
        let request_id = self.ops[&op_id].request_id;
        self.active.insert(id, ActiveReplacement { op_id, request_id, restore, proven: false, cancel });
        match session {
            Some(session) => fx.push(Effect::Send(Outbound::new(session, SessionInput::Withdraw { epoch, op_id, req_id: request_id, transfer: id }))),
            None => self.withdrawal_proven(id, fx),
        }
        Ok(())
    }

    fn withdrawal_proven(&mut self, id: u64, fx: &mut Effects<Outbox>) {
        match self.active.get(&id).map(|active| active.cancel) {
            Some(Some(_)) => self.cancel_proven(id, fx),
            Some(None) => self.reservation_proven(id, ReserveTarget::Transfer(id), fx),
            None => {}
        }
    }

    /// The withdrawal of the final request for `cancel_upload`: the same proof as for a replacement, then the ordinary discard.
    pub(super) fn cancel_transfer(&mut self, epoch: Epoch, (transfer_id, cycle_id): (u64, u64), fx: &mut Effects<Outbox>) {
        let found = if epoch != self.epoch || self.ended { None } else { self.open_for_transfer(transfer_id, cycle_id) };
        let Some(op_id) = found else { return self.cancel_refused(transfer_id, cycle_id, fx) };
        if Self::defers_discard(self.ops[&op_id].stage) {
            self.discard_waiting.push((op_id, crate::owners::write::transfer_types::NO_REPLY, Held::Cancel { transfer_id, cycle_id }));
            return;
        }
        if self.start_withdrawal(epoch, op_id, transfer_id, Some(cycle_id), fx).is_err() {
            self.cancel_refused(transfer_id, cycle_id, fx);
        }
    }

    /// A held `cancel` keeps a never sent operation from going out before its proof.
    pub(super) fn cancel_held(&self, op_id: OpId) -> bool {
        self.ops.get(&op_id).is_some_and(|operation| !operation.sent) && self.discard_waiting.iter().any(|(id, _, held)| *id == op_id && matches!(held, Held::Cancel { .. }))
    }

    fn cancel_proven(&mut self, transfer_id: u64, fx: &mut Effects<Outbox>) {
        let Some(active) = self.active.remove(&transfer_id) else { return };
        if let Some(operation) = self.ops.get_mut(&active.op_id) { operation.pair_in_flight = false; }
        self.start_discard(active.op_id, Why::UploadCancelled, fx);
    }

    pub(super) fn cancel_refused(&self, transfer_id: u64, cycle_id: u64, fx: &mut Effects<Outbox>) {
        if let Some(transfer) = self.peers.transfer {
            fx.push(Effect::Send(Outbound::new(transfer, super::transfer::TransferInput::CancelRefused { transfer_id, cycle_id })));
        }
    }

    fn refuse_withdrawal(&self, id: u64, active: &ActiveReplacement, fault: Fault, fx: &mut Effects<Outbox>) {
        match active.cancel {
            Some(cycle_id) => self.cancel_refused(id, cycle_id, fx),
            None => self.replaced(fx, ReserveTarget::Transfer(id), Err(fault)),
        }
    }

    /// The old request cannot be written or sent any more: the operation waits for the replacement commit and Transfer gets its reservation.
    fn reservation_proven(&mut self, new_id: u64, target: ReserveTarget, fx: &mut Effects<Outbox>) {
        let Some(active) = self.active.get_mut(&new_id) else { return };
        active.proven = true;
        let (op_id, request_id) = (active.op_id, active.request_id);
        if let Some(operation) = self.ops.get_mut(&op_id) {
            operation.stage = Stage::RollingBack(Why::Discarded);
            operation.pair_in_flight = false;
        }
        self.replacements.insert(new_id, Some(op_id));
        let reserved = self.next_op;
        self.next_op += 1;
        self.replaced(fx, target, Ok((reserved, Some(ReplacementOperation { op_id, request_id, release_pending: false }))));
    }

    /// `Withdrawn`: a proven withdrawal of a request that is still waiting for its answer gives the reservation, any other result protects the old request.
    pub(super) fn withdrawn(&mut self, epoch: Epoch, (op_id, req_id, new_id): (OpId, RequestId, u64), withdrawn: bool, fx: &mut Effects<Outbox>) {
        if epoch != self.epoch || !self.active.get(&new_id).is_some_and(|active| active.op_id == op_id && active.request_id == req_id && !active.proven) { return; }
        let live = self.ops.get(&op_id).is_some_and(|operation| operation.stage == Stage::Sending && operation.pair_in_flight);
        if withdrawn && live { return self.withdrawal_proven(new_id, fx); }
        let Some(active) = self.active.remove(&new_id) else { return };
        self.refuse_withdrawal(new_id, &active, if withdrawn { Fault::InFlight } else { Fault::PreviousUploadRunning }, fx);
    }

    /// An event of the request came before the answer of Session: the old request stays with its author and the reservation is refused with `fault`.
    pub(super) fn protect_request(&mut self, op_id: OpId, fault: Fault, fx: &mut Effects<Outbox>) {
        let Some(new_id) = self.active.iter().find(|(_, active)| active.op_id == op_id && !active.proven).map(|(id, _)| *id) else { return };
        let Some(active) = self.active.remove(&new_id) else { return };
        self.refuse_withdrawal(new_id, &active, fault, fx);
    }

    pub(super) fn end_withdrawals(&mut self, cause: crate::ffi::EndCause, fx: &mut Effects<Outbox>) {
        let waiting: Vec<u64> = self.active.iter().filter(|(_, active)| !active.proven).map(|(id, _)| *id).collect();
        for new_id in waiting {
            // A `cancel` waiter is answered by the end of the epoch in Transfer.
            if self.active.remove(&new_id).is_some_and(|active| active.cancel.is_none()) {
                self.replaced(fx, ReserveTarget::Transfer(new_id), Err(Fault::Ended(cause.clone())));
            }
        }
    }

    /// The replacement commit was refused: the old operation is queued as before the reservation and its original request goes out again through the normal drain.
    fn restore_active(&mut self, now: u64, active: ActiveReplacement, fx: &mut Effects<Outbox>) {
        let Some(operation) = self.ops.get_mut(&active.op_id) else { return };
        operation.stage = Stage::Queued;
        if active.restore == Restore::Sent { operation.attempt_unsent = true; }
        self.drain(now, fx);
    }

    pub(super) fn opened(&self, fx: &mut Effects<Outbox>, target: ReserveTarget, result: Result<OpId, Fault>) {
        if let Some(transfer) = self.peers.transfer {
            fx.push(Effect::Send(Outbound::new(transfer, super::transfer::TransferInput::OpReserved { target, result })));
        }
    }

    /// `Submit` with the intent written by the batch of Transfer: the operation goes out as after `Submitting x Committed`, with no write and no receipt.
    pub(super) fn submit_reserved(&mut self, now: u64, epoch: Epoch, op_id: OpId, mut op: NewOp, created_at: u64, fx: &mut Effects<Outbox>) {
        if epoch != self.epoch {
            return;
        }
        Self::resolve_operation(&self.aliases, &mut op);
        self.add_operation(op_id, op, Stage::Submitting, created_at);
        self.operation_committed(now, op_id, CommitKind::Intent, (0, Vec::new()), fx);
        self.drain(now, fx);
    }

    /// One reading: an operation whose purpose lost its access bounces or requeues; the others keep their pair and their retry.
    pub(super) fn access_changed(&mut self, now: u64, physical: bool, ordinary: bool, fx: &mut Effects<Outbox>) {
        self.online = Some(ordinary);
        self.physical = physical;
        let lost: Vec<OpId> = self.ops.values().filter(|operation| operation.stage == Stage::Sending && !self.eligible(&operation.op.origin)).map(|operation| operation.op_id).collect();
        let mut waiting = Vec::new();
        for op_id in lost {
            let Some(operation) = self.ops.get_mut(&op_id) else { continue };
            if operation.waiting_retry { waiting.push(op_id); } else if operation.pair_in_flight { operation.path_bounced = true; }
        }
        for op_id in waiting {
            fx.push(Effect::Cancel(ScheduleId(op_id)));
            self.requeue(op_id, fx);
        }
        self.drain(now, fx);
    }

}

impl OutboxState {
    /// The answer of the server is read into rows outside the actor: the codec of the operation is the same for a live and a saved answer.
    pub(super) fn decode_answer(&self, op_id: OpId, body: impl Into<super::answer::DecodeBody>, fx: &mut Effects<Outbox>) {
        let body = body.into();
        let operation = &self.ops[&op_id];
        let temp = Some(operation.op.row_id.clone()).filter(|row| crate::identity::is_temp_id(row)).or_else(|| operation.op.effects.rows.iter().find(|row| row.model == operation.op.model && crate::identity::is_temp_id(&row.row_id)).map(|row| row.row_id.clone()));
        let batch = match &operation.op.origin { OpSource::TransferGroup { batch_id, .. } => Some(*batch_id), _ => None };
        fx.push(Effect::Run(OutboxEffect::Decode(super::answer::DecodeJob { op_id, model: operation.op.model.clone(), action: operation.op.action.clone(), temp, batch, body })));
    }

    /// A `Mutate` of this owner got its answer. An answer of an operation that is not in flight (a late one) is dropped.
    pub(super) fn answered(&mut self, now: u64, req_id: RequestId, outcome: crate::owners::session::AuthorOutcome, fx: &mut Effects<Outbox>) {
        use crate::owners::contract::ErrorClass;
        use crate::owners::session::AuthorOutcome;
        let Some(op_id) = self.ops.values().find(|operation| operation.request_id == req_id && (operation.stage == Stage::Sending || (operation.stage == Stage::Failed && operation.pending_owned))).map(|operation| operation.op_id) else { return };
        if self.removed.contains(&op_id) { return; }
        self.protect_request(op_id, Fault::PreviousUploadRunning, fx);
        if self.stage_of(op_id) == Some(Stage::Failed) { return self.failed_pair_answered(now, op_id, outcome, fx); }
        if let Some(operation) = self.ops.get_mut(&op_id) {
            operation.pair_in_flight = false;
            if !matches!(outcome, AuthorOutcome::Dropped) { operation.path_bounced = false; }
        }
        match outcome {
            AuthorOutcome::Response { body, kind: crate::transport::AnswerKind::Transient { .. }, .. } => {
                if let Some(operation) = self.ops.get_mut(&op_id) { operation.pending_owned = true; operation.reject_error = Some(body); }
                self.transport_failed(now, op_id, true, None, fx);
            }
            AuthorOutcome::Response { body, .. } => {
                if let Some(operation) = self.ops.get_mut(&op_id) {
                    operation.pending_owned = false;
                    operation.stage = Stage::Landing;
                    operation.rows_pending = true;
                }
                self.decode_answer(op_id, body, fx);
                self.drain(now, fx);
            }
            AuthorOutcome::Error { error: crate::owners::session::SessionError::Unconfirmed, .. } => self.mark_unconfirmed(op_id, fx),
            AuthorOutcome::Error { error: crate::owners::session::SessionError::CompletedWithoutData { receipt_ids }, .. } => self.complete_without_data(now, op_id, receipt_ids, fx),
            AuthorOutcome::Error { class, error, pending_retained } => {
                if let Some(operation) = self.ops.get_mut(&op_id) {
                    operation.pending_owned = pending_retained;
                    operation.reject_error = Some(super::failure::of_session(&error, class));
                }
                let cause = if let crate::owners::session::SessionError::ResponseTooLarge { limit } = &error { Some(crate::value::sync::FailureKind::ResponseTooLarge { limit: *limit }) } else { None };
                self.transport_failed(now, op_id, matches!(class, ErrorClass::Network | ErrorClass::Server), cause, fx);
            }
            AuthorOutcome::Dropped => {
                if let Some(operation) = self.ops.get_mut(&op_id) { operation.pending_owned = true; }
                self.transport_failed(now, op_id, true, None, fx);
            }
        }
    }
}

impl OutboxState {
    /// The pair of a `Failed` operation answered after its `Release`: a success lands the operation, a refusal ends the owner mark, a transient answer changes nothing (Session replays the pair itself).
    fn failed_pair_answered(&mut self, now: u64, op_id: OpId, outcome: crate::owners::session::AuthorOutcome, fx: &mut Effects<Outbox>) {
        use crate::owners::session::AuthorOutcome;
        match outcome {
            AuthorOutcome::Response { kind: crate::transport::AnswerKind::Transient { .. }, .. } | AuthorOutcome::Dropped => {}
            AuthorOutcome::Response { body, .. } => {
                if let Some(operation) = self.ops.get_mut(&op_id) {
                    operation.pending_owned = false;
                    operation.error = None;
                    operation.stage = Stage::Landing;
                    operation.rows_pending = true;
                }
                self.decode_answer(op_id, body, fx);
                self.drain(now, fx);
            }
            AuthorOutcome::Error { error: crate::owners::session::SessionError::Unconfirmed, .. } => self.mark_unconfirmed(op_id, fx),
            AuthorOutcome::Error { error: crate::owners::session::SessionError::CompletedWithoutData { receipt_ids }, .. } => self.complete_without_data(now, op_id, receipt_ids, fx),
            AuthorOutcome::Error { pending_retained, .. } => {
                if let Some(operation) = self.ops.get_mut(&op_id) { operation.pending_owned = pending_retained; }
            }
        }
    }

    /// The server cannot say whether the write ran: the intent and its rows stay, the pair is spent.
    fn mark_unconfirmed(&mut self, op_id: OpId, fx: &mut Effects<Outbox>) {
        if let Some(operation) = self.ops.get_mut(&op_id) {
            operation.stage = Stage::MarkingUnconfirmed;
            operation.pending_owned = false;
            operation.pair_in_flight = false;
            operation.error = None;
            operation.reject_error = None;
        }
        self.store(op_id, CommitKind::Unconfirmed, fx);
    }

    /// The write ran without a result: the operation lands with no rows, its outcome and its rereads are saved with the removal of the intent.
    fn complete_without_data(&mut self, now: u64, op_id: OpId, receipt_ids: Vec<String>, fx: &mut Effects<Outbox>) {
        if let Some(operation) = self.ops.get_mut(&op_id) {
            operation.stage = Stage::Landing;
            operation.pending_owned = false;
            operation.pair_in_flight = false;
            operation.error = None;
            operation.reject_error = None;
            operation.failed_errors.remove(&operation.cycle_id);
            operation.outcome = Some(OutboxOutcome::CompletedWithoutData { receipt_ids });
            operation.rows_pending = true;
        }
        self.decode_answer(op_id, super::answer::DecodeBody::NoData, fx);
        self.drain(now, fx);
    }

    /// No operation is being written, sent, landed or rolled back, and no local write is on its way.
    #[cfg(test)]
    fn is_quiet(&self) -> bool {
        self.writes_active() == 0 && self.ops.values().all(|operation| match operation.stage {
            Stage::Submitting | Stage::PersistingAttempt | Stage::Landing | Stage::RollingBack(_) | Stage::MarkingFailed | Stage::MarkingRetry | Stage::MarkingUnconfirmed => false,
            Stage::Sending => operation.waiting_retry || !self.eligible(&operation.op.origin),
            Stage::WaitingDeclaration | Stage::Queued | Stage::Failed | Stage::Unconfirmed | Stage::Done => true,
        })
    }

    #[cfg(test)]
    pub(super) fn release_quiet(&mut self, fx: &mut Effects<Outbox>) {
        if !self.quiet_waiters.is_empty() && self.is_quiet() {
            for reply in std::mem::take(&mut self.quiet_waiters) { Self::reply(fx, reply, OutboxAnswer::Ok); }
        }
    }
}
