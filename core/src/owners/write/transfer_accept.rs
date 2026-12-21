//! Owner `Transfer`: the acceptance of a file (`Accept`, `AcceptBatch`), the copy of the source and the common write of the acceptance.

use std::collections::{BTreeMap, BTreeSet};

use super::outbox::{Fault, OutboxInput, OutboxOutcome, ReserveTarget};
use super::transfer::{reply, run, Fx, TransferState};
use super::transfer_types::*;
use crate::owners::contract::{RejectReason, ReplyId};
use crate::owners::store::StoreOp;
use crate::runtime::{Effect, Epoch, Outbound, RetryPolicy, Time};

impl TransferState {
    pub(super) fn supply_source(&mut self, epoch: Epoch, key: &str, source: SuppliedSource, rep: ReplyId, fx: &mut Fx) {
        if epoch != self.epoch { return reply(fx, rep, TransferAnswer::Err(Fault::NoSession)); }
        let Some(id) = self.open_id(key) else { return reply(fx, rep, TransferAnswer::Err(Fault::NotFound)) };
        match self.stage_of(id) {
            Some(TransferStage::AwaitingSource) => {},
            Some(TransferStage::Copying | TransferStage::PersistingCopy) if self.transfers[&id].supply_back.is_some() => return reply(fx, rep, TransferAnswer::Err(Fault::InFlight)),
            _ => return reply(fx, rep, TransferAnswer::Err(Fault::Invalid)),
        }
        if source_invalid(&source) { return reply(fx, rep, TransferAnswer::Err(Fault::Invalid)); }
        self.start_source(id, source, TransferStage::AwaitingSource, rep, fx);
    }

    pub(super) fn start_source(&mut self, id: TransferId, source: SuppliedSource, back: TransferStage, rep: ReplyId, fx: &mut Fx) {
        let Some(body) = self.transfers.get(&id).and_then(|transfer| supplied_body(&transfer.mutation.body, &source)) else { return reply(fx, rep, TransferAnswer::Err(Fault::Invalid)) };
        let attempt_id = self.attempt();
        let Some(transfer) = self.transfers.get_mut(&id) else { return };
        let (file, staged) = (source.source.clone(), transfer.previous.is_some());
        transfer.source = Some(file.clone());
        transfer.prepare.clone_from(&source.prepare);
        transfer.max_bytes = source.max_bytes;
        transfer.steps = Some(source.steps.clone());
        transfer.supply_values = source.values.clone();
        transfer.supply_local = source.local.clone();
        transfer.new_source = Some(ActiveSource { request: source, body });
        transfer.supply_back = Some(back);
        transfer.supply_reply = Some(rep);
        transfer.stage = TransferStage::Copying;
        transfer.prepared_hit = false;
        transfer.prepared_stale = false;
        transfer.attempt_id = attempt_id;
        let effect = TransferEffect::Copy { transfer_id: id, attempt_id, key: transfer.key.clone(), source: file, staged, prepare: transfer.prepare.clone() };
        run(fx, effect);
        self.rounds_needed(vec![id], fx);
    }

    pub(super) fn source_failed(&mut self, now: Time, epoch: Epoch, key: &str, message: String, rep: ReplyId, fx: &mut Fx) {
        if epoch != self.epoch { return reply(fx, rep, TransferAnswer::Err(Fault::NoSession)); }
        let Some(id) = self.open_id(key) else { return reply(fx, rep, TransferAnswer::Err(Fault::NotFound)) };
        if self.stage_of(id) != Some(TransferStage::AwaitingSource) {
            let busy = self.transfers.get(&id).is_some_and(|transfer| matches!(transfer.stage, TransferStage::Copying | TransferStage::PersistingCopy) && transfer.supply_back.is_some());
            return reply(fx, rep, TransferAnswer::Err(if busy { Fault::InFlight } else { Fault::Invalid }));
        }
        if let Some(transfer) = self.transfers.get_mut(&id) { transfer.supply_reply = Some(rep); }
        self.begin_failure(now, id, format!("source_failed:{message}"), false, fx);
    }

    pub(super) fn create(&mut self, item: BatchItem, batch_id: Option<u64>, created_at: Time, stage: TransferStage) -> TransferId {
        let (transfer_id, seq) = (self.next_id, self.next_seq);
        self.next_id += 1;
        self.next_seq += 1;
        let BatchItem { key, held, on_row, fields, source, prepare, max_bytes, mutation, steps, dimensions } = item;
        let transfer = Transfer {
            held,
            on_row,
            multipart_forced: held,
            commit_reply: None,
            commit: None,
            prep: None,
            transfer_id,
            key,
            seq,
            source,
            prepare,
            max_bytes,
            dimensions,
            batch_id,
            epoch: self.epoch,
            stage,
            attempt_id: 0,
            attempts: 0,
            storage_refusals: 0,
            #[cfg(test)]
            last_storage_refusal: None,
            in_flight: false,
            waiting_retry: false,
            next_step: NextStep::Part(1),
            upload_id: None,
            confirmed_parts: 0,
            inflight: 0,
            floor: 0,
            weight: None,
            weighed_prepare: false,
            share_floor: 0,
            batch_floor: 0,
            etags: Vec::new(),
            last_part: false,
            aborted: false,
            signed_id: None,
            created_at,
            error: None,
            cycle_id: 1,
            revision: 0,
            place: None,
            size: 0,
            sha256: String::new(),
            source_sha256: None,
            prepare_sha256: None,
            mutation,
            fields,
            steps,
            restored: false,
            restore_element: None,
            pending_step: None,
            answer_saved: None,
            init_open: None,
            staged_failed: None,
            clearing: None,
            op_id: None,
            submitted: false,
            intent_live: false,
            has_operation: false,
            waits_outbox: false,
            from_cache: false,
            keep_prepared: None,
            prepared_hit: false,
            prepared_stale: false,
            skip_keep: false,
            cache_stale: false,
            round_error: None,
            stored_shown: None,
            last_shown: None,
            removal: None,
            prior: None,
            failure_abort: false,
            outcomes: Default::default(),
            outcome_waiters: Vec::new(),
            accept_reply: None,
            optimistic: None,
            cancel_replies: Vec::new(),
            commands: Vec::new(),
            retry_reply: None,
            supply_reply: None,
            supply_back: None,
            supply_values: Default::default(),
            supply_local: String::new(),
            discard_waiters: Vec::new(),
            discard_sent: false,
            withdraw_waiters: Vec::new(),
            new_source: None,
            previous: None,
            failed_at: None,
            blob_created_at: None,
            seeded: None,
            closing: false,
        };
        self.transfers.insert(transfer_id, transfer);
        transfer_id
    }

    fn valid(item: &BatchItem) -> bool {
        match (&item.source, &item.steps) {
            (None, None) => true,
            (Some(source), Some(_)) => !source.path.is_empty() && source.parts > 0,
            _ => false,
        }
    }

    /// A direct upload gives way to a standalone `Ready` transfer that waits for its next file step: queued, paused by the network, or restored with its waiting request. A pending pair qualifies only when it is the exact request of the next step.
    fn parked(transfer: &Transfer) -> bool {
        transfer.stage == TransferStage::Ready && !transfer.in_flight && Self::unclaimed_step(transfer) && transfer.pending_step.is_none_or(|pending| Self::file_request(transfer) == Some(pending))
    }

    /// The request of a parked transfer that its replacement keeps: its pending pair, its saved answer or the attempt that was paused. A transfer with none of them has no request to release.
    fn parked_request(transfer: &Transfer) -> Option<u64> {
        let request = Self::file_request(transfer)?;
        (transfer.pending_step == Some(request) || transfer.attempts > 0 || transfer.seeded.as_ref().is_some_and(|(seeded, _)| *seeded == request)).then_some(request)
    }

    /// A direct upload also gives way to a single-part step or a multipart step with a durable upload id that runs in the network: no multipart initiation that could still create an unknown id.
    fn stepping(&self, transfer: &Transfer) -> bool {
        let known = Self::multipart_of(transfer).is_some_and(|multipart| !multipart || self.upload_id_durable(transfer));
        matches!(transfer.stage, TransferStage::Uploading | TransferStage::Completing) && transfer.in_flight && known && Self::unclaimed(transfer)
    }

    /// A direct upload also gives way to a multipart upload whose initialization runs in the network and whose upload id is unknown.
    fn initializing(transfer: &Transfer) -> bool {
        transfer.stage == TransferStage::Uploading && transfer.in_flight && transfer.pending_step.is_none() && Self::initiating(transfer) && Self::unclaimed_step(transfer)
    }

    /// The next file step is the initialization: a multipart upload with no upload id and no confirmed part.
    pub(super) fn initiating(transfer: &Transfer) -> bool { Self::multipart_of(transfer) == Some(true) && transfer.upload_id.is_none() && transfer.confirmed_parts == 0 }

    /// A direct upload also gives way to a standalone step that waits for its retry timer after a temporary failure: the exact request is reserved and the timer stays with the old transfer until the decision.
    fn backing_off(&self, transfer: &Transfer) -> bool {
        let init = Self::multipart_of(transfer) == Some(true) && transfer.upload_id.is_none() && transfer.confirmed_parts == 0 && transfer.stage == TransferStage::Uploading;
        let known = Self::multipart_of(transfer).is_some_and(|multipart| !multipart || self.upload_id_durable(transfer));
        matches!(transfer.stage, TransferStage::Uploading | TransferStage::Completing) && transfer.waiting_retry && !transfer.in_flight && transfer.pending_step.is_none() && !self.retrying.contains_key(&transfer.attempt_id) && (known || init) && Self::idle_step(transfer)
    }

    /// A direct upload also gives way to a transfer before its first file step: the source, the copy, the preparation or the measure of the result.
    fn first_step(stage: TransferStage) -> bool { matches!(stage, TransferStage::AwaitingSource | TransferStage::Copying | TransferStage::Preparing | TransferStage::Measuring) }

    /// A result of the work of the old transfer while its replacement is pending waits with the replacement until the Store decides: it cannot advance the old transfer, and the preparation slot stays held.
    pub(super) fn hold_result(&mut self, input: TransferInput) -> Option<TransferInput> {
        if self.closing || self.ended { return Some(input); }
        let (id, attempt, clear, init) = match &input {
            TransferInput::CopyDone { transfer_id, attempt_id, .. } | TransferInput::CopyFailed { transfer_id, attempt_id, .. } | TransferInput::PrepareProgress { transfer_id, attempt_id, .. } | TransferInput::Prepared { transfer_id, attempt_id, .. } => (*transfer_id, Some(*attempt_id), None, false),
            TransferInput::PrepareCleared { transfer_id, clear_id } => (*transfer_id, None, Some(*clear_id), false),
            TransferInput::TaskFailed { id } => match task_of(*id) { Some((TaskKind::Copy | TaskKind::Prepare, transfer_id)) => (transfer_id, None, None, false), _ => return Some(input) },
            TransferInput::Tick { kind: TransferTick::Retry { transfer_id, attempt_id } } => (*transfer_id, Some(*attempt_id), None, false),
            TransferInput::UploadMinted { transfer_id, .. } => (*transfer_id, None, None, true),
            TransferInput::StepAnswer { request_id, .. } => match self.replacements.values().find(|replacement| (replacement.init || replacement.expected == TransferStage::Ready) && replacement.release == Some(*request_id)) { Some(replacement) => (replacement.old, None, None, true), None => return Some(input) },
            _ => return Some(input),
        };
        let current = self.transfers.get(&id).is_some_and(|transfer| attempt.is_none_or(|attempt_id| attempt_id == transfer.attempt_id) && clear.is_none_or(|clear_id| transfer.clearing == Some(clear_id)));
        let (tick, answer) = (matches!(input, TransferInput::Tick { .. }), matches!(input, TransferInput::StepAnswer { .. }));
        let new = self.replacements.iter().find(|(_, replacement)| replacement.old == id && replacement.phase == ReplacementPhase::Queued && if tick { replacement.retry } else if answer { replacement.release.is_some_and(|release| matches!(&input, TransferInput::StepAnswer { request_id, .. } if *request_id == release)) } else if init { replacement.init } else { Self::first_step(replacement.expected) }).map(|(new, _)| *new);
        let Some(new) = new.filter(|_| current) else { return Some(input) };
        let Some(replacement) = self.replacements.get_mut(&new) else { return Some(input) };
        if let (TransferInput::PrepareProgress { attempt_id, percent, .. }, Some(TransferInput::PrepareProgress { attempt_id: same, percent: kept, .. })) = (&input, replacement.held.last_mut()) {
            if same == attempt_id { *kept = (*kept).max(*percent); return None; }
        }
        replacement.held.push(input);
        None
    }

    /// The replacement committed: the work of the first file step stops through the cancel paths, an upload call that has no receipt yet gets its answer.
    pub(super) fn stop_first_step(&mut self, id: TransferId, fx: &mut Fx) {
        let Some(stage) = self.transfers.get(&id).map(Self::lead_stage) else { return };
        match stage {
            TransferStage::Copying => run(fx, TransferEffect::CopyCancel { transfer_id: id }),
            TransferStage::Preparing | TransferStage::Measuring => {
                self.stop_prepare(id, fx);
                self.free_prepare_slot(fx);
            }
            _ => {}
        }
        if let Some(rep) = self.transfers.get_mut(&id).and_then(|transfer| transfer.accept_reply.take()) { reply(fx, rep, TransferAnswer::Err(Fault::Ended(crate::ffi::EndCause::Discarded))); }
    }

    fn multipart_of(transfer: &Transfer) -> Option<bool> { transfer.steps.as_ref().and_then(|steps| serde_json::from_str::<super::upload_codec::StepsBody>(&steps.body).ok()).map(|body| body.multipart) }

    /// The `upload_id` is in the Store: in the row or behind a durable Recorded orphan, and no write of it in flight.
    fn upload_id_durable(&self, transfer: &Transfer) -> bool {
        transfer.upload_id.as_ref().is_some_and(|upload_id| self.minted.get(upload_id).is_none_or(|debt| debt.record == MintedRecord::Recorded)) && !self.pending.values().any(|pending| pending.kind == StoreKind::UploadId && pending.ids.contains(&transfer.transfer_id))
    }

    /// The `upload_id` of a transfer is minted and neither in its row nor behind a committed abort record: a direct call waits for the write.
    pub(super) fn upload_id_unsettled(&self, transfer: &Transfer) -> bool {
        transfer.upload_id.is_some() && !self.upload_id_durable(transfer)
    }

    /// The Session request of the file step a transfer runs or runs next, derived once from the next step, the multipart choice, the upload id, the cycle and the part.
    pub(super) fn file_request(transfer: &Transfer) -> Option<u64> {
        use super::upload::UploadStage;
        let multipart = Self::multipart_of(transfer)?;
        let (step, part) = match transfer.next_step {
            NextStep::Part(part) if !multipart => (UploadStage::Create, part),
            NextStep::Part(part) if Self::initiating(transfer) => (UploadStage::Init, part),
            NextStep::Part(part) => (UploadStage::Presign, part),
            NextStep::Complete if multipart => (UploadStage::Complete, 0),
            _ => return None,
        };
        Some(super::wire::step_request_id(transfer.transfer_id, transfer.cycle_id, step, part))
    }

    fn unclaimed(transfer: &Transfer) -> bool { transfer.pending_step.is_none() && Self::unclaimed_step(transfer) }

    fn unclaimed_step(transfer: &Transfer) -> bool { !transfer.waiting_retry && Self::idle_step(transfer) }

    fn idle_step(transfer: &Transfer) -> bool {
        !transfer.submitted && !transfer.intent_live && !transfer.waits_outbox
            && transfer.batch_id.is_none() && !transfer.held && !transfer.on_row && transfer.previous.is_none() && transfer.supply_back.is_none() && transfer.removal.is_none() && transfer.commands.is_empty()
    }

    /// A direct start waits on a single transfer whose confirmed removal is in progress, or whose final mutation already holds a waiting direct start.
    pub(super) fn awaits_final(transfer: &Transfer) -> bool {
        (transfer.stage == TransferStage::Removing && matches!(transfer.removal, Some(Removal::Confirmed { .. }))) || (transfer.stage == TransferStage::Mutating && transfer.submitted)
    }

    fn completing_confirmed(transfer: &Transfer) -> bool {
        Self::awaits_final(transfer) && (transfer.stage == TransferStage::Removing || transfer.commands.iter().any(|command| matches!(command, Waiting::Direct { .. })))
    }

    /// A single transfer in the final mutation that no batch, staged handle, removal or command holds: a direct upload may reserve its request.
    fn final_mutation(transfer: &Transfer) -> bool {
        transfer.stage == TransferStage::Mutating && transfer.batch_id.is_none() && !transfer.held && !transfer.on_row && transfer.commit_reply.is_none() && transfer.previous.is_none() && transfer.supply_back.is_none() && transfer.removal.is_none() && transfer.commands.is_empty()
    }

    /// `Accept`, `AcceptDirect` and `AcceptBatch`: every element is checked before the transaction, the rows of all N elements go in one batch.
    pub(super) fn accept(&mut self, now: Time, epoch: Epoch, mut items: Vec<BatchItem>, entry: Intake, rep: ReplyId, fx: &mut Fx) -> Option<TransferId> {
        let (joint, direct) = match entry { Intake::Send => (None, None), Intake::Direct(target) => (None, Some(target)), Intake::Batch(joint) => (Some(joint), None) };
        if epoch != self.epoch || self.closing || self.ended {
            reply(fx, rep, TransferAnswer::Err(if self.closing { Fault::Ended(crate::ffi::EndCause::Closed) } else { Fault::NoSession }));
            return None;
        }
        let held_wrong = items.iter().any(|item| item.held && (item.source.is_none() || joint.is_some()));
        if items.is_empty() || held_wrong || !items.iter().all(Self::valid) || joint.as_ref().is_some_and(|joint| !joint.admits(items.len())) {
            reply(fx, rep, TransferAnswer::Err(Fault::Invalid));
            return None;
        }
        let group = joint.as_ref().map(|_| {
            self.next_group += 1;
            self.next_group - 1
        });
        let mut keys = BTreeSet::new();
        if let Some(item) = items.iter().find(|item| !keys.insert(&item.key)) {
            reply(fx, rep, TransferAnswer::Err(Fault::Rejected(crate::owners::contract::RejectReason::Invalid(format!("the key {} is twice in the call", item.key)))));
            return None;
        }
        let old: Vec<_> = match &direct {
            Some(CancelTarget::Singleton { singleton, row }) => {
                let (typed, physical) = (self.open_id(singleton), self.open_id(row));
                if typed.is_some() && physical.is_some() && typed != physical {
                    reply(fx, rep, TransferAnswer::Err(Fault::InFlight));
                    return None;
                }
                vec![typed.or(physical)]
            }
            _ => items.iter().map(|item| self.open_id(&item.key)).collect(),
        };
        if let (Some(target), Some(Some(id))) = (&direct, old.first()) {
            let unsettled = self.transfers.get(id).is_some_and(|transfer| matches!(transfer.stage, TransferStage::Ready | TransferStage::Uploading | TransferStage::Completing) && self.upload_id_unsettled(transfer));
            if let Some(transfer) = self.transfers.get_mut(id).filter(|transfer| (unsettled || Self::completing_confirmed(transfer) || matches!(transfer.stage, TransferStage::Reserving | TransferStage::Accepting | TransferStage::PersistingCopy | TransferStage::PersistingPrepared | TransferStage::PersistingAttempt | TransferStage::PersistingPart | TransferStage::PersistingComplete | TransferStage::PersistingFailure | TransferStage::PersistingRetry | TransferStage::PersistingBatchIntent)) && transfer.batch_id.is_none() && !transfer.held && !transfer.on_row) {
                transfer.commands.push(Waiting::Direct { epoch, item: Box::new(items.remove(0)), target: target.clone(), rep });
                self.removal_pending.insert(*id);
                return Some(*id);
            }
        }
        if old.iter().flatten().any(|id| self.transfers.get(id).is_none_or(|transfer| transfer.stage != TransferStage::Failed && !(direct.is_some() && (Self::parked(transfer) || self.stepping(transfer) || Self::initializing(transfer) || self.backing_off(transfer) || Self::first_step(transfer.stage) && Self::unclaimed(transfer) || Self::final_mutation(transfer))))) {
            reply(fx, rep, TransferAnswer::Err(Fault::InFlight));
            return None;
        }
        let active_final = old.first().copied().flatten().and_then(|id| self.transfers.get(&id)).is_some_and(|transfer| transfer.submitted && Self::final_mutation(transfer));
        let direct_request = direct.as_ref().filter(|_| active_final).and_then(|target| items.first().map(|item| (epoch, Box::new(item.clone()), target.clone())));
        let ids: Vec<TransferId> = items.into_iter().map(|item| {
            self.create(item, group, now, TransferStage::Reserving)
        }).collect();
        for (&id, old) in ids.iter().zip(old) {
            if let Some(old) = old {
                let (stepping, retry) = self.transfers.get(&old).map_or((false, false), |transfer| (self.stepping(transfer), self.backing_off(transfer)));
                let parked = self.transfers.get(&old).is_some_and(Self::parked);
                let init = self.transfers.get(&old).is_some_and(|transfer| Self::initializing(transfer) || (retry || parked) && Self::initiating(transfer));
                let release = self.transfers.get(&old).and_then(|transfer| if parked { Self::parked_request(transfer) } else if init || stepping || retry { Self::file_request(transfer) } else { None });
                let paused = self.transfers.get(&old).is_some_and(|transfer| (stepping || init) && transfer.in_flight);
                if paused { self.pause_step(old, fx); }
                let expected = self.stage_of(old).unwrap_or(TransferStage::Failed);
                let phase = if direct.is_some() && (expected == TransferStage::Failed || self.transfers.get(&old).is_some_and(|transfer| transfer.submitted && Self::final_mutation(transfer))) { ReplacementPhase::Awaiting } else { ReplacementPhase::Queued };
                self.replacements.insert(id, Replacement { old, operation: None, phase, expected, release, paused, init, retry, held: Vec::new(), direct: direct_request.clone(), confirmed: false });
                if phase == ReplacementPhase::Awaiting { continue; }
                if stepping || init || retry || parked { self.stage_removal(old, Removal::Discarded); } else { self.remove_with(old, Removal::Discarded, fx); }
                if let Some(transfer) = self.transfers.get_mut(&old) { transfer.prior = Some(expected); }
            }
        }
        match (group, joint) {
            (Some(group), Some(joint)) => {
                self.groups.insert(group, Group { ids: ids.clone(), op_id: None, reply: Some(rep), ready: BTreeSet::new(), joint, pending_op: None, phase: BatchPhase::Collecting, op_row: None });
            }
            _ => {
                if let Some(transfer) = self.transfers.get_mut(&ids[0]) {
                    transfer.accept_reply = Some(rep);
                }
            }
        }
        for &id in &ids {
            let target = ReserveTarget::Transfer(id);
            let input = match self.replacements.get(&id).and_then(|replacement| self.transfers.get(&replacement.old).map(|transfer| (transfer, replacement.phase, replacement.expected))) {
                Some((transfer, ReplacementPhase::Awaiting, TransferStage::Mutating)) => OutboxInput::ReserveActiveReplacement { epoch: self.epoch, target, transfer_id: transfer.transfer_id, cycle_id: transfer.cycle_id },
                Some((transfer, phase, _)) => OutboxInput::ReserveReplacement { epoch: self.epoch, target, transfer_id: transfer.transfer_id, cycle_id: transfer.cycle_id, terminal_failure: phase == ReplacementPhase::Awaiting },
                None => OutboxInput::ReserveOp { epoch: self.epoch, target },
            };
            fx.push(Effect::Send(Outbound::new(self.peers.outbox, input)));
        }
        if let Some(group) = group {
            fx.push(Effect::Send(Outbound::new(self.peers.outbox, OutboxInput::ReserveOp { epoch: self.epoch, target: ReserveTarget::Group(group) })));
        }
        ids.first().copied()
    }

    /// A held direct call goes through the ordinary direct admission with the latest aliases of its keys. The transfer the admission selected, a new one or the one that holds the deferred call, is the one later commands follow.
    pub(super) fn replay_direct(&mut self, now: Time, command: Waiting, fx: &mut Fx) -> Option<TransferId> {
        let Waiting::Direct { epoch, item, target, rep } = command else { return None };
        let TransferInput::AcceptDirect { epoch, item, target, reply } = self.canonical(TransferInput::AcceptDirect { epoch, item, target, reply: rep }) else { return None };
        self.accept(now, epoch, vec![*item], Intake::Direct(target), reply, fx)
    }

    /// The commands of a transfer that leaves before its admission ended, with the key it had.
    pub(super) fn leave_commands(&mut self, id: TransferId) -> (Key, Vec<Waiting>) {
        self.transfers.get_mut(&id).map(|transfer| (transfer.key.clone(), std::mem::take(&mut transfer.commands))).unwrap_or_default()
    }

    /// An ended epoch or a close: every command answers once with the cause.
    pub(super) fn settle_commands(commands: Vec<Waiting>, fault: &Fault, fx: &mut Fx) {
        for command in commands {
            let (Waiting::Removal(rep, _) | Waiting::Retry(_, rep) | Waiting::Commit(_, _, rep) | Waiting::Asked { rep, .. } | Waiting::Direct { rep, .. }) = command;
            reply(fx, rep, TransferAnswer::Err(fault.clone()));
        }
    }

    /// The commands of a transfer that was refused before its admission ended run in order. They address the restored old transfer, else the open transfer of the key, until a direct call selects another transfer: from there on they queue on it.
    pub(super) fn replay_commands(&mut self, now: Time, key: Key, old: Option<TransferId>, commands: Vec<Waiting>, fx: &mut Fx) {
        let live = |this: &Self, id: TransferId| this.stage_of(id).is_some_and(|stage| stage != TransferStage::Done);
        let mut current = old.filter(|id| live(self, *id)).or_else(|| self.open_id(&key));
        let mut queued = false;
        for command in commands {
            if let Waiting::Direct { item, .. } = &command {
                let asked = item.key.clone();
                let selected = self.replay_direct(now, command, fx);
                queued = selected.is_some();
                current = selected.or_else(|| self.open_id(&asked));
                continue;
            }
            match current.filter(|id| live(self, *id)) {
                Some(id) if queued => {
                    if let Some(transfer) = self.transfers.get_mut(&id) { transfer.commands.push(command); }
                    self.removal_pending.insert(id);
                }
                Some(id) => {
                    let current_key = self.transfers.get(&id).map(|transfer| transfer.key.clone()).unwrap_or_default();
                    self.run_command(now, &current_key, id, command, fx);
                }
                None => Self::settle_commands(vec![command], &Fault::NotFound, fx),
            }
        }
    }

    /// The answer of Outbox for a replacement that waits for a grant: `None` ignores it, `Some` goes on to the reservation of the new transfer. A grant moves the old transfer from its expected stage (`Mutating` or `Failed`) to `Removing` only while the same new transfer is `Reserving` and the old one is still in that stage, any other grant goes back to Outbox. A stale grant of a new transfer that still waits is refused through the shared rejection cleanup, which returns the grant to Outbox.
    pub(super) fn active_reservation_answered(&mut self, now: Time, new: TransferId, result: Result<(super::outbox::OpId, Option<super::outbox::ReplacementOperation>), Fault>, fx: &mut Fx) -> Option<Result<(super::outbox::OpId, Option<super::outbox::ReplacementOperation>), Fault>> {
        let Some(replacement) = self.replacements.get(&new).cloned() else { return Some(result) };
        match replacement.phase {
            ReplacementPhase::Queued => return Some(result),
            ReplacementPhase::Granted => return None,
            ReplacementPhase::Awaiting => {}
        }
        let admitting = self.stage_of(new) == Some(TransferStage::Reserving);
        let settled = matches!(result, Err(Fault::NotFound)) && replacement.expected == TransferStage::Mutating && (replacement.confirmed || self.transfers.get(&replacement.old).is_some_and(|transfer| transfer.stage == TransferStage::Removing && matches!(transfer.removal, Some(Removal::Confirmed { .. }))));
        if admitting && replacement.phase == ReplacementPhase::Awaiting && (matches!(result, Err(Fault::Landing)) || settled) && replacement.direct.is_some() {
            self.hold_successor(now, new, fx);
            return None;
        }
        match result {
            Ok(granted) if admitting && self.stage_of(replacement.old) == Some(replacement.expected) => {
                self.remove_with(replacement.old, Removal::Discarded, fx);
                if let Some(transfer) = self.transfers.get_mut(&replacement.old) { transfer.prior = Some(replacement.expected); }
                if let Some(entry) = self.replacements.get_mut(&new) { entry.phase = ReplacementPhase::Granted; }
                Some(Ok(granted))
            }
            Ok(_) if admitting => Some(Err(Fault::InFlight)),
            Ok(_) => {
                self.replacements.remove(&new);
                fx.push(Effect::Send(Outbound::new(self.peers.outbox, OutboxInput::FinishReplacement { target: ReserveTarget::Transfer(new), committed: false })));
                None
            }
            Err(fault) if admitting => Some(Err(fault)),
            Err(_) => {
                self.replacements.remove(&new);
                None
            }
        }
    }

    /// The old upload is landing its final answer, or its confirmed outcome already left Outbox: the new direct start leaves its provisional transfer and waits on the old one, or admits at once when the old key is gone.
    fn hold_successor(&mut self, now: Time, new: TransferId, fx: &mut Fx) {
        let Some(Replacement { old, direct: Some((epoch, item, target)), .. }) = self.replacements.remove(&new) else { return };
        fx.push(Effect::Send(Outbound::new(self.peers.outbox, OutboxInput::FinishReplacement { target: ReserveTarget::Transfer(new), committed: false })));
        let rep = self.transfers.get_mut(&new).and_then(|transfer| transfer.accept_reply.take());
        let (key, mut commands) = self.leave_commands(new);
        self.drop_transfer(new, fx);
        let Some(rep) = rep else { return Self::settle_commands(commands, &Fault::Internal, fx) };
        commands.insert(0, Waiting::Direct { epoch, item, target, rep });
        if self.stage_of(old).is_some_and(|stage| stage != TransferStage::Done) {
            if let Some(transfer) = self.transfers.get_mut(&old) { transfer.commands.extend(commands); }
            self.removal_pending.insert(old);
        } else {
            self.replay_commands(now, key, None, commands, fx);
        }
    }

    /// `Reserving x OpReserved`: the batch of the acceptance writes the optimistic effects under the reserved `op_id`s. An answer of a transfer that is not `Reserving` is foreign.
    pub(super) fn op_reserved(&mut self, now: Time, target: ReserveTarget, result: Result<u64, Fault>, fx: &mut Fx) {
        let group = match target {
            ReserveTarget::Transfer(id) if self.stage_of(id) == Some(TransferStage::Reserving) && self.transfers.get(&id).is_some_and(|transfer| transfer.op_id.is_none()) => self.group_of(id),
            ReserveTarget::Group(id) if self.groups.get(&id).is_some_and(|group| group.op_id.is_none() && group.ids.iter().any(|member| self.stage_of(*member) == Some(TransferStage::Reserving))) => Some(id),
            _ => return,
        };
        let ids = group.and_then(|group| self.groups.get(&group).map(|group| group.ids.clone())).unwrap_or_else(|| match target { ReserveTarget::Transfer(id) => vec![id], ReserveTarget::Group(_) => Vec::new() });
        match result {
            Ok(op_id) => {
                match target {
                    ReserveTarget::Transfer(id) => if let Some(transfer) = self.transfers.get_mut(&id) { transfer.op_id = Some(op_id); },
                    ReserveTarget::Group(id) => if let Some(group) = self.groups.get_mut(&id) { group.op_id = Some(op_id); },
                }
                let group_ready = group.is_none_or(|group| self.groups.get(&group).is_some_and(|group| group.op_id.is_some()));
                if group_ready && ids.iter().all(|member| self.transfers.get(member).is_some_and(|transfer| transfer.op_id.is_some())) {
                    for member in &ids {
                        self.set(*member, TransferStage::Accepting);
                    }
                    self.store(&ids, StoreKind::SyncUpload, fx);
                }
            }
            Err(fault) => {
                let resumes = !matches!(fault, Fault::NoSession | Fault::Ended(_));
                let group_reply = group.and_then(|group| self.groups.get_mut(&group).and_then(|group| group.reply.take()));
                let own = ids.first().and_then(|id| self.transfers.get_mut(id)).and_then(|transfer| transfer.accept_reply.take());
                let mut held = Vec::new();
                let mut left = Vec::new();
                for member in ids {
                    let commands = self.leave_commands(member);
                    let restored = self.restore_replaced(member, fx);
                    left.push((restored.as_ref().map(|(old, _)| *old), commands));
                    held.extend(restored.map(|(_, held)| held).unwrap_or_default());
                    self.drop_transfer(member, fx);
                }
                if let Some(rep) = own.or(group_reply) {
                    reply(fx, rep, TransferAnswer::Err(fault.clone()));
                }
                for (old, (key, commands)) in left {
                    if resumes && !self.closing && !self.ended { self.replay_commands(now, key, old, commands, fx); } else { Self::settle_commands(commands, &fault, fx); }
                }
                if resumes { self.replay_results(now, held, fx); }
                if resumes { self.start_in_order(now, fx); }
            }
        }
    }

    /// `Accepting x Committed`: the copy starts, the round is asked for.
    pub(super) fn accepting_committed(&mut self, ids: &[TransferId], fx: &mut Fx) {
        for &id in ids {
            if let Some(transfer) = self.transfers.get_mut(&id) { transfer.has_operation = !transfer.mutation.effects.is_empty(); }
            if self.transfers.get(&id).is_some_and(|transfer| transfer.closing) {
                self.interrupt(id, crate::ffi::EndCause::Closed, fx);
                continue;
            }
            if self.transfers.get(&id).is_some_and(|transfer| transfer.source.is_none()) {
                self.set(id, TransferStage::AwaitingSource);
                self.show(id, Shown::WaitingSource, fx);
                if let Some(group) = self.group_of(id) {
                    if let Some(entry) = self.groups.get_mut(&group) { entry.ready.insert(id); }
                }
                continue;
            }
            let attempt_id = self.attempt();
            let Some(transfer) = self.transfers.get_mut(&id) else { continue };
            transfer.stage = TransferStage::Copying;
            transfer.attempt_id = attempt_id;
            let Some(source) = transfer.source.clone() else { continue };
            let effect = TransferEffect::Copy { transfer_id: id, attempt_id, key: transfer.key.clone(), source, staged: false, prepare: transfer.prepare.clone() };
            self.show(id, Shown::Copying, fx);
            run(fx, effect);
        }
        let live: Vec<TransferId> = ids.iter().copied().filter(|id| self.stage_of(*id) == Some(TransferStage::Copying)).collect();
        if live.len() != ids.len() { self.schedule_expire(fx); }
        if live.is_empty() {
            let receipts: Vec<_> = ids.iter().map(|id| self.receipt(*id)).collect();
            if let Some(group) = ids.first().and_then(|id| self.group_of(*id)) {
                if let Some(rep) = self.groups.get_mut(&group).and_then(|group| group.reply.take()) { reply(fx, rep, TransferAnswer::Receipts(receipts)); }
            } else if let Some(id) = ids.first() {
                if let Some(rep) = self.transfers.get_mut(id).and_then(|transfer| transfer.accept_reply.take()) { reply(fx, rep, TransferAnswer::Receipt(receipts[0].clone())); }
            }
        } else {
            self.rounds_needed(live, fx);
        }
    }

    /// `Accepting x Rejected`: no receipt, nothing is accepted.
    pub(super) fn accepting_rejected(&mut self, now: Time, ids: &[TransferId], olds: &BTreeMap<TransferId, TransferId>, (reason, starts): (RejectReason, bool), fx: &mut Fx) {
        let resumes = starts && !self.closing && !matches!(reason, RejectReason::Closed | RejectReason::NoSession);
        let fault = if self.closing { Fault::Ended(crate::ffi::EndCause::Closed) } else { Fault::of_reject(reason) };
        for &id in ids {
            let Some(transfer) = self.transfers.get_mut(&id) else { continue };
            let group_reply = transfer.batch_id.and_then(|group| self.groups.get_mut(&group).and_then(|group| group.reply.take()));
            if let Some(rep) = transfer.accept_reply.take().or(group_reply) {
                reply(fx, rep, TransferAnswer::Err(fault.clone()));
            }
        }
        let terminal = self.closing || matches!(fault, Fault::NoSession | Fault::Ended(_));
        let left: Vec<_> = ids.iter().map(|&id| (olds.get(&id).copied(), self.leave_commands(id))).collect();
        for &id in ids { self.drop_transfer(id, fx); }
        for (old, (key, commands)) in left {
            if terminal { Self::settle_commands(commands, &fault, fx); } else { self.replay_commands(now, key, old, commands, fx); }
        }
        if resumes { self.start_in_order(now, fx); }
    }

    fn group_of(&self, id: TransferId) -> Option<u64> { self.transfers.get(&id).and_then(|transfer| transfer.batch_id) }

    pub(super) fn copy_done(&mut self, now: Time, id: TransferId, attempt_id: AttemptId, copy: CopiedBlob, fx: &mut Fx) {
        if self.stage_of(id) == Some(TransferStage::Measuring) { return self.measured(now, id, attempt_id, copy, fx); }
        let sizing = self.sizing;
        let CopiedBlob { size, sha256, place, cached } = copy;
        let Some(transfer) = self.transfers.get_mut(&id) else { return };
        if transfer.stage != TransferStage::Copying || transfer.attempt_id != attempt_id {
            return;
        }
        let (cached, source_sha256, source_size) = match cached {
            CachedBlob::Prepared { source_sha256, source_size, name, mime, blob } => {
                transfer.prepared_hit = true;
                let (parts, multipart) = sizing.of(size, transfer.multipart_forced);
                if let Some(source) = transfer.source.as_mut() { source.parts = parts; }
                if let Some(steps) = transfer.steps.as_mut() {
                    if let Ok(mut body) = serde_json::from_str::<super::upload_codec::StepsBody>(&steps.body) {
                        body.multipart = multipart;
                        if let Some(name) = name { body.name = name; }
                        if let Some(mime) = mime { body.mime = mime; }
                        transfer.steps = Some(body.steps());
                    }
                }
                (*blob, source_sha256, source_size)
            }
            CachedBlob::PreparedStale => { transfer.prepared_stale = true; (CachedBlob::Miss, sha256.clone(), size) }
            cached => (cached, sha256.clone(), size),
        };
        if let Some(descriptor) = &transfer.prepare {
            transfer.source_sha256 = Some(source_sha256);
            transfer.prepare_sha256 = Some(crate::store::files::sha256_hex(descriptor));
        } else {
            transfer.source_sha256 = None;
            transfer.prepare_sha256 = None;
        }
        if transfer.prepared_hit { transfer.prepare = None; }
        let cached = if transfer.prepare.is_some() || transfer.held || transfer.over_limit(size) { CachedBlob::Miss } else { cached };
        if transfer.weight.is_none() {
            transfer.weight = Some(source_size);
            transfer.weighed_prepare = transfer.prepare.is_some() || transfer.prepared_hit;
        }
        transfer.size = size;
        transfer.sha256 = sha256;
        transfer.place = Some(place);
        transfer.cache_stale = cached == CachedBlob::Stale;
        if let CachedBlob::Fresh { blob_id } = cached {
            transfer.from_cache = true;
            transfer.signed_id = Some(blob_id);
        }
        if transfer.supply_back.is_some() {
            transfer.stage = TransferStage::PersistingCopy;
            return self.store(&[id], StoreKind::SyncUpload, fx);
        }
        let Some(group) = self.group_of(id) else {
            self.set(id, TransferStage::PersistingCopy);
            return self.store(&[id], StoreKind::SyncUpload, fx);
        };
        let Some(entry) = self.groups.get_mut(&group) else { return };
        entry.ready.insert(id);
        if entry.ready.len() < entry.ids.len() {
            return self.set(id, TransferStage::CopyReady);
        }
        let group_ids = entry.ids.clone();
        let ids: Vec<_> = group_ids.into_iter().filter(|member| self.stage_of(*member) == Some(TransferStage::CopyReady) || *member == id).collect();
        for &member in &ids {
            self.set(member, TransferStage::PersistingCopy);
        }
        self.store(&ids, StoreKind::SyncUpload, fx);
    }

    /// `CopyFailed` of the current attempt: a call that waits gets the error and the metadata goes, a restored transfer is `Failed`.
    pub(super) fn copy_failed(&mut self, now: Time, id: TransferId, attempt_id: AttemptId, error: String, fx: &mut Fx) {
        if self.stage_of(id) == Some(TransferStage::Measuring) { return self.measure_failed(now, id, attempt_id, error, fx); }
        let Some(transfer) = self.transfers.get(&id) else { return };
        if transfer.stage != TransferStage::Copying || transfer.attempt_id != attempt_id {
            return;
        }
        if transfer.supply_back.is_some() {
            return self.source_rejected(id, Fault::Copy(error), fx);
        }
        let ids = match self.group_of(id) {
            Some(group) => self.groups.get(&group).map(|group| group.ids.clone()).unwrap_or_default(),
            None => vec![id],
        };
        let waiting = ids.len() > 1 || self.transfers[&id].accept_reply.is_some();
        if !waiting {
            self.set(id, TransferStage::PersistingFailure);
            if let Some(transfer) = self.transfers.get_mut(&id) {
                transfer.error = Some(error);
                transfer.failure_abort = false;
            }
            return self.store(&[id], StoreKind::Failed, fx);
        }
        for &member in &ids {
            if member != id && self.stage_of(member) == Some(TransferStage::Copying) {
                run(fx, TransferEffect::CopyCancel { transfer_id: member });
            }
            self.remove_with(member, Removal::CopyFailed { error: error.clone() }, fx);
        }
        self.store(&ids, StoreKind::Removed, fx);
    }

    /// The transfer waits in `Removing` for the batch of its removal.
    pub(super) fn remove_with(&mut self, id: TransferId, removal: Removal, fx: &mut Fx) {
        self.release_step(id, fx);
        // A write without data replaces an earlier failure of the cycle.
        let without_data = match &removal {
            Removal::Confirmed(outcome @ OutboxOutcome::CompletedWithoutData { .. }) => Some(outcome.clone()),
            Removal::WithoutData { receipt_ids } => Some(OutboxOutcome::CompletedWithoutData { receipt_ids: receipt_ids.clone() }),
            _ => None,
        };
        if let (Some(transfer), Some(outcome)) = (self.transfers.get_mut(&id), without_data) { transfer.outcomes.insert(transfer.cycle_id, outcome); }
        self.stage_removal(id, removal);
    }

    /// The transfer waits in `Removing` with its Session request still held.
    fn stage_removal(&mut self, id: TransferId, removal: Removal) {
        if let Some(transfer) = self.transfers.get_mut(&id) {
            transfer.stage = TransferStage::Removing;
            transfer.removal = Some(removal);
        }
    }

    /// The temporary file took the place of the copy: the marker of the row goes, a call that waits for the swap gets its answer.
    pub(super) fn staged_promoted(&mut self, now: Time, id: TransferId, fx: &mut Fx) {
        let Some((key, stage)) = self.transfers.get(&id).map(|transfer| (transfer.key.clone(), transfer.stage)) else { return };
        if let Some(previous) = self.transfers.get_mut(&id).and_then(|transfer| transfer.previous.take()) {
            if let Some(upload_id) = previous.upload_id {
                self.orphans.insert(upload_id, previous.key);
                self.send_orphans(false, fx);
            }
        }
        let batch = self.send_batch(vec![StoreOp::UploadStaged { key }], fx);
        self.pending.insert(batch, Pending { ids: vec![id], kind: StoreKind::StagedCleared, orphan: None, answer: None, written: BTreeMap::new() });
        match stage {
            TransferStage::PersistingCopy => self.copy_committed(now, &[id], fx),
            TransferStage::PersistingPrepared => self.prepared_ready(now, id, fx),
            _ => {}
        }
    }

    /// The rename of the temporary file failed: the old copy and its metadata stay, only the temporary file goes, the call that waits for the swap learns it.
    pub(super) fn staged_promote_failed(&mut self, now: Time, id: TransferId, detail: String, fx: &mut Fx) {
        if self.stage_of(id) == Some(TransferStage::PersistingPrepared) { return self.fail_prepare(now, id, crate::value::sync::PrepareReason::Failed, detail, fx); }
        let fault = Fault::Rejected(RejectReason::Storage(detail));
        let Some(transfer) = self.transfers.get_mut(&id) else { return };
        let (Some(_), Some(previous)) = (transfer.supply_back.take(), transfer.previous.take()) else { return };
        let rep = transfer.supply_reply.take();
        *transfer = *previous;
        transfer.staged_failed = Some((rep, fault));
        self.write_restored(id, fx);
    }

    /// The batch of the old row after a failed swap: the call that waited for the swap and the temporary file wait for its `Committed`.
    pub(super) fn write_restored(&mut self, id: TransferId, fx: &mut Fx) {
        self.store(&[id], StoreKind::Failed, fx);
        if let Some(pending) = self.pending.get_mut(&(self.next_batch - 1)) { pending.kind = StoreKind::StagedRestored; }
    }

    /// `StagedRestored x Rejected`: nothing is answered before the old row is durable, a refusal of the Store goes again after the backoff.
    pub(super) fn staged_restore_rejected(&mut self, id: TransferId, reason: RejectReason, fx: &mut Fx) {
        if !self.transfers.get(&id).is_some_and(|transfer| transfer.staged_failed.is_some()) { return; }
        match reason {
            RejectReason::Storage(_) => self.backoff_restore(id, fx),
            RejectReason::Invalid(_) => self.staged_restored(id, fx),
            RejectReason::Closed | RejectReason::NoSession => self.interrupt(id, super::outbox_types::end_cause(&reason), fx),
        }
    }

    fn backoff_restore(&mut self, id: TransferId, fx: &mut Fx) {
        let Some(attempt) = self.storage_refused(id) else { return };
        let timer = self.timer();
        fx.push(Effect::Backoff { id: timer, policy: RetryPolicy::Upload, attempt, floor: std::time::Duration::ZERO, input: TransferInput::Tick { kind: TransferTick::StagedRestore { transfer_id: id } } });
    }

    /// The old row is committed after a failed swap: the temporary file goes, the call that waited for the swap learns the fault.
    pub(super) fn staged_restored(&mut self, id: TransferId, fx: &mut Fx) {
        let Some((rep, fault)) = self.transfers.get_mut(&id).and_then(|transfer| transfer.staged_failed.take()) else { return };
        run(fx, TransferEffect::DeleteFile { path: staged_file_id(id) });
        self.rounds_idle(id, fx);
        if let Some(rep) = rep { reply(fx, rep, TransferAnswer::Err(fault)); }
    }

    /// The file of the transfer is ready: a file the server holds already goes to the mutation, any other waits for its first part.
    pub(super) fn enter_upload(&mut self, now: crate::runtime::Time, id: TransferId, fx: &mut Fx) {
        let Some(transfer) = self.transfers.get_mut(&id) else { return };
        let (cached, batch) = (transfer.from_cache, transfer.batch_id);
        if cached && batch.is_none() { transfer.has_operation = true; }
        transfer.stage = if cached && batch.is_some() { TransferStage::BatchReady } else if cached { TransferStage::Mutating } else { TransferStage::Ready };
        transfer.intent_live = cached && batch.is_none();
        if cached && batch.is_some() {
            self.show(id, Shown::Uploading { progress: 100 }, fx);
            if let Some(group) = batch { self.batch_release(now, group, fx); }
        } else if cached {
            self.show(id, Shown::Uploading { progress: 100 }, fx);
            self.submit_mutation(id, fx);
        } else {
            self.show_queued(id, fx);
        }
    }

    /// `PersistingCopy x Committed`: the receipt, the transfer is `Ready`.
    pub(super) fn copy_committed(&mut self, now: Time, ids: &[TransferId], fx: &mut Fx) {
        let swapping: Vec<TransferId> = ids.iter().copied().filter(|id| self.transfers.get(id).is_some_and(|transfer| transfer.previous.is_some())).collect();
        for &id in &swapping {
            run(fx, TransferEffect::PromoteStaged { transfer_id: id });
        }
        let ids: Vec<TransferId> = ids.iter().copied().filter(|id| !swapping.contains(id)).collect();
        if ids.is_empty() { return; }
        let ids = &ids[..];
        let mut receipts = Vec::new();
        let mut accepted = Vec::new();
        for &id in ids {
            let Some(transfer) = self.transfers.get_mut(&id) else { continue };
            let supplied = transfer.supply_back.take();
            if supplied.is_some() { transfer.has_operation = true; }
            if supplied == Some(TransferStage::Failed) { transfer.cycle_id += 1; }
            if supplied.is_none() { accepted.push(id); }
            let supply_reply = transfer.supply_reply.take();
            if let Some(source) = transfer.new_source.take() {
                transfer.fields.extend(source.request.variables);
                transfer.mutation.body = source.body;
            }
            transfer.supply_values = Default::default();
            transfer.supply_local = String::new();
            transfer.next_step = NextStep::Part(1);
            transfer.confirmed_parts = 0;
            transfer.floor = 0;
            transfer.upload_id = None;
            transfer.blob_created_at = None;
            transfer.error = None;
            transfer.failed_at = None;
            transfer.etags.clear();
            let (preparing, limited) = (transfer.prepare.is_some(), transfer.over_limit(transfer.size));
            receipts.push(self.receipt(id));
            if let (Some(back), Some(rep)) = (supplied, supply_reply) {
                reply(fx, rep, if back == TransferStage::Failed { TransferAnswer::Receipt(self.receipt(id)) } else { TransferAnswer::Ok });
            }
            if preparing { self.queue_prepare(id, fx); } else if limited { self.fail_too_large(now, id, fx); } else { self.enter_upload(now, id, fx); }
        }
        for (position, &id) in ids.iter().enumerate() {
            let Some(transfer) = self.transfers.get_mut(&id) else { continue };
            if let Some(rep) = transfer.accept_reply.take() {
                reply(fx, rep, TransferAnswer::Receipt(receipts[position].clone()));
            }
        }
        if let Some(group) = ids.first().and_then(|id| self.group_of(*id)) {
            let group_ids = self.groups.get(&group).map(|entry| entry.ids.clone()).unwrap_or_default();
            if let Some(rep) = self.groups.get_mut(&group).and_then(|group| group.reply.take()) {
                reply(fx, rep, TransferAnswer::Receipts(group_ids.iter().map(|id| self.receipt(*id)).collect()));
            }
        }
        self.rounds_needed(accepted, fx);
        self.start_in_order(now, fx);
    }

    /// `PersistingCopy x Rejected(Storage)`: the copy is not durable, the whole batch is removed.
    pub(super) fn copy_rejected(&mut self, ids: &[TransferId], reason: RejectReason, fx: &mut Fx) {
        let mut removing = Vec::new();
        for &id in ids {
            if self.transfers.get(&id).is_some_and(|transfer| transfer.supply_back.is_some()) {
                self.source_rejected(id, Fault::of_reject(reason.clone()), fx);
                continue;
            }
            self.remove_with(id, Removal::Storage, fx);
            let accept = self.transfers.get_mut(&id).and_then(|transfer| transfer.accept_reply.take());
            let group = self.group_entry(id).and_then(|group| self.groups.get_mut(&group).and_then(|group| group.reply.take()));
            if let Some(rep) = accept.or(group) { reply(fx, rep, TransferAnswer::Err(Fault::of_reject(reason.clone()))); }
            removing.push(id);
        }
        if !removing.is_empty() { self.store(&removing, StoreKind::Removed, fx); }
    }

    pub(super) fn source_rejected(&mut self, id: TransferId, fault: Fault, fx: &mut Fx) {
        let Some(transfer) = self.transfers.get_mut(&id) else { return };
        let Some(back) = transfer.supply_back.take() else { return };
        if let Some(previous) = transfer.previous.take() {
            let rep = transfer.supply_reply.take();
            *transfer = *previous;
            run(fx, TransferEffect::DeleteFile { path: staged_file_id(id) });
            self.rounds_idle(id, fx);
            if let Some(rep) = rep { reply(fx, rep, TransferAnswer::Err(fault)); }
            return;
        }
        transfer.stage = back;
        transfer.source = None;
        transfer.steps = None;
        transfer.new_source = None;
        transfer.supply_values = Default::default();
        transfer.supply_local = String::new();
        let rep = transfer.supply_reply.take();
        self.delete_copy(id, fx);
        self.rounds_idle(id, fx);
        if let Some(rep) = rep { reply(fx, rep, TransferAnswer::Err(fault)); }
    }
}

/// A source without a path or without parts cannot be uploaded.
pub(super) fn source_invalid(source: &SuppliedSource) -> bool { source.source.path.is_empty() || source.source.parts == 0 }
