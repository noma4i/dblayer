//! Owner `LocalWrites` inside the Outbox actor: local writes, file copies, ephemeral expiry and `Drained`.
use super::outbox::{Batch, LocalCall, Outbox, OutboxState};
use super::outbox_types::*;

use crate::owners::contract::{BatchId, Drained, ReplyId};

use crate::owners::store::{RowValue, StoreOp};
use crate::runtime::{Effect, Effects, Epoch, ScheduleId, Time};



impl OutboxState {
    pub(super) fn writes_active(&self) -> usize { self.batches.values().filter(|batch| matches!(batch, Batch::Write { .. })).count() }

    pub(super) fn maybe_drained(&mut self, fx: &mut Effects<Outbox>) {
        if self.closing && self.writes_active() == 0 && !self.drained {
            self.drained = true;
            fx.push(Effect::Run(OutboxEffect::Drained(Drained { owner: if self.author == crate::owners::contract::BatchAuthor::LocalWrites { "local_writes" } else { "outbox" } })));
        }
    }

    pub(super) fn local_write(&mut self, now: u64, call: LocalCall, epoch: Epoch, reply: ReplyId, fx: &mut Effects<Outbox>) {
        if self.closing {
            return Self::reply(fx, reply, OutboxAnswer::Err(Fault::Ended(crate::ffi::EndCause::Closed)));
        }
        if epoch != self.epoch {
            return Self::reply(fx, reply, OutboxAnswer::Err(Fault::NoSession));
        }
        self.write_now(now, call, reply, fx);
    }

    pub(super) fn write_now(&mut self, now: u64, call: LocalCall, reply: ReplyId, fx: &mut Effects<Outbox>) {
        let now = Time(now);
        let expire = match call.kind {
            LocalWriteKind::SetEphemeral { expire_after: Some(after) } => Some(Time(now.0 + after)),
            _ => None,
        };
        let batch = self.next_batch;
        self.next_batch += 1;
        self.commit_write(batch, &call, fx);
        self.batches.insert(batch, Batch::Write { reply, call: Box::new(call), expire });
    }

    pub(super) fn commit_write(&self, batch: BatchId, call: &LocalCall, fx: &mut Effects<Outbox>) {
        let LocalCall { model, kind, row, values } = call;
        let rows = vec![RowValue { row_id: row.into(), values: values.into() }];
        let op = match kind {
            LocalWriteKind::Model(effects) => StoreOp::Planned { effects: effects.clone() },
            LocalWriteKind::Snapshot => StoreOp::Show { model: model.into(), row_id: row.into() },
            LocalWriteKind::AttachCopy { copy, name, mime } => StoreOp::AttachCopied { model: model.into(), row_id: row.into(), field: values.into(), copy: copy.clone(), name: name.clone(), mime: mime.clone() },
            LocalWriteKind::Detach => StoreOp::DetachFile { model: model.into(), row_id: row.into(), field: values.into() },
            LocalWriteKind::SetEphemeral { .. } => StoreOp::EphemeralRows { model: model.into(), rows },
            LocalWriteKind::SetLocalPending => StoreOp::LocalPending { model: model.into(), rows },
            _ => StoreOp::LocalRows { model: model.into(), rows },
        };
        let ops = match kind {
            LocalWriteKind::Landing { rows, read } => read.iter().cloned().map(StoreOp::ReadLanding)
                .chain(rows.iter().map(|(model, rows)| StoreOp::Rows { model: model.clone(), rows: rows.clone() }))
                .collect(),
            LocalWriteKind::AttachCopy { .. } => vec![op, StoreOp::Show { model: model.into(), row_id: row.into() }],
            _ => vec![op],
        };
        self.commit(batch, ops, 0, fx);
    }

    pub(super) fn expire(&mut self, model: String, row: String, due: Time, fx: &mut Effects<Outbox>) {
        if self.ephemeral.get(&row).is_some_and(|written| *written > due) {
            return;
        }
        self.ephemeral.remove(&row);
        let batch = self.next_batch;
        self.next_batch += 1;
        self.commit(batch, vec![StoreOp::RemoveRows { model, ids: vec![row] }], 0, fx);
    }

    pub(super) fn arm_expiry(&mut self, model: String, row: String, revision: u64, deadline: u64, fx: &mut Effects<Outbox>) {
        self.disarm_expiry(&model, &row, fx);
        let id = ScheduleId(EXPIRE_TIMER + self.next_schedule);
        self.next_schedule += 1;
        self.expiry.insert((model.clone(), row.clone()), (id, revision));
        fx.push(Effect::ScheduleAt { id, at: Time(deadline), input: OutboxInput::ExpireRow { model, row, revision } });
    }

    pub(super) fn arm_reset(&mut self, reset: crate::owners::store::EphemeralReset, fx: &mut Effects<Outbox>) {
        let key = (reset.model.clone(), reset.row_id.clone(), reset.field.clone());
        if let Some((id, _)) = self.resets.remove(&key) { fx.push(Effect::Cancel(id)); }
        let id = ScheduleId(EXPIRE_TIMER + self.next_schedule);
        self.next_schedule += 1;
        self.resets.insert(key, (id, reset.position));
        fx.push(Effect::ScheduleAt { id, at: Time(reset.deadline), input: OutboxInput::ResetField { reset } });
    }

    pub(super) fn reset_field(&mut self, reset: crate::owners::store::EphemeralReset, fx: &mut Effects<Outbox>) {
        let key = (reset.model.clone(), reset.row_id.clone(), reset.field.clone());
        if !self.resets.get(&key).is_some_and(|(_, held)| *held == reset.position) { return; }
        self.resets.remove(&key);
        let batch = self.next_batch;
        self.next_batch += 1;
        self.commit(batch, vec![StoreOp::ResetEphemeral { model: reset.model, row_id: reset.row_id, field: reset.field, position: reset.position }], 0, fx);
    }

    pub(super) fn disarm_expiry(&mut self, model: &str, row: &str, fx: &mut Effects<Outbox>) {
        if let Some((id, _)) = self.expiry.remove(&(model.to_string(), row.to_string())) { fx.push(Effect::Cancel(id)); }
    }

    pub(super) fn expire_row(&mut self, model: String, row: String, revision: u64, fx: &mut Effects<Outbox>) {
        if !self.expiry.get(&(model.clone(), row.clone())).is_some_and(|(_, held)| *held == revision) { return; }
        self.expiry.remove(&(model.clone(), row.clone()));
        let batch = self.next_batch;
        self.next_batch += 1;
        self.commit(batch, vec![StoreOp::ExpireRow { model, row_id: row, write_revision: revision }], 0, fx);
    }

}
