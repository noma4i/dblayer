//! Owner-level tests of the `outbox` machine: the discard of an operation that ended `Failed{RestoreFailed}` and the answers no operation owns. Names are the `Test` column.

use super::outbox_harness::*;
use super::outbox_harness::{Policy, St};
use crate::owners::store::StoreOp;
use crate::owners::write::outbox::{Fault, OutboxAnswer, OutboxInput, OutboxOutcome, StoredOp};

const DISCARD: u64 = 60;
const API: u64 = 61;

fn dropped() -> Twin {
    let mut twin = Twin::bare();
    declare(&mut twin);
    let stored = StoredOp { answered: None, op_id: 7, op: model_op("r", Policy::Rollback, false), created_at: 0, status: crate::owners::write::operation_status::OperationStatus::Pending, pending: None, attempts: 1, cycle_id: 1, cause: None, restore_failed: Some("layout".into()), restore_element: Some(("op".into(), "k1".into())), removed_rows: Vec::new(), consented: false };
    twin.post(OutboxInput::Restored { ops: vec![stored], pending_lost: false });
    twin.post(OutboxInput::RestoreReady { epoch: EPOCH });
    twin
}

#[test]
fn out_discard_restore_failed_committed() {
    let mut twin = dropped();
    let discarded = twin.post(discard(None, DISCARD));
    assert_eq!(twin.stage(7), Some(St::RollingBack(super::outbox_harness::RWhy::Discarded)));
    assert!(answers(&discarded, DISCARD).is_empty(), "nothing is answered before the commit");
    assert_eq!(twin.batch_ops(), vec![StoreOp::DiscardRestoreFailed { table: "op".into(), key: "k1".into() }, StoreOp::RemoveIntent { op_id: 7 }], "the dropped intent has no optimistic effects to take back");
    let effects = twin.committed(7);
    assert_eq!(twin.stage(7), Some(St::Done));
    assert_eq!(answers(&effects, DISCARD), vec![OutboxAnswer::Ok]);
    let outcome = twin.post(OutboxInput::Outcome { receipt: twin.receipt(7, EPOCH), reply: WAITER , discard_on_failure: false});
    assert_eq!(answers(&outcome, WAITER), vec![OutboxAnswer::Outcome(OutboxOutcome::Discarded)]);
    let again = twin.post(discard(None, API));
    assert_eq!(answers(&again, API), vec![OutboxAnswer::Err(Fault::NotFound)], "the operation and its element are gone");
}

#[test]
fn out_open_orphan_answer() {
    let mut twin = Twin::new();
    twin.post(OutboxInput::OrphanAnswers { request_ids: vec![41, 42] });
    assert_eq!(twin.batch_ops(), vec![StoreOp::RemoveAnswer { request_id: 41 }, StoreOp::RemoveAnswer { request_id: 42 }]);
    assert!(twin.state().ops.is_empty(), "the owner holds no operation for them");
    twin.post(OutboxInput::OrphanAnswers { request_ids: Vec::new() });
    assert!(twin.store_batches.is_empty(), "no answers, no batch");
}
