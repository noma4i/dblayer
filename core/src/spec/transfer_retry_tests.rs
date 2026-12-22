//! Owner-level tests of the owner `Transfer`: `Failed x Retry` of a mutation whose intent is gone or alive, and `RetryOutcome` of Outbox.

use super::transfer_harness::*;
use crate::owners::contract::ReplyId;
use crate::owners::store::StoreOp;
use crate::owners::write::outbox::{Fault, OpSource, OutboxOutcome};
use crate::owners::write::transfer::{TransferAnswer, TransferId, TransferInput, TransferStage};

const KEY: &str = "Moment:r1:upload";
const OTHER: &str = "Moment:r2:upload";

/// A single transfer whose mutation was rejected by the server: the intent is gone, the file is on the server.
fn rejected_single() -> (Twin, TransferId) {
    let mut twin = Twin::new();
    let id = twin.mutating(KEY);
    twin.mutation_outcome(KEY, OutboxOutcome::Rejected { error: "no".into() });
    twin.commit();
    assert_eq!(twin.stage(id), TransferStage::Failed);
    (twin, id)
}

/// A single transfer whose mutation failed with the intent alive: Retry goes through Outbox.
fn failed_single() -> (Twin, TransferId) {
    let mut twin = Twin::new();
    let id = twin.mutating(KEY);
    twin.mutation_outcome(KEY, OutboxOutcome::Failed { error: "boom".into() });
    twin.commit();
    assert_eq!(twin.stage(id), TransferStage::Failed);
    (twin, id)
}

fn intent_ops(out: &Out) -> Vec<u64> {
    out.batches.iter().flat_map(|batch| batch.ops.iter()).filter_map(|op| if let StoreOp::Intent { op_id, .. } = op { Some(*op_id) } else { None }).collect()
}

fn intent_cycles(out: &Out) -> Vec<(u32, u64)> {
    out.batches.iter().flat_map(|batch| batch.ops.iter()).filter_map(|op| if let StoreOp::Intent { attempts, cycle_id, .. } = op { Some((*attempts, *cycle_id)) } else { None }).collect()
}

/// The transfers these steps asked a round for, and the transfers they released.
fn rounds(outs: &[&Out]) -> (Vec<TransferId>, Vec<TransferId>) {
    let needed = outs.iter().flat_map(|out| out.round_needed()).flatten().collect();
    (needed, outs.iter().flat_map(|out| out.round_idle()).collect())
}

fn recreated(twin: &mut Twin, id: TransferId, keyed: &str) {
    let (reply, asked) = twin.retry(keyed, None);
    let out = &asked;
    assert_eq!((twin.stage(id), out.writes(), out.outbox_retries()), (TransferStage::PersistingRetry, 1, 0));
    assert!(out.replies(reply).is_empty(), "nothing before Committed");
    assert_eq!(out.kinds(), vec![crate::owners::store::UploadKind::Retrying]);
    let out = twin.commit();
    assert!(matches!(out.replies(reply).as_slice(), [TransferAnswer::Receipt(receipt)] if receipt.cycle_id == 2), "{:?}", out.replies(reply));
    assert_eq!((twin.stage(id), twin.t(id).cycle_id), (TransferStage::PersistingBatchIntent, 2));
    assert_eq!(out.writes(), 1);
    assert_eq!(intent_ops(&out), vec![id], "the reserved op_id of the element");
    assert_eq!(intent_cycles(&out), vec![(1, 2)], "the first attempt of the repeated cycle");
    assert!(out.submit_ops().is_empty());
    assert_eq!(rounds(&[&asked, &out]), (vec![id], vec![]), "only the retried transfer holds a round when its intent is persisted");
    let persisted = out;
    let out = twin.commit();
    assert_eq!(rounds(&[&asked, &persisted, &out]), (vec![id], vec![]), "the round is held through Submit");
    assert_eq!(twin.stage(id), TransferStage::Mutating);
    assert_eq!(out.submit_ops().len(), 1);
    assert_eq!(out.submit_ops()[0].origin, OpSource::Transfer { transfer_id: id, cycle_id: 2 });
    assert_eq!(out.outbox_retries(), 0, "no Retry of the removed intent");
}

#[test]
fn xfer_retry_removed_intent() {
    let (mut twin, id) = rejected_single();
    recreated(&mut twin, id, KEY);
}

#[test]
fn xfer_batch_retry_missing() {
    let mut twin = Twin::with_slots(4);
    let ids = twin.batch_mutating(&[KEY, OTHER]);
    twin.mutation_outcome("batch:1", OutboxOutcome::Rejected { error: "no".into() });
    twin.commit();
    assert!(ids.iter().all(|id| twin.stage(*id) == TransferStage::Failed));
    recreated(&mut twin, ids[0], KEY);
    assert_eq!(twin.stage(ids[1]), TransferStage::Failed, "the other element waits for its own retry");
}

#[test]
fn xfer_retry_mutation_outcome() {
    let (mut twin, id) = failed_single();
    let (reply, asked) = twin.retry(KEY, None);
    assert_eq!((twin.stage(id), asked.outbox_retries(), asked.writes()), (TransferStage::PersistingRetry, 1, 0));
    assert_eq!(rounds(&[&asked]), (vec![id], vec![]), "the round is held when the live intent is reused");
    let out = twin.post(TransferInput::RetryOutcome { cycles: vec![(id, 2)], result: Ok(4) });
    assert_eq!(rounds(&[&asked, &out]), (vec![id], vec![]), "no release until the outcome of the mutation");
    assert_eq!((twin.stage(id), twin.t(id).cycle_id), (TransferStage::Mutating, 2));
    assert!(matches!(out.replies(reply).as_slice(), [TransferAnswer::Receipt(receipt)] if receipt.cycle_id == 2));
    assert_eq!((out.submits(), out.writes()), (0, 0));
}

/// A refused retry ends the round coverage it asked for and starts nothing.
fn refused(twin: &Twin, id: TransferId, reply: ReplyId, asked: &Out, out: &Out, fault: Fault) {
    assert_eq!(rounds(&[asked]), (vec![id], vec![]), "the retry asks for one round");
    assert_eq!(rounds(&[out]), (vec![], vec![id]), "the refusal releases it once");
    assert_eq!((twin.stage(id), twin.t(id).cycle_id), (TransferStage::Failed, 1));
    assert_eq!(Twin::fault(out, reply), Some(fault));
    assert_eq!((out.writes(), out.submit_ops().len(), out.outbox_retries()), (0, 0, 0));
    assert!(!twin.has_pending(), "no batch left that could start a new cycle");
}

#[test]
fn xfer_retry_mutation_rejected() {
    let (mut twin, id) = failed_single();
    let (reply, asked) = twin.retry(KEY, None);
    let out = twin.post(TransferInput::RetryOutcome { cycles: vec![(id, 2)], result: Err(Fault::Invalid) });
    refused(&twin, id, reply, &asked, &out, Fault::Invalid);
    let (reply, out) = twin.outcome(id, 1);
    assert_eq!(out.replies(reply), vec![TransferAnswer::Outcome(OutboxOutcome::Failed { error: "boom".into() }, None)], "the old cycle keeps its outcome");

    // The Store refuses the batch that recreates the removed intent.
    let (mut twin, id) = rejected_single();
    let (reply, asked) = twin.retry(KEY, None);
    let out = twin.reject(storage());
    refused(&twin, id, reply, &asked, &out, Fault::Rejected(storage()));
}

#[test]
fn xfer_retry_mutation_stale() {
    let (mut twin, id) = failed_single();
    let strays = [vec![(id, 2)], vec![(id + 50, 2)]];
    for cycles in strays {
        let out = twin.post(TransferInput::RetryOutcome { cycles, result: Ok(4) });
        assert!(Twin::quiet(&out), "{out:?}");
        assert_eq!(twin.stage(id), TransferStage::Failed);
    }
    twin.retry(KEY, None);
    for cycles in [vec![(id, 5)], vec![(id + 50, 2)], vec![(id, 2), (id + 50, 2)]] {
        let out = twin.post(TransferInput::RetryOutcome { cycles, result: Ok(4) });
        assert!(Twin::quiet(&out), "{out:?}");
        assert_eq!(twin.stage(id), TransferStage::PersistingRetry);
    }
    let (mut twin, id) = rejected_single();
    twin.retry(KEY, None);
    let out = twin.post(TransferInput::RetryOutcome { cycles: vec![(id, 2)], result: Ok(4) });
    assert!(Twin::quiet(&out), "no wait for Outbox: {out:?}");
    assert_eq!(twin.stage(id), TransferStage::PersistingRetry);
}
