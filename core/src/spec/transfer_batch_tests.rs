//! Owner-level tests of the owner `Transfer`: the elements of a batch (`BatchReady`, the mutation of the batch, the single mutations, the removal of an element and `renumber`).

use serde_json::{json, Value};

use super::transfer_harness::*;
use crate::owners::contract::Online;
use crate::owners::store::{EffectRow, IntentEffects};
use crate::owners::write::outbox::{Fault, OpSource, OutboxOutcome, ReserveTarget};
use crate::owners::write::rounds::RoundsInput;
use crate::owners::write::transfer::{BatchItem, Joint, Renumber, Shown, TransferAnswer, TransferEffect, TransferId, TransferInput, TransferStage, SIGNED_ID_SENTINEL};

const KEY: &str = "Moment:r1:upload";
const OTHER: &str = "Moment:r2:upload";
const THIRD: &str = "Moment:r3:upload";
const FOURTH: &str = "Moment:r4:upload";

fn fielded(key: &str) -> BatchItem {
    let mut element = item(key, 1);
    element.fields = json!({"name": key, "position": 0, "size": 0, "signedId": SIGNED_ID_SENTINEL}).as_object().unwrap().clone();
    element.mutation.body = json!({"variables": {"name": key, "position": 0, "size": 0, "signedId": SIGNED_ID_SENTINEL}}).to_string();
    element
}

fn rules(minimum: usize, renumber: bool) -> Joint {
    let renumber = renumber.then(|| Renumber { position: "position".into(), size: "size".into(), position_target: "position".into(), size_target: "size".into(), start: 1 });
    Joint { minimum, renumber, ..joint() }
}

fn single(id: TransferId) -> OpSource { OpSource::Transfer { transfer_id: id, cycle_id: 1 } }

/// A batch with every file started; the outputs hold the first `Needed`.
fn accepted(keys: &[&str], minimum: usize, renumber: bool) -> (Twin, Vec<TransferId>, Vec<Out>) {
    let mut twin = Twin::with_slots(4);
    let (ids, mut outs) = twin.accepted_items_with_outputs(keys.iter().map(|key| fielded(key)).collect(), rules(minimum, renumber));
    for _ in &ids {
        let out = twin.commit();
        assert_eq!(out.steps().len(), 1);
        outs.push(out);
    }
    (twin, ids, outs)
}

fn batch(keys: &[&str], minimum: usize, renumber: bool) -> (Twin, Vec<TransferId>) {
    let (twin, ids, _) = accepted(keys, minimum, renumber);
    (twin, ids)
}

/// From the last step of the file to the answered write of `completed`; the last output holds the intent write of a full group.
fn last_step(twin: &mut Twin, id: TransferId) -> Vec<Out> {
    vec![twin.step_ok(id, 1, None), twin.commit(), twin.commit(), twin.completed(id), twin.commit()]
}

/// The file of the element is on the server and the write of `completed` is answered.
fn file_done(twin: &mut Twin, id: TransferId) -> Out {
    let out = last_step(twin, id).pop().expect("the last output");
    if twin.state().transfers.values().any(|transfer| transfer.stage == TransferStage::PersistingBatchIntent) {
        assert_eq!(out.writes(), 1);
        assert!(out.submit_ops().is_empty());
        twin.commit()
    } else { out }
}

fn persisting_joint() -> (Twin, Vec<TransferId>) {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    last_step(&mut twin, ids[1]);
    (twin, ids)
}

#[test]
fn xfer_batch_intent_invalid() {
    let (mut twin, ids) = persisting_joint();
    let out = twin.reject(crate::owners::contract::RejectReason::Invalid(String::new()));
    assert_eq!((out.writes(), out.rows().len()), (1, 2));
    assert!(ids.iter().all(|id| twin.stage(*id) == TransferStage::PersistingFailure));
    assert!(out.submit_ops().is_empty());
}

#[test]
fn xfer_completed_batch() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    twin.step_ok(ids[0], 1, None);
    twin.commit();
    twin.commit();
    let out = twin.completed(ids[0]);
    assert_eq!(twin.stage(ids[0]), TransferStage::PersistingComplete);
    assert_eq!(out.rows().len(), 1);
    assert!(out.rows()[0].0.completed);
    assert!(out.batches[0].ops.iter().all(|op| !matches!(op, crate::owners::store::StoreOp::Intent { .. })));
    assert!(out.submit_ops().is_empty());
}

fn variables(op: &crate::owners::write::outbox::NewOp) -> Value { serde_json::from_str::<Value>(&op.body).unwrap()["variables"].clone() }

#[test]
fn xfer_batch_mutation() {
    let (mut twin, ids, outs) = accepted(&[KEY, OTHER], 2, false);
    let mut active = Default::default();
    assert!(covers(&mut active, &outs, &ids), "the round starts with every member");
    let first = last_step(&mut twin, ids[0]);
    let waiting = first.last().expect("the last output");
    assert_eq!((twin.stage(ids[0]), twin.stage(ids[1])), (TransferStage::BatchReady, TransferStage::Uploading));
    assert_eq!((waiting.shows(), submits(&first)), (vec![Shown::Uploading { progress: 100 }], 0), "the element waits, nothing goes to the server");
    assert_eq!(waiting.round_idle(), vec![ids[0]], "a waiting member needs no round");
    assert!(covers(&mut active, &first, &ids[1..]), "the other member keeps the round");

    let last = last_step(&mut twin, ids[1]);
    let intent = last.last().expect("the last output");
    assert!(covers(&mut active, &last, &ids), "joint intent");
    assert!(ids.iter().all(|id| twin.stage(*id) == TransferStage::PersistingBatchIntent));
    assert_eq!((intent.writes(), submits(&last)), (1, 0), "nothing is submitted before the Store answers");
    assert!(intent.batches[0].ops.iter().any(|op| matches!(op, crate::owners::store::StoreOp::Intent { op_id: 1_000_001, origin: crate::owners::store::IntentOrigin::TransferGroup { batch_id: 1, transfer_ids }, .. } if *transfer_ids == ids)), "the group intent and member ids share a batch: {:?}", intent.batches);
    let out = twin.commit();
    assert!(covers(&mut active, std::slice::from_ref(&out), &ids), "joint mutation");
    assert!(ids.iter().all(|id| twin.stage(*id) == TransferStage::Mutating));
    let ops = out.submit_ops();
    assert_eq!(ops.len(), 1, "one request for the batch");
    assert!(matches!(&ops[0].origin, OpSource::TransferGroup { batch_id: 1, members } if members.iter().map(|member| member.transfer_id).collect::<Vec<_>>() == ids));
    assert_eq!(variables(ops[0])["items"], json!([{"name": KEY, "position": 0, "size": 0, "signedId": "signed"}, {"name": OTHER, "position": 0, "size": 0, "signedId": "signed"}]), "the elements in the original order with the signed ids");

    let end = twin.mutation_outcome("batch:1", OutboxOutcome::Confirmed { revision: 9, result: None, row_id: None });
    assert_eq!((end.removed(), end.writes()), (vec![KEY.to_string(), OTHER.to_string()], 1), "every element leaves in one write");
    let ends = [end, twin.commit()];
    for out in &ends {
        stays_covered(&mut active, out);
    }
    assert_eq!((submits(&ends), active.len()), (0, 0), "every member is released at its end");
    for id in ids {
        let (reply, out) = twin.outcome(id, 1);
        assert_eq!((out.replies(reply), twin.stage(id)), (vec![TransferAnswer::Outcome(OutboxOutcome::Confirmed { revision: 9, result: None, row_id: None }, None)], TransferStage::Done));
    }
}

#[test]
fn xfer_batch_singles() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    twin.cancel(OTHER);
    twin.commit();
    assert_eq!(twin.stage(ids[1]), TransferStage::Done);
    twin.step_ok(ids[0], 1, None);
    twin.commit();
    twin.commit();
    twin.completed(ids[0]);
    let intent = twin.commit();
    assert_eq!(intent.batches.len(), 1);
    assert!(intent.batches[0].ops.iter().any(|op| matches!(op, crate::owners::store::StoreOp::Intent { op_id, origin: crate::owners::store::IntentOrigin::Transfer { transfer_id }, .. } if *op_id == ids[0] && *transfer_id == ids[0])), "the first single intent must name its member: {:?}", intent.batches);
    let out = twin.commit();
    let ops = out.submit_ops();
    assert_eq!((twin.stage(ids[0]), ops.len()), (TransferStage::Mutating, 1), "fewer than the minimum remain: the element goes alone");
    assert_eq!(ops[0].origin, single(ids[0]));
}

#[test]
fn xfer_batch_singles_next() {
    let (mut twin, ids, outs) = accepted(&[KEY, OTHER, THIRD], 3, false);
    let mut active = Default::default();
    assert!(covers(&mut active, &outs, &ids), "the round starts with every member");
    let (_, cancel) = twin.cancel(THIRD);
    assert!(covers(&mut active, &[cancel, twin.commit()], &ids[..2]), "the others keep the round after a cancel");
    let first = last_step(&mut twin, ids[0]);
    assert_eq!(first.last().expect("the last output").round_idle(), vec![ids[0]], "a waiting member needs no round");
    assert!(covers(&mut active, &first, &ids[1..2]), "the other member keeps the round");
    let last = last_step(&mut twin, ids[1]);
    assert!(covers(&mut active, &last, &ids[..1]), "first single intent");
    assert_eq!((last.last().expect("the last output").writes(), submits(&last)), (1, 0), "nothing is submitted before the Store answers");
    let out = twin.commit();
    assert!(covers(&mut active, std::slice::from_ref(&out), &ids[..1]), "first single mutation");
    assert_eq!((twin.stage(ids[0]), twin.stage(ids[1])), (TransferStage::Mutating, TransferStage::BatchReady));
    assert_eq!(out.submit_ops().iter().map(|op| op.origin.clone()).collect::<Vec<_>>(), vec![single(ids[0])], "the first element goes alone");
    let pending = twin.mutation_outcome(KEY, OutboxOutcome::Confirmed { revision: 5, result: None, row_id: None });
    assert_eq!((twin.stage(ids[1]), pending.writes()), (TransferStage::PersistingBatchIntent, 2));
    assert!(pending.batches.iter().any(|batch| batch.ops.iter().any(|op| matches!(op, crate::owners::store::StoreOp::Intent { op_id, origin: crate::owners::store::IntentOrigin::Transfer { transfer_id }, .. } if *op_id == ids[1] && *transfer_id == ids[1]))), "the next single intent names its member: {:?}", pending.batches);
    assert!(pending.submit_ops().is_empty());
    assert!(covers(&mut active, std::slice::from_ref(&pending), &ids[1..2]), "next single intent");
    let rest = [twin.commit(), twin.commit()];
    assert!(covers(&mut active, &rest, &ids[1..2]), "next single mutation");
    assert!(rest[0].submit_ops().is_empty());
    let ops = rest[1].submit_ops();
    assert_eq!((twin.stage(ids[1]), ops.len()), (TransferStage::Mutating, 1), "the next element goes when the previous one ended");
    assert_eq!(ops[0].origin, single(ids[1]));
    let ends = [twin.mutation_outcome(OTHER, OutboxOutcome::Confirmed { revision: 6, result: None, row_id: None }), twin.commit()];
    for out in &ends {
        stays_covered(&mut active, out);
    }
    assert_eq!((submits(&ends), active.len()), (0, 0), "every member is released at its end");
}

/// The single intents of `out` as `(op_id, member)`.
fn single_intents(out: &Out) -> Vec<(u64, TransferId)> {
    out.batches.iter().flat_map(|batch| batch.ops.iter()).filter_map(|op| if let crate::owners::store::StoreOp::Intent { op_id, origin: crate::owners::store::IntentOrigin::Transfer { transfer_id }, .. } = op { Some((*op_id, *transfer_id)) } else { None }).collect()
}

#[test]
fn xfer_batch_singles_failed_order() {
    let (mut twin, ids, outs) = accepted(&[KEY, OTHER, THIRD, FOURTH], 4, false);
    let receipts: Vec<u64> = outs.iter().flat_map(|out| out.runs.iter()).filter_map(|run| if let TransferEffect::Reply { answer: TransferAnswer::Receipts(receipts), .. } = run { Some(receipts.iter().map(|receipt| receipt.op_id).collect::<Vec<_>>()) } else { None }).flatten().collect();
    assert_eq!(receipts, ids, "the receipts follow the order of the elements");
    twin.cancel(FOURTH);
    twin.commit();
    file_done(&mut twin, ids[0]);
    file_done(&mut twin, ids[1]);
    let first = file_done(&mut twin, ids[2]);
    assert_eq!(first.submit_ops().iter().map(|op| op.origin.clone()).collect::<Vec<_>>(), vec![single(ids[0])]);

    let failed = twin.mutation_outcome(KEY, OutboxOutcome::Failed { error: "boom".into() });
    assert_eq!((single_intents(&failed), failed.submit_ops().len()), (vec![(ids[1], ids[1])], 0), "the failure starts the second intent");
    let acknowledged = twin.commit();
    assert_eq!((single_intents(&acknowledged), acknowledged.submit_ops().len()), (vec![], 0), "no third element while the second intent is in the Store");
    let second = twin.commit();
    let ops = second.submit_ops();
    assert_eq!(ops.iter().map(|op| (op.origin.clone(), op.row_id.as_str(), variables(op))).collect::<Vec<_>>(), vec![(single(ids[1]), "r2", json!({"name": OTHER, "position": 0, "size": 0, "signedId": "signed"}))]);
    assert_eq!(single_intents(&second), vec![], "no third intent before the second element ends");

    let ended = twin.mutation_outcome(OTHER, OutboxOutcome::Confirmed { revision: 7, result: None, row_id: None });
    assert_eq!((single_intents(&ended), ended.submit_ops().len()), (vec![(ids[2], ids[2])], 0));
    assert!(twin.commit().submit_ops().is_empty());
    let third = twin.commit();
    let ops = third.submit_ops();
    assert_eq!(ops.iter().map(|op| (op.origin.clone(), op.row_id.as_str(), variables(op))).collect::<Vec<_>>(), vec![(single(ids[2]), "r3", json!({"name": THIRD, "position": 0, "size": 0, "signedId": "signed"}))]);
}

#[test]
fn xfer_batch_member_in_flight() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    file_done(&mut twin, ids[1]);
    let ((cancel, out), (discard, other)) = (twin.cancel(KEY), twin.discard(OTHER));
    assert_eq!((Twin::fault(&out, cancel), Twin::fault(&other, discard)), (Some(Fault::InFlight), Some(Fault::InFlight)));
    assert!(ids.iter().all(|id| twin.stage(*id) == TransferStage::Mutating) && out.writes() + other.writes() == 0);
}

#[test]
fn xfer_batch_member_cancel() {
    let (mut twin, ids) = batch(&[KEY, OTHER, THIRD], 2, true);
    let (reply, out) = twin.cancel(OTHER);
    assert_eq!((out.cancel_steps(), out.removed(), out.writes()), (1, vec![OTHER.to_string()], 1), "the file in the network is stopped, the element goes in one write");
    assert!(out.replies(reply).is_empty(), "nothing is answered before the commit");
    let out = twin.commit();
    assert_eq!((out.replies(reply), twin.stage(ids[1])), (vec![TransferAnswer::Cancelled(true)], TransferStage::Done));
    assert!(ids.iter().filter(|id| **id != ids[1]).all(|id| twin.t(*id).fields["size"] == json!(2)), "the others learn the new size");
}

#[test]
fn xfer_batch_member_discard() {
    let mut twin = Twin::with_slots(4);
    let effects = |row: &str| IntentEffects { rows: vec![EffectRow { model: "Moment".into(), row_id: row.into(), values: "{}".into() }], ..Default::default() };
    let items: Vec<BatchItem> = [(KEY, "r1"), (OTHER, "r2")].iter().map(|(key, row)| BatchItem { mutation: crate::owners::write::outbox::NewOp { effects: effects(row), ..fielded(key).mutation }, ..fielded(key) }).collect();
    let reply = twin.reply();
    twin.post(TransferInput::AcceptBatch { joint: Box::new(rules(2, false)), epoch: EPOCH, items, reply });
    let ids: Vec<TransferId> = [KEY, OTHER].iter().map(|key| twin.state().open_id(key).unwrap()).collect();
    for (op, id) in [(11, ids[0]), (12, ids[1])] {
        twin.post(TransferInput::OpReserved { target: ReserveTarget::Transfer(id), result: Ok(op) });
    }
    let group = twin.t(ids[0]).batch_id.unwrap();
    twin.post(TransferInput::OpReserved { target: ReserveTarget::Group(group), result: Ok(13) });
    twin.commit();
    ids.iter().for_each(|id| drop(twin.copy_done(*id)));
    twin.commit();
    twin.commit();
    twin.commit();
    let (reply, out) = twin.discard(KEY);
    assert_eq!((out.rolled_back(), out.removed()), (vec![11], vec![KEY.to_string()]), "the optimistic row of the element goes, the other stays");
    let out = twin.commit();
    assert_eq!(out.replies(reply), vec![TransferAnswer::Ok]);
}

#[test]
fn xfer_a_member_of_a_dropped_group_leaves_like_a_single() {
    {
        let (mut twin, ids) = batch(&[KEY, OTHER, THIRD], 3, false);
        twin.cancel(THIRD);
        twin.commit();
        file_done(&mut twin, ids[0]);
        file_done(&mut twin, ids[1]);
        assert_eq!((twin.stage(ids[0]), twin.stage(ids[1])), (TransferStage::Mutating, TransferStage::BatchReady));
        let (reply, out) = twin.cancel(OTHER);
        assert_eq!((out.removed(), out.writes()), (vec![OTHER.to_string()], 1));
        assert!(out.batches[0].ops.iter().any(|op| matches!(op, crate::owners::store::StoreOp::RollBack { op_id } if *op_id == ids[1])), "removal and rollback share the same batch: {:?}", out.batches);
        let out = twin.commit();
        assert_eq!((out.replies(reply), twin.stage(ids[1]), twin.stage(ids[0])), (vec![TransferAnswer::Cancelled(true)], TransferStage::Done, TransferStage::Mutating), "the single of the first element is not touched");
    }
    {
        let (mut twin, ids) = batch(&[KEY, OTHER, THIRD], 3, true);
        twin.cancel(THIRD);
        twin.commit();
        file_done(&mut twin, ids[0]);
        file_done(&mut twin, ids[1]);
        assert_eq!((twin.stage(ids[0]), twin.stage(ids[1])), (TransferStage::Mutating, TransferStage::BatchReady), "the group dropped to singles: one runs, one waits");
        let (reply, out) = twin.discard(OTHER);
        assert_eq!((out.removed(), out.rolled_back()), (vec![OTHER.to_string()], vec![ids[1]]), "it goes like a single: its row and its op roll back");
        assert!(out.numbers().is_empty(), "the dropped group is not renumbered");
        let out = twin.commit();
        assert_eq!((out.replies(reply), twin.stage(ids[1]), twin.stage(ids[0])), (vec![TransferAnswer::Ok], TransferStage::Done, TransferStage::Mutating), "the single of the first element keeps running");
    }
}

#[test]
fn xfer_batch_ready_retry() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    let (reply, out) = twin.retry(KEY, None);
    assert!(matches!(out.replies(reply).as_slice(), [TransferAnswer::Receipt(receipt)] if receipt.op_id == ids[0]));
    assert_eq!(twin.stage(ids[0]), TransferStage::BatchReady);
}

#[test]
fn xfer_batch_ready_other() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    let mut inputs = twin.stray_results(ids[0]);
    inputs.extend([TransferInput::Online(Online(true)), TransferInput::SlotFreed, TransferInput::MutationOutcome { transfer_id: ids[1], cycle_id: 1, intent_removed: true, outcome: OutboxOutcome::Confirmed { revision: 1, result: None, row_id: None }, row_never_created: false }]);
    twin.ignores(ids[0], inputs);
}

#[test]
fn xfer_batch_failed() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    file_done(&mut twin, ids[1]);
    let out = twin.mutation_outcome("batch:1", OutboxOutcome::Failed { error: "boom".into() });
    assert_eq!((out.writes(), out.rows().len(), twin.stage(ids[0])), (1, 2, TransferStage::PersistingFailure));
    let out = twin.commit();
    assert!(ids.iter().all(|id| twin.stage(*id) == TransferStage::Failed));
    assert_eq!(out.shows(), vec![Shown::Failed { error: "boom".into() }, Shown::Failed { error: "boom".into() }]);
}

#[test]
fn xfer_batch_retry_mutation() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    file_done(&mut twin, ids[1]);
    twin.mutation_outcome("batch:1", OutboxOutcome::Failed { error: "boom".into() });
    twin.commit();
    let (reply, out) = twin.retry(KEY, None);
    assert!(ids.iter().all(|id| twin.stage(*id) == TransferStage::PersistingRetry));
    assert_eq!((out.writes(), out.outbox_retries()), (0, 1));
    assert!(out.replies(reply).is_empty());
    assert!(out.submit_ops().is_empty());
    let cycles = ids.iter().map(|id| (*id, 2)).collect();
    let out = twin.post(TransferInput::RetryOutcome { cycles, result: Ok(2) });
    assert!(ids.iter().all(|id| twin.stage(*id) == TransferStage::Mutating));
    assert_eq!(out.outbox_retries(), 0);
    assert!(out.submit_ops().is_empty());
    assert!(matches!(out.replies(reply).as_slice(), [TransferAnswer::Receipt(receipt)] if receipt.cycle_id == 2));
}

#[test]
fn xfer_batch_retry_file() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    twin.step_error(ids[0], false);
    twin.commit();
    assert_eq!(twin.stage(ids[0]), TransferStage::Failed);
    let (reply, out) = twin.retry(KEY, None);
    assert_eq!((twin.stage(ids[0]), twin.stage(ids[1]), out.writes()), (TransferStage::PersistingRetry, TransferStage::Uploading, 1), "only the element of the failed file is written");
    let out = twin.commit();
    assert!(matches!(out.replies(reply).as_slice(), [TransferAnswer::Receipt(receipt)] if receipt.cycle_id == 2), "{:?}", out.replies(reply));
    assert_eq!((twin.t(ids[0]).cycle_id, twin.stage(ids[0])), (2, TransferStage::PersistingAttempt));
    assert_eq!(twin.commit().steps().len(), 1);
}

#[test]
fn xfer_batch_removal_releases_mutation() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    twin.cancel(OTHER);
    let intent = twin.commit();
    assert_eq!(intent.batches.len(), 1);
    assert!(intent.batches[0].ops.iter().any(|op| matches!(op, crate::owners::store::StoreOp::Intent { op_id, origin: crate::owners::store::IntentOrigin::Transfer { transfer_id }, .. } if *op_id == ids[0] && *transfer_id == ids[0])), "the remaining member intent is recorded: {:?}", intent.batches);
    let out = twin.commit();
    let ops = out.submit_ops();
    assert_eq!((twin.stage(ids[0]), ops.len()), (TransferStage::Mutating, 1), "the element that waited goes alone when the other leaves");
    assert_eq!(ops[0].origin, single(ids[0]));
}

#[test]
fn xfer_accept_batch_length() {
    let mut twin = Twin::new();
    for keys in [vec![KEY], vec![KEY; 1].into_iter().chain((0..10).map(|_| "Moment:x:upload")).collect::<Vec<_>>()] {
        let items = keys.iter().enumerate().map(|(index, _)| item(&format!("Moment:r{index}:upload"), 1)).collect();
        let reply = twin.reply();
        let out = twin.post(TransferInput::AcceptBatch { joint: Box::new(joint()), epoch: EPOCH, items, reply });
        assert_eq!((Twin::fault(&out, reply), out.writes(), out.all_replies()), (Some(Fault::Invalid), 0, 1), "{} elements", keys.len());
    }
    assert!(twin.state().transfers.is_empty());
}

/// P-XFER-31: a batch gives one mutation with the remaining elements in order, or one single mutation per element in order, and an element that leaves does not touch the files of the others.
#[test]
fn xfer_prop_batch_one_mutation() {
    let (mut whole, ids) = batch(&[KEY, OTHER, THIRD], 2, false);
    let outs: Vec<Out> = ids.iter().map(|id| file_done(&mut whole, *id)).collect();
    assert_eq!(outs.iter().map(|out| out.submit_ops().len()).collect::<Vec<_>>(), vec![0, 0, 1]);
    assert_eq!(variables(outs[2].submit_ops()[0])["items"].as_array().unwrap().iter().map(|item| item["name"].clone()).collect::<Vec<_>>(), vec![json!(KEY), json!(OTHER), json!(THIRD)]);

    let (mut alone, ids) = batch(&[KEY, OTHER, THIRD], 3, false);
    let parts: Vec<u32> = [1, 2].iter().map(|index| alone.t(ids[*index]).confirmed_parts).collect();
    alone.cancel(KEY);
    let out = alone.commit();
    assert_eq!(out.deletes(), 1, "only the copy of the element that left goes");
    assert_eq!([1, 2].iter().map(|index| alone.t(ids[*index]).confirmed_parts).collect::<Vec<_>>(), parts);
    file_done(&mut alone, ids[1]);
    let first = file_done(&mut alone, ids[2]);
    assert_eq!(first.submit_ops().iter().map(|op| op.origin.clone()).collect::<Vec<_>>(), vec![single(ids[1])], "the first remaining element goes first");
    let pending = alone.mutation_outcome(OTHER, OutboxOutcome::Confirmed { revision: 3, result: None, row_id: None });
    assert_eq!((alone.stage(ids[2]), pending.writes()), (TransferStage::PersistingBatchIntent, 2));
    assert!(pending.submit_ops().is_empty());
    assert!(alone.commit().submit_ops().is_empty());
    let next = alone.commit();
    assert_eq!(next.submit_ops().iter().map(|op| op.origin.clone()).collect::<Vec<_>>(), vec![single(ids[2])]);
}

/// P-XFER-32: after an element leaves, the remaining ones get positions `start..` and the size in the row and in the saved variables, below the minimum nothing changes, without `renumber` nothing changes.
#[test]
fn xfer_prop_batch_renumber() {
    let (mut twin, ids) = batch(&[KEY, OTHER, THIRD, FOURTH], 2, true);
    let (_, out) = twin.cancel(OTHER);
    assert_eq!(out.numbers(), vec![("r1".to_string(), vec![("position".to_string(), 1), ("size".to_string(), 3)]), ("r3".to_string(), vec![("position".to_string(), 2), ("size".to_string(), 3)]), ("r4".to_string(), vec![("position".to_string(), 3), ("size".to_string(), 3)])]);
    let saved = out.rows().into_iter().find(|(row, _)| row.key == THIRD).map(|(row, _)| row.body.clone()).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&saved).unwrap()["variables"], json!({"name": THIRD, "position": 2, "size": 3, "signedId": SIGNED_ID_SENTINEL}), "the saved variables follow");
    twin.commit();
    twin.cancel(KEY);
    twin.commit();
    let (_, out) = twin.cancel(THIRD);
    assert!(out.numbers().is_empty(), "one element is left, below the minimum: the numbers stay");
    assert_eq!(twin.t(ids[3]).fields["position"], json!(2));

    let (mut plain, _) = batch(&[KEY, OTHER, THIRD], 2, false);
    let (_, out) = plain.cancel(OTHER);
    assert!(out.numbers().is_empty(), "no renumber declared");
}

#[test]
fn xfer_batch_element_without_a_row_fails_before_the_batch_confirms() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    file_done(&mut twin, ids[1]);
    let members = vec![(ids[0], 1, OutboxOutcome::Confirmed { revision: 9, result: None, row_id: None }), (ids[1], 1, OutboxOutcome::Failed { error: "protocol".into() })];
    twin.post(TransferInput::MutationOutcomes { batch_id: 1, members, intent_removed: true });
    assert_eq!(twin.stage(ids[1]), TransferStage::PersistingFailure, "the element the answer lacks keeps its failure, the confirmation of the batch skips it");
    assert_ne!(twin.stage(ids[0]), TransferStage::PersistingFailure, "the others are confirmed");
}

#[test]
fn xfer_accept_replaces_a_failed_member_of_a_batch() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    twin.step_error(ids[0], false);
    twin.commit();
    assert_eq!(twin.stage(ids[0]), TransferStage::Failed);
    let out = twin.post(TransferInput::Accept { epoch: EPOCH, item: Box::new(item(KEY, 2)), reply: 90 });
    assert!(out.replies(90).is_empty(), "the failed member must not block its key: {:?}", out.replies(90));
    let new = out.outbox.iter().find_map(|input| match input {
        crate::owners::write::outbox::OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(id), .. } if *id != ids[0] => Some(*id),
        _ => None,
    }).expect("the new upload reserves its operation in place of the failed member");
    let out = twin.post(TransferInput::ReplacementReserved { target: ReserveTarget::Transfer(new), result: Ok((8, None)) });
    assert_eq!((out.removed(), out.outcomes_written()), (vec![KEY.to_string()], vec![(ids[0], 1, OutboxOutcome::Discarded)]), "the failed member goes in the batch of the new upload");
    twin.commit();
    assert_eq!((twin.state().open_id(KEY), twin.stage(ids[1])), (Some(new), TransferStage::Uploading), "the other member keeps uploading");
}

#[test]
fn xfer_batch_member_without_a_row_is_discarded_after_the_batch_confirmed() {
    let (mut twin, ids) = batch(&[KEY, OTHER], 2, false);
    file_done(&mut twin, ids[0]);
    file_done(&mut twin, ids[1]);
    let members = vec![(ids[0], 1, OutboxOutcome::Confirmed { revision: 9, result: None, row_id: None }), (ids[1], 1, OutboxOutcome::Failed { error: "protocol".into() })];
    twin.post(TransferInput::MutationOutcomes { batch_id: 1, members, intent_removed: true });
    twin.commit();
    assert_eq!(twin.stage(ids[1]), TransferStage::Failed);
    let (reply, out) = twin.discard(OTHER);
    assert!(out.replies(reply).is_empty(), "the discard answers after its write: {:?}", out.replies(reply));
    let out = twin.commit();
    assert_eq!((out.replies(reply), twin.stage(ids[1])), (vec![TransferAnswer::Ok], TransferStage::Done), "a failed member is no `InFlight` once the batch ended");
}

#[test]
fn xfer_supply_numbers() {
    use crate::owners::write::transfer::{Source, Steps, SuppliedSource};

    fn run(remove_during_copy: bool, supplies_numbers: bool, wrapped: bool) -> (Value, Value, Vec<Value>) {
        let wrap = wrapped.then(|| "input".to_string());
        let nest = |values: Value| if wrapped { json!({"input": values}) } else { values };
        let mut twin = Twin::with_slots(4);
        let items: Vec<BatchItem> = [KEY, OTHER, THIRD].iter().enumerate().map(|(index, key)| {
            let mut element = fielded(key);
            element.source = None;
            element.steps = None;
            element.fields.insert("position".into(), json!(index + 1));
            element.fields.insert("size".into(), json!(3));
            element.mutation.body = json!({"variables": nest(json!({"name": key, "position": index + 1, "size": 3, "signedId": SIGNED_ID_SENTINEL}))}).to_string();
            element
        }).collect();
        let reply = twin.reply();
        twin.post(TransferInput::AcceptBatch { joint: Box::new(rules(2, true)), epoch: EPOCH, items, reply });
        let ids: Vec<TransferId> = [KEY, OTHER, THIRD].iter().map(|key| twin.state().open_id(key).expect("an element")).collect();
        twin.reserve_batch(&ids);
        twin.commit();
        let third = ids[2];
        let mut supplied = json!({"caption": "kept"}).as_object().unwrap().clone();
        if supplies_numbers {
            supplied.insert("position".into(), json!(3));
            supplied.insert("size".into(), json!(3));
        }
        let source = SuppliedSource { source: Source { path: "/source".into(), parts: 1 }, prepare: None, steps: Steps { path: "/upload".into(), body: steps_body() }, values: Default::default(), local: String::new(), variables: supplied, wrap, max_bytes: None };
        let supply = TransferInput::SupplySource { epoch: EPOCH, key: THIRD.into(), source, reply: 9 };
        let mut batches = Vec::new();
        let pending_supply = if remove_during_copy {
            batches.extend(twin.post(supply).rows().into_iter().map(|(row, _)| row.clone()));
            None
        } else {
            Some(supply)
        };
        batches.extend(twin.cancel(KEY).1.rows().into_iter().map(|(row, _)| row.clone()));
        twin.commit();
        if let Some(supply) = pending_supply {
            batches.extend(twin.post(supply).rows().into_iter().map(|(row, _)| row.clone()));
        }
        batches.extend(twin.copy_done(third).rows().into_iter().map(|(row, _)| row.clone()));
        while twin.has_pending() {
            batches.extend(twin.commit().rows().into_iter().map(|(row, _)| row.clone()));
        }
        let saved = batches.iter().rev().find(|row| row.key == THIRD).expect("a saved row");
        let body: Value = serde_json::from_str(&saved.body).unwrap();
        let fields: Value = serde_json::from_str(saved.fields.as_deref().unwrap()).unwrap();
        twin.cancel(OTHER);
        while twin.has_pending() {
            twin.commit();
        }
        let out = file_done(&mut twin, third);
        (body["variables"].clone(), fields, out.submit_ops().iter().map(|op| variables(op)).collect())
    }

    for wrapped in [false, true] {
        for (remove_during_copy, supplies_numbers) in [(true, false), (true, true), (false, false)] {
            let (body, fields, submitted) = run(remove_during_copy, supplies_numbers, wrapped);
            let nest = |values: Value| if wrapped { json!({"input": values}) } else { values };
            let expected = nest(json!({"name": THIRD, "position": 2, "size": 2, "signedId": SIGNED_ID_SENTINEL, "caption": "kept"}));
            let sent = nest(json!({"name": THIRD, "position": 2, "size": 2, "signedId": "signed", "caption": "kept"}));
            assert_eq!(
                (body, fields, submitted),
                (expected, json!({"name": THIRD, "position": 2, "size": 2, "signedId": SIGNED_ID_SENTINEL, "caption": "kept"}), vec![sent]),
                "removed during the copy: {remove_during_copy}, supplies numbers: {supplies_numbers}, wrapped: {wrapped}"
            );
        }
    }
}

fn stays_covered(active: &mut std::collections::BTreeSet<TransferId>, out: &Out) -> bool {
    out.rounds.iter().fold(true, |covered, input| match input {
        RoundsInput::Needed { ids, .. } => {
            active.extend(ids.iter().copied());
            covered
        }
        RoundsInput::Idle { transfer_id, .. } => {
            active.remove(transfer_id);
            covered && !active.is_empty()
        }
        _ => covered,
    })
}

/// Feeds the round inputs of `outs` into `active`: true when the round never ends and then holds every member.
fn covers(active: &mut std::collections::BTreeSet<TransferId>, outs: &[Out], members: &[TransferId]) -> bool {
    outs.iter().fold(true, |covered, out| stays_covered(active, out) && covered) && members.iter().all(|id| active.contains(id))
}

fn submits(outs: &[Out]) -> usize { outs.iter().map(|out| out.submit_ops().len()).sum() }
