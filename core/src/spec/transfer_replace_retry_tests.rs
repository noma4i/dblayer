//! Owner-level tests of the owner `Transfer`: the refusal of the accept batch of a replacement (D-344) and the retry of a refused removal write (D-345).

use super::transfer_harness::*;
use crate::owners::contract::RejectReason;
use crate::owners::store::{EffectRow, IntentEffects};
use crate::owners::write::outbox::{Fault, OutboxInput, OutboxOutcome, ReserveTarget};
use crate::owners::write::transfer::{TransferAnswer, TransferId, TransferInput, TransferStage};

const KEY: &str = "Message:m1:send";
const OTHER: &str = "Message:m2:send";
const THIRD: &str = "Message:m3:send";
const OP_ID: u64 = 7;

fn accept_with_effects(key: &str, reply: u64) -> TransferInput {
    let mut element = item(key, 2);
    element.mutation.effects = IntentEffects { rows: vec![EffectRow { model: "Message".into(), row_id: "m1".into(), values: "{\"text\":\"x\"}".into() }], ..Default::default() };
    TransferInput::Accept { epoch: EPOCH, item: Box::new(element), reply }
}


/// A `Failed` transfer under `KEY` with its optimistic row, and the replacing `upload` after the reservation: the accept batch of the replacement is in the Store.
fn replacing() -> (Twin, TransferId, TransferId, Out) {
    let mut twin = Twin::new();
    let reply = twin.reply();
    twin.post(accept_with_effects(KEY, reply));
    let old = twin.state().open_id(KEY).expect("a reserving transfer");
    twin.post(TransferInput::OpReserved { target: ReserveTarget::Transfer(old), result: Ok(OP_ID) });
    twin.commit();
    twin.copy_done(old);
    twin.commit();
    twin.commit();
    twin.step_error(old, false);
    twin.commit();
    assert_eq!(twin.stage(old), TransferStage::Failed);
    let out = twin.post(accept_with_effects(KEY, 90));
    let new = out.outbox.iter().find_map(|input| match input {
        OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(id), .. } if *id != old => Some(*id),
        _ => None,
    }).expect("the replacement reserves its operation");
    let accept = twin.post(TransferInput::ReplacementReserved { target: ReserveTarget::Transfer(new), result: Ok((8, None)) });
    assert_eq!((accept.writes(), accept.removed(), accept.rolled_back()), (1, vec![KEY.to_string()], vec![OP_ID]));
    (twin, old, new, accept)
}

fn finished_replacement(out: &Out, committed: bool) -> usize { out.outbox.iter().filter(|input| matches!(input, OutboxInput::FinishReplacement { committed: found, .. } if *found == committed)).count() }

#[test]
fn xfer_initial_direct_admission_keeps_the_next_start_and_cancel_in_order() {
    use crate::owners::write::transfer::CancelTarget;
    const TYPE_KEY: &str = "Message:singleton:send";
    let projected = || CancelTarget::Singleton { singleton: TYPE_KEY.into(), row: KEY.into() };
    for rejected in [None, Some(RejectReason::Storage("locked".into())), Some(RejectReason::NoSession)] {
        let mut twin = Twin::new();
        let first = twin.reply();
        twin.post(TransferInput::AcceptDirect { epoch: EPOCH, item: Box::new(item(KEY, 1)), target: projected(), reply: first });
        let old = twin.state().open_id(KEY).unwrap();
        let second = twin.reply();
        let held = twin.post(TransferInput::AcceptDirect { epoch: EPOCH, item: Box::new(item(TYPE_KEY, 1)), target: projected(), reply: second });
        assert!(held.outbox.is_empty() && held.replies(second).is_empty(), "{held:?}");
        let cancel = twin.reply();
        assert!(twin.post(TransferInput::Cancel { key: projected(), reply: cancel }).replies(cancel).is_empty());
        twin.post(TransferInput::OpReserved { target: ReserveTarget::Transfer(old), result: Ok(OP_ID) });
        let first_settled = match &rejected { Some(reason) => twin.reject(reason.clone()), None => twin.commit() };
        if rejected == Some(RejectReason::NoSession) {
            for caller in [first, second, cancel] {
                assert_eq!(Twin::fault(&first_settled, caller), Some(Fault::Ended(crate::ffi::EndCause::SessionEnded)), "{first_settled:?}");
            }
            assert!(!first_settled.outbox.iter().any(|input| matches!(input, OutboxInput::ReserveOp { .. } | OutboxInput::ReserveReplacement { .. })));
            continue;
        }
        assert!(first_settled.replies(cancel).is_empty(), "{first_settled:?}");
        let new = twin.state().open_id(TYPE_KEY).unwrap();
        if rejected.is_none() {
            assert!(first_settled.outbox.iter().any(|input| matches!(input, OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(id), .. } if *id == new)));
            twin.post(TransferInput::ReplacementReserved { target: ReserveTarget::Transfer(new), result: Ok((8, None)) });
        } else {
            assert!(first_settled.outbox.iter().any(|input| matches!(input, OutboxInput::ReserveOp { target: ReserveTarget::Transfer(id), .. } if *id == new)));
            twin.post(TransferInput::OpReserved { target: ReserveTarget::Transfer(new), result: Ok(8) });
        }
        assert_eq!(twin.commit().removed(), vec![TYPE_KEY.to_string()]);
        assert_eq!(twin.commit().replies(cancel), vec![TransferAnswer::Cancelled(true)]);
    }
}

#[test]
fn xfer_initial_direct_admission_returns_cancel_to_the_restored_cross_key_transfer() {
    use crate::owners::write::transfer::CancelTarget;
    const TYPE_KEY: &str = "Message:singleton:send";
    let projected = || CancelTarget::Singleton { singleton: TYPE_KEY.into(), row: KEY.into() };
    for (old, new) in [(KEY, TYPE_KEY), (TYPE_KEY, KEY)] {
        for store_reject in [false, true] {
            let mut twin = Twin::offline();
            twin.accepted(old, 1);
            let reply = twin.reply();
            let reserving = twin.post(TransferInput::AcceptDirect {
                epoch: EPOCH, item: Box::new(item(new, 1)), target: projected(), reply,
            });
            let [OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(id), .. }] = reserving.outbox.as_slice() else { panic!("{reserving:?}") };
            let target = ReserveTarget::Transfer(*id);
            let cancel = twin.reply();
            assert!(twin.post(TransferInput::Cancel { key: projected(), reply: cancel }).replies(cancel).is_empty());
            let refused = if store_reject {
                twin.post(TransferInput::ReplacementReserved { target, result: Ok((8, None)) });
                twin.reject(RejectReason::Storage("locked".into()))
            } else {
                twin.post(TransferInput::ReplacementReserved { target, result: Err(Fault::InFlight) })
            };
            assert!(Twin::fault(&refused, reply).is_some(), "{refused:?}");
            assert!(refused.replies(cancel).is_empty(), "{refused:?}");
            assert_eq!(refused.removed(), vec![old.to_string()]);
            assert_eq!(twin.commit().replies(cancel), vec![TransferAnswer::Cancelled(true)]);
        }
    }
}

#[test]
fn xfer_direct_admission_during_completion_orders_the_final_intent() {
    use crate::owners::write::transfer::CancelTarget;
    for replace in [false, true] {
        let mut twin = Twin::new();
        let old = twin.uploading(KEY, 1);
        twin.step_ok(old, 1, Some("file"));
        twin.commit();
        twin.commit();
        assert_eq!(twin.stage(old), TransferStage::Completing);
        twin.completed(old);
        let reply = twin.reply();
        let queued = twin.post(TransferInput::AcceptDirect {
            epoch: EPOCH, item: Box::new(item(KEY, 1)), target: CancelTarget::Exact(KEY.into()), reply,
        });
        assert!(queued.outbox.is_empty() && queued.replies(reply).is_empty(), "{queued:?}");

        let ready = twin.commit();
        assert_eq!(ready.submits(), 0, "{ready:?}");
        let target = ready.outbox.iter().find_map(|input| match input {
            OutboxInput::ReserveReplacement { target, .. } => Some(*target),
            _ => None,
        }).expect("the stored unsent intent uses the local replacement");
        let result = if replace { Ok((8, None)) } else { Err(Fault::InFlight) };
        let decision = twin.post(TransferInput::ReplacementReserved { target, result });
        if replace {
            assert_eq!(decision.submits(), 0);
            assert_eq!(twin.commit().submits(), 0);
        } else {
            assert_eq!(Twin::fault(&decision, reply), Some(Fault::InFlight));
            assert_eq!(decision.submits(), 1, "{decision:?}");
        }
    }
}

#[test]
fn xfer_preparation_replacement_settles_the_old_copy_at_the_store_boundary() {
    use crate::owners::write::transfer::{CancelTarget, TransferEffect};
    for rejection in [None, Some(RejectReason::Storage("locked".into())), Some(RejectReason::NoSession)] {
        let mut twin = Twin::new();
        let (old, old_reply, _) = twin.accepting(KEY, 1);
        twin.commit();
        let reply = twin.reply();
        let reserving = twin.post(TransferInput::AcceptDirect {
            epoch: EPOCH, item: Box::new(item(KEY, 1)), target: CancelTarget::Exact(KEY.into()), reply,
        });
        let [OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(new), .. }] = reserving.outbox.as_slice() else { panic!("{reserving:?}") };
        twin.post(TransferInput::ReplacementReserved { target: ReserveTarget::Transfer(*new), result: Ok((8, None)) });
        let finished = twin.copy_done(old);
        assert!(finished.batches.is_empty() && finished.replies(old_reply).is_empty());

        let settled = match &rejection { Some(reason) => twin.reject(reason.clone()), None => twin.commit() };
        let stopped = settled.runs.iter().filter(|effect| matches!(effect, TransferEffect::CopyCancel { transfer_id } if *transfer_id == old)).count();
        match rejection {
            None => {
                assert_eq!(stopped, 1);
                assert_eq!(Twin::fault(&settled, old_reply), Some(Fault::Ended(crate::ffi::EndCause::Discarded)));
            }
            Some(RejectReason::Storage(_)) => {
                assert_eq!(stopped, 0);
                assert_eq!(twin.stage(old), TransferStage::PersistingCopy);
                assert!(matches!(Twin::fault(&settled, reply), Some(Fault::Rejected(RejectReason::Storage(_)))));
                assert!(matches!(twin.commit().replies(old_reply).as_slice(), [TransferAnswer::Receipt(_)]));
            }
            Some(RejectReason::NoSession) => {
                assert_eq!(stopped, 1);
                assert_eq!(Twin::fault(&settled, old_reply), Some(Fault::Ended(crate::ffi::EndCause::SessionEnded)));
                assert_eq!(Twin::fault(&settled, reply), Some(Fault::Ended(crate::ffi::EndCause::SessionEnded)));
                assert_eq!(twin.stage(old), TransferStage::Done);
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn xfer_preparation_replacement_replays_a_held_prepared_result_on_rollback() {
    use crate::owners::write::transfer::{CancelTarget, TransferEffect};
    let mut twin = Twin::new();
    let mut preparing = item(KEY, 1);
    preparing.prepare = Some(vec![1]);
    let old_reply = twin.reply();
    twin.post(TransferInput::Accept { epoch: EPOCH, item: Box::new(preparing), reply: old_reply });
    let old = twin.state().open_id(KEY).unwrap();
    twin.post(TransferInput::OpReserved { target: ReserveTarget::Transfer(old), result: Ok(OP_ID) });
    twin.commit();
    twin.copy_done(old);
    twin.commit();
    twin.post(TransferInput::PrepareSlotFreed);
    let attempt = twin.attempt(old);
    let reply = twin.reply();
    let reserving = twin.post(TransferInput::AcceptDirect {
        epoch: EPOCH, item: Box::new(item(KEY, 1)), target: CancelTarget::Exact(KEY.into()), reply,
    });
    let [OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(new), .. }] = reserving.outbox.as_slice() else { panic!("{reserving:?}") };
    twin.post(TransferInput::ReplacementReserved { target: ReserveTarget::Transfer(*new), result: Ok((8, None)) });
    let received = twin.post(TransferInput::Prepared {
        transfer_id: old, attempt_id: attempt, outcome: crate::ffi::PrepareOutcome::Done { name: None, mime: None },
    });
    assert!(received.runs.is_empty() && received.batches.is_empty(), "{received:?}");
    let rolled_back = twin.reject(RejectReason::Storage("locked".into()));
    assert!(matches!(Twin::fault(&rolled_back, reply), Some(Fault::Rejected(RejectReason::Storage(_)))));
    assert_eq!(rolled_back.runs.iter().filter(|effect| matches!(effect, TransferEffect::Measure { transfer_id, attempt_id } if (*transfer_id, *attempt_id) == (old, attempt))).count(), 1);
}

#[test]
fn xfer_replace_rejected_invalid_keeps_failed() {
    let (mut twin, old, _, _) = replacing();
    let error = twin.t(old).error.clone().expect("the failure has a cause");
    let out = twin.reject(RejectReason::Invalid("bad row".into()));
    assert_eq!(Twin::fault(&out, 90), Some(Fault::Rejected(RejectReason::Invalid("bad row".into()))));
    assert_eq!(finished_replacement(&out, false), 1);
    assert_eq!(twin.stage(old), TransferStage::Failed);
    let (reply, outcome) = twin.outcome(old, 1);
    assert!(matches!(outcome.replies(reply).as_slice(), [TransferAnswer::Outcome(OutboxOutcome::Failed { error: found }, _)] if *found == error));
    let (reply, retried) = twin.retry(KEY, None);
    assert_ne!(Twin::fault(&retried, reply), Some(Fault::InFlight), "the previous failed transfer takes `retry` again");
}

#[test]
fn xfer_replace_rejected_ended() {
    for (reason, cause, fault) in [(RejectReason::NoSession, crate::ffi::EndCause::SessionEnded, Fault::Ended(crate::ffi::EndCause::SessionEnded)), (RejectReason::Closed, crate::ffi::EndCause::Closed, Fault::Ended(crate::ffi::EndCause::Closed))] {
        let (mut twin, old, _, _) = replacing();
        let out = twin.reject(reason.clone());
        assert_eq!(Twin::fault(&out, 90), Some(fault), "{reason:?}: the call ends with the cause");
        assert_eq!(finished_replacement(&out, false), 1, "{reason:?}");
        assert_eq!(twin.stage(old), TransferStage::Done, "{reason:?}");
        let (reply, outcome) = twin.outcome(old, 1);
        assert_eq!(outcome.replies(reply), vec![TransferAnswer::Outcome(OutboxOutcome::Ended(cause), None)], "{reason:?}: the wait of the previous transfer ends with the cause");
    }
}

/// A batch of `keys` after the acceptance write: the files are in the network.
fn uploading_group(keys: &[&str]) -> (Twin, Vec<TransferId>) {
    let mut twin = Twin::with_slots(4);
    let ids = twin.accepted_items(keys.iter().map(|key| item(key, 1)).collect(), joint());
    for _ in &ids {
        assert_eq!(twin.commit().steps().len(), 1);
    }
    (twin, ids)
}

#[test]
fn xfer_group_storage_retry_same_batch() {
    let (mut twin, ids) = uploading_group(&[KEY, OTHER]);
    let (_, first) = twin.cancel(KEY);
    let (_, second) = twin.cancel(OTHER);
    assert_eq!((first.removed(), second.removed()), (vec![KEY.to_string()], vec![OTHER.to_string()]));
    let refused = twin.reject(storage());
    assert_eq!(refused.timers, 1);
    let tick = twin.tick_retry(ids[0]);
    assert_eq!((tick.batches.len(), tick.removed()), (1, vec![KEY.to_string()]), "the retry writes the refused batch, not the elements that wait in `Removing` now");
    let committed = [twin.commit(), twin.commit()];
    let other_writes = [&second, &tick, &committed[0], &committed[1]].iter().flat_map(|out| out.removed()).filter(|key| key == OTHER).count();
    assert_eq!(other_writes, 1, "the element of the batch in flight is written once");
}

#[test]
fn xfer_group_storage_one_timer() {
    let mut twin = Twin::with_slots(4);
    let reply = twin.reply();
    let items = [KEY, OTHER, THIRD].iter().map(|key| item(key, 1)).collect();
    twin.post(TransferInput::AcceptBatch { joint: Box::new(joint()), epoch: EPOCH, items, reply });
    let ids: Vec<TransferId> = [KEY, OTHER, THIRD].iter().map(|key| twin.state().open_id(key).expect("an element")).collect();
    twin.reserve_batch(&ids);
    twin.commit();
    let first = twin.copy_failed(ids[0]);
    assert_eq!((first.batches.len(), first.removed().len()), (1, 3), "the whole batch goes in one write");
    let refused = twin.reject(storage());
    assert_eq!(refused.timers, 1, "one timer for the batch");
    let tick = twin.tick_retry(ids[0]);
    assert_eq!(tick.batches.len(), 1);
    assert_eq!(tick.batches[0].ops, first.batches[0].ops, "the same operations");
}

#[test]
fn xfer_removing_confirmed_epoch_ended() {
    let mut twin = Twin::new();
    let id = twin.mutating(KEY);
    let (waiter, pending) = twin.outcome(id, 1);
    let confirmed = OutboxOutcome::Confirmed { revision: 7, result: None, row_id: None };
    let mut outs = vec![pending, twin.mutation_outcome(KEY, confirmed.clone())];
    outs.push(twin.reject(storage()));
    assert_eq!(twin.stage(id), TransferStage::Removing);
    outs.push(twin.end_epoch());
    let answers: Vec<TransferAnswer> = outs.iter().flat_map(|out| out.replies(waiter)).collect();
    assert_eq!(answers, vec![TransferAnswer::Outcome(confirmed.clone(), None)], "the outcome of the server stays after the end of the epoch");
}

#[test]
fn xfer_removing_invalid_group_continues() {
    let mut twin = Twin::with_slots(4);
    let ids = twin.accepted_items(vec![item(KEY, 1), item(OTHER, 1), item(THIRD, 1)], crate::owners::write::transfer_types::Joint { minimum: 3, ..joint() });
    for _ in &ids {
        assert_eq!(twin.commit().steps().len(), 1);
    }
    for id in &ids[..2] {
        twin.step_ok(*id, 1, None);
        twin.commit();
        twin.commit();
        twin.completed(*id);
        twin.commit();
    }
    twin.cancel(THIRD);
    twin.commit();
    twin.commit();
    assert_eq!(twin.stage(ids[0]), TransferStage::Mutating, "the group went on as singles");
    twin.mutation_outcome(KEY, OutboxOutcome::Confirmed { revision: 7, result: None, row_id: None });
    assert_eq!(twin.stage(ids[0]), TransferStage::Removing);
    twin.reject(RejectReason::Invalid("bad row".into()));
    assert_eq!(twin.stage(ids[0]), TransferStage::Done);
    assert_eq!(twin.stage(ids[1]), TransferStage::PersistingBatchIntent);
}

#[test]
fn xfer_batch_member_cancel_invalid_returns_the_member() {
    let (mut twin, ids) = uploading_group(&[KEY, OTHER, THIRD]);
    for id in &ids[..2] {
        twin.step_ok(*id, 1, None);
        twin.commit();
        twin.commit();
        twin.completed(*id);
        twin.commit();
    }
    let (reply, cancel) = twin.cancel(KEY);
    assert_eq!(cancel.removed(), vec![KEY.to_string()]);
    let out = twin.reject(RejectReason::Invalid("bad row".into()));
    assert_eq!(Twin::fault(&out, reply), Some(Fault::Rejected(RejectReason::Invalid("bad row".into()))));
    assert_eq!(twin.stage(ids[0]), TransferStage::BatchReady, "the member is back in its stage");
    assert_eq!(twin.stage(ids[1]), TransferStage::BatchReady, "the batch waits");
}

#[test]
fn xfer_direct_replacement_owns_the_previous_file_retry_until_store_decides() {
    use crate::owners::write::transfer::{CancelTarget, TransferTick};
    for commit in [false, true] {
        let mut twin = Twin::new();
        let old = twin.uploading(KEY, 3);
        let retry = twin.step_error(old, true).schedules.into_iter().find_map(|(_, input)| match input {
            TransferInput::Tick { kind: TransferTick::Retry { transfer_id, .. } } if transfer_id == old => Some(input),
            _ => None,
        }).expect("the transient file failure schedules another attempt");
        let reply = twin.reply();
        let reserved = twin.post(TransferInput::AcceptDirect {
            epoch: EPOCH, item: Box::new(item(KEY, 1)), target: CancelTarget::Exact(KEY.into()), reply,
        });
        let [OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(new), .. }] = reserved.outbox.as_slice() else { panic!("{reserved:?}") };
        let target = ReserveTarget::Transfer(*new);
        let request = crate::owners::write::wire::step_request_id(old, twin.t(old).cycle_id, crate::owners::write::upload::UploadStage::Create, 1);
        let writing = twin.post(TransferInput::ReplacementReserved { target, result: Ok((8, None)) });
        assert!(reserved.releases().is_empty() && writing.releases().is_empty());
        let held = twin.post(retry);
        assert!(held.steps().is_empty() && held.batches.is_empty(), "no retry before the Store decision");
        if commit {
            let accepted = twin.commit();
            assert_eq!(accepted.releases(), vec![request]);
            assert!(accepted.steps().is_empty());
        } else {
            let rolled_back = twin.reject(RejectReason::Storage("locked".into()));
            assert!(matches!(Twin::fault(&rolled_back, reply), Some(Fault::Rejected(RejectReason::Storage(_)))));
            assert!(rolled_back.releases().is_empty());
            assert_eq!(twin.commit().steps().len(), 1, "the original retry starts after restoration");
        }
    }
}

#[test]
fn xfer_direct_replacement_waits_for_the_minted_id_write() {
    use crate::owners::write::transfer::{CancelTarget, TransferTick};
    use crate::owners::write::upload::UploadStage;
    use crate::owners::write::{upload_codec::StepsBody, wire::step_request_id};

    for rejection in [None, Some(RejectReason::Storage("locked".into())), Some(RejectReason::Invalid("old row".into()))] {
        let mut twin = Twin::new();
        let old_reply = twin.reply();
        let mut original = item(KEY, 3);
        original.steps = Some(StepsBody {
            multipart: true, name: "file.mp4".into(), mime: "video/mp4".into(),
            signed_variable: "signedId".into(), item: "id".into(),
        }.steps());
        twin.post(TransferInput::Accept { epoch: EPOCH, item: Box::new(original), reply: old_reply });
        let old = twin.state().open_id(KEY).unwrap();
        twin.post(TransferInput::OpReserved { target: ReserveTarget::Transfer(old), result: Ok(OP_ID) });
        twin.commit();
        twin.copy_done(old);
        twin.commit();
        twin.commit();
        let upload_id = crate::owners::write::upload_codec::multipart_id("blob-key", "blob-id");
        let request_id = step_request_id(old, twin.t(old).cycle_id, UploadStage::Init, 1);
        let attempt_id = twin.attempt(old);
        let writing = twin.post(TransferInput::UploadMinted {
            transfer_id: old, attempt_id, request_id, upload_id: upload_id.clone(), key: KEY.into(),
        });
        assert_eq!(writing.writes(), 1);

        let reply = twin.reply();
        let direct = twin.post(TransferInput::AcceptDirect {
            epoch: EPOCH, item: Box::new(item(KEY, 1)), target: CancelTarget::Exact(KEY.into()), reply,
        });
        assert!(direct.outbox.is_empty() && direct.replies(reply).is_empty(), "{direct:?}");
        if let Some(reason) = rejection {
            let rejected = twin.reject(reason.clone());
            assert!(rejected.outbox.is_empty() && rejected.replies(reply).is_empty(), "{rejected:?}");
            if matches!(reason, RejectReason::Storage(_)) {
                let retry = rejected.schedules.into_iter().find_map(|(_, input)| match input {
                    TransferInput::Tick { kind: TransferTick::Minted { .. } } => Some(input),
                    _ => None,
                }).expect("the ID write retries");
                let retrying = twin.post(retry);
                assert_eq!(retrying.writes(), 1);
                assert!(retrying.outbox.is_empty() && retrying.replies(reply).is_empty());
            }
        }

        let durable = twin.commit();
        assert!(durable.orphan_aborts().is_empty(), "the previous upload still owns its ID");
        let [OutboxInput::ReserveReplacement { target, .. }] = durable.outbox.as_slice() else { panic!("{durable:?}") };
        let replacement = twin.post(TransferInput::ReplacementReserved { target: *target, result: Ok((8, None)) });
        assert_eq!(replacement.orphans_written(), vec![(upload_id.clone(), KEY.to_string())]);
        assert!(replacement.orphan_aborts().is_empty());
        assert_eq!(twin.commit().orphan_aborts(), vec![upload_id]);
    }
}
