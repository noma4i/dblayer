//! Owner-level tests of the owner `Transfer`: the saved step of a transfer that will not replay it goes back to Session.

use super::transfer_harness::*;
use crate::owners::write::transfer::{StoredTransfer, TransferInput, TransferStage};

const KEY: &str = "Moment:r1:upload";
const STEP: u64 = 7;

fn saved(attempts: u32) -> StoredTransfer {
    let mut found = stored(1, KEY, 2);
    found.attempts = attempts;
    found.pending_step = Some(STEP);
    found
}

fn opened(found: StoredTransfer, online: bool) -> (Twin, Out) {
    let (mut twin, opening) = Twin::opened(vec![found], Default::default());
    twin.online(online);
    let ready = twin.post(TransferInput::RestoreReady { epoch: EPOCH });
    (twin, Out { runs: [opening.runs, ready.runs].concat(), batches: [opening.batches, ready.batches].concat(), shown: [opening.shown, ready.shown].concat(), ..Default::default() })
}

fn all(outs: &[&Out]) -> Vec<u64> { outs.iter().flat_map(|out| out.releases()).collect() }

#[test]
fn xfer_release_pending_step() {
    let (mut twin, ready) = opened(saved(50), true);
    assert_eq!(ready.kinds(), vec![crate::owners::store::UploadKind::Failed], "exhausted attempts: the restore writes Failed before anything else");
    let written = twin.commit();
    assert_eq!((twin.stage(1), all(&[&ready, &written])), (TransferStage::Failed, vec![STEP]), "exhausted attempts: one Release of the saved step");

    for discard in [false, true] {
        let (mut twin, ready) = opened(saved(0), false);
        let (_, out) = if discard { twin.discard(KEY) } else { twin.cancel(KEY) };
        let removed = twin.commit();
        let ended = twin.end_epoch();
        assert_eq!(all(&[&ready, &out, &removed, &ended]), vec![STEP], "removed by discard {discard}: one Release, none at the end of the epoch");
    }

    let (mut twin, ready) = opened(saved(0), false);
    let ended = twin.end_epoch();
    assert_eq!((twin.stage(1), all(&[&ready, &ended])), (TransferStage::Done, vec![STEP]), "Done by EpochEnded");

    let (mut twin, ready) = opened(saved(0), true);
    assert_eq!((ready.steps().len(), twin.stage(1), all(&[&ready])), (0, TransferStage::Ready, Vec::<u64>::new()), "online, the transfer starts no step of its own and releases nothing while Session owns the saved pair (D-246)");
    let answered = twin.post(TransferInput::StepAnswer { request_id: STEP, outcome: crate::owners::session::AuthorOutcome::Dropped });
    assert_eq!((answered.steps().len(), twin.stage(1)), (0, TransferStage::PersistingAttempt), "a dropped held pair clears pending_step and writes a plain attempt first (D-269)");
    let started = twin.commit();
    assert_eq!((started.steps().len(), twin.stage(1)), (1, TransferStage::Uploading), "the committed attempt sends one step of its own");
    let failed = twin.step_error(1, false);
    let (_, discarded) = twin.discard(KEY);
    assert_eq!(all(&[&ready, &answered, &started, &failed, &discarded]), Vec::<u64>::new(), "a replayed and answered step releases nothing");
}

#[test]
fn xfer_replaces_an_active_file_step_and_releases_only_after_commit() {
    use crate::owners::contract::RejectReason;
    use crate::owners::write::outbox::{OutboxInput, ReserveTarget};
    use crate::owners::write::transfer::{CancelTarget, TransferEffect};
    use crate::owners::write::{upload::UploadStage, wire::step_request_id};

    for durable in [false, true] {
        let mut twin = Twin::new();
        let old = twin.uploading(KEY, 1);
        let attempt = twin.attempt(old);
        let request_id = step_request_id(old, twin.t(old).cycle_id, UploadStage::Create, 1);
        let reply = twin.reply();
        let accepted = twin.post(TransferInput::AcceptDirect {
            epoch: EPOCH, item: Box::new(item(KEY, 1)), target: CancelTarget::Exact(KEY.into()), reply,
        });
        let [OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(new), .. }] = accepted.outbox.as_slice() else { panic!("{accepted:?}") };
        assert!(accepted.runs.iter().any(|effect| matches!(effect, TransferEffect::CancelStep { transfer_id } if *transfer_id == old)));
        assert!(accepted.releases().is_empty() && accepted.shown.is_empty());
        let reserved = twin.post(TransferInput::ReplacementReserved { target: ReserveTarget::Transfer(*new), result: Ok((*new, None)) });
        assert!(reserved.releases().is_empty());
        assert!(twin.post(TransferInput::StepOk { transfer_id: old, attempt_id: attempt, part: Some(1), upload_id: None, etag: None }).batches.is_empty());
        if durable {
            assert_eq!(twin.commit().releases(), vec![request_id]);
        } else {
            assert!(twin.reject(RejectReason::Storage("locked".into())).releases().is_empty());
            let resumed = twin.commit();
            assert!(matches!(resumed.steps().as_slice(), [(Some(1), restarted)] if *restarted != attempt));
        }
    }
}

#[derive(Clone, Debug)]
enum Setup { RestoreReady, Online, Interest }

/// P-XFER-45 (xfer_prop_held_step_released): in every order of {Restored, RestoreReady, Online, Interest+} a restored held pair is driven by Session alone: Transfer sends no step of its own and no Release until `StepAnswer`, which then lands exactly one physical request (D-246).
#[test]
fn xfer_prop_held_step_released() {
    use crate::owners::session::AuthorOutcome;
    for order in crate::test_wait::permutations(&[Setup::RestoreReady, Setup::Online, Setup::Interest]) {
        let (mut twin, opening) = Twin::opened(vec![saved(0)], Default::default());
        let mut outs = vec![opening];
        for step in &order {
            outs.push(match step {
                Setup::RestoreReady => twin.post(TransferInput::RestoreReady { epoch: EPOCH }),
                Setup::Online => twin.online(true),
                Setup::Interest => twin.post(TransferInput::StatusInterestPlus { key: KEY.into(), stream_id: 5, generation: 0 }),
            });
        }
        let refs: Vec<&Out> = outs.iter().collect();
        let steps: usize = refs.iter().map(|out| out.steps().len()).sum();
        assert_eq!((steps, all(&refs)), (0, Vec::<u64>::new()), "held pair: no step of its own and no Release before the answer, order {order:?}");
        assert_eq!(twin.stage(1), TransferStage::Ready, "the restored transfer waits for the pair, order {order:?}");
        let answered = twin.post(TransferInput::StepAnswer { request_id: STEP, outcome: AuthorOutcome::Dropped });
        assert_eq!((answered.steps().len(), twin.stage(1)), (0, TransferStage::PersistingAttempt), "StepAnswer clears the pair and writes a plain attempt first, order {order:?}");
        let started = twin.commit();
        assert_eq!((started.steps().len(), twin.stage(1)), (1, TransferStage::Uploading), "exactly one physical request for the pair, order {order:?}");
        assert!(all(&[&answered, &started]).is_empty(), "the answered pair is not released, order {order:?}");
    }
}

#[test]
fn xfer_prop_held_step_answer_before_declaration() {
    use crate::owners::session::AuthorOutcome;
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Event { Answer, Register }
    for order in crate::test_wait::permutations(&[Event::Answer, Event::Register]) {
        let mut twin = Twin::bare(1);
        twin.post(TransferInput::Restored { uploads: vec![saved(0)], outcomes: Default::default(), orphans: Vec::new(), batches: Default::default(), held_orphan: None });
        twin.post(TransferInput::RestoreReady { epoch: EPOCH });
        twin.online(true);
        for event in &order {
            match event {
                Event::Answer => twin.post(TransferInput::StepAnswer { request_id: STEP, outcome: AuthorOutcome::Dropped }),
                Event::Register => twin.post(TransferInput::RegisterOperations { declarations: vec![("Moment".into(), "upload".into())], complete: false }),
            };
        }
        assert_eq!(twin.stage(1), TransferStage::PersistingAttempt, "{order:?}: the answered pair lets the declared transfer write its attempt");
    }
}

#[test]
fn xfer_direct_replacement_keeps_the_restored_file_request_until_commit() {
    use crate::owners::contract::RejectReason;
    use crate::owners::write::outbox::{OutboxInput, ReserveTarget};
    use crate::owners::write::transfer::CancelTarget;
    use crate::owners::write::{upload::UploadStage, wire::step_request_id};

    for commit in [false, true] {
        let mut old = saved(1);
        let request_id = step_request_id(old.transfer_id, old.cycle_id, UploadStage::Create, 1);
        old.pending_step = Some(request_id);
        let (mut twin, opened) = opened(old, true);
        assert!(opened.steps().is_empty());
        let reply = twin.reply();
        let reserving = twin.post(TransferInput::AcceptDirect {
            epoch: EPOCH, item: Box::new(item(KEY, 1)), target: CancelTarget::Exact(KEY.into()), reply,
        });
        let [OutboxInput::ReserveReplacement { target: ReserveTarget::Transfer(new), .. }] = reserving.outbox.as_slice() else { panic!("{reserving:?}") };
        let reserved = twin.post(TransferInput::ReplacementReserved { target: ReserveTarget::Transfer(*new), result: Ok((*new, None)) });
        use crate::owners::session::{AuthorOutcome, SessionError};
        let outcome = if commit {
            AuthorOutcome::Error {
                class: crate::owners::contract::ErrorClass::Permanent,
                error: SessionError::Http { status: 422 },
                pending_retained: false,
            }
        } else {
            AuthorOutcome::Dropped
        };
        let answered = twin.post(TransferInput::StepAnswer { request_id, outcome });
        assert!(all(&[&reserving, &reserved, &answered]).is_empty());
        assert!(answered.steps().is_empty() && answered.batches.is_empty());
        if commit {
            let accepted = twin.commit();
            assert_eq!(accepted.releases(), vec![request_id]);
            assert!(accepted.batches.iter().flat_map(|batch| &batch.ops).any(|op| {
                *op == crate::owners::store::StoreOp::RemoveAnswer { request_id }
            }), "the terminal answer is retired only after the replacement commits");
            assert!(accepted.orphans_written().is_empty());
        } else {
            let rolled_back = twin.reject(RejectReason::Storage("locked".into()));
            assert!(rolled_back.releases().is_empty());
            assert_eq!(twin.commit().steps().len(), 1, "the old request owns the answer and resumes after rejection");
        }
    }
}

#[test]
fn removed_create_releases_exactly_the_sent_request() {
    use crate::owners::write::{upload::UploadStage, wire::step_request_id};
    for backoff in [false, true] {
        for offline in [true, false] {
            for discard in [true, false] {
                let mut twin = Twin::new();
                let id = twin.uploading(KEY, 1);
                let create = step_request_id(id, twin.t(id).cycle_id, UploadStage::Create, 1);
                if backoff { twin.step_error(id, true); }
                if offline { twin.online(false); }
                let (_, out) = if discard { twin.discard(KEY) } else { twin.cancel(KEY) };
                let removed = twin.commit();
                let ended = twin.end_epoch();
                assert_eq!(all(&[&out, &removed, &ended]), vec![create], "backoff={backoff} offline={offline} discard={discard}");
            }
        }
    }
}

#[test]
fn undeclared_upload_releases_only_the_saved_request_once() {
    use crate::owners::write::{upload::UploadStage, wire::step_request_id};
    let mut outcomes = Vec::new();
    for registered in [false, true] {
        for pending in [true, false] {
            let mut row = stored(1, KEY, 1);
            row.attempts = 1;
            let id = step_request_id(row.transfer_id, row.cycle_id, UploadStage::Create, 1);
            row.pending_step = pending.then_some(id);
            let mut twin = Twin::bare(1);
            let register = TransferInput::RegisterOperations { declarations: vec![], complete: true };
            let restore = TransferInput::Restored { uploads: vec![row], outcomes: Default::default(), orphans: Vec::new(), batches: Default::default(), held_orphan: None };
            let inputs = if registered { [register, restore] } else { [restore, register] };
            let mut releases = Vec::new();
            for input in inputs { releases.extend(twin.post(input).releases()); }
            releases.extend(twin.commit().releases());
            outcomes.push((registered, pending, releases, id));
        }
    }
    assert!(outcomes.iter().all(|(_, pending, releases, id)| releases.as_slice() == pending.then_some(*id).as_slice()), "{outcomes:?}");
}
