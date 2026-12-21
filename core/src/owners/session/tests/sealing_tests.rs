use super::*;
use crate::owners::contract::{EpochEnded, Published, PublishedState};
use crate::runtime::{Cause, Effect, StateOwner};

fn step(state: &mut SessionState, input: SessionInput) -> Vec<SessionEffect> {
    SessionCalls::step(state, input, crate::runtime::Time(0)).into_iter().filter_map(|effect| match effect { Effect::Run(value) => Some(value), _ => None }).collect()
}

fn setup() -> SessionState {
    let mut state = SessionState::with_operations(vec![SessionOperation { name: "read".into(), path: "/read".into(), class: OperationClass::Authenticated }], Some(true));
    step(&mut state, SessionInput::Published(Published { epoch: 3, identity: Some(4), generation: 0, state: PublishedState::Session, pending_authentication: false, closed: false }));
    step(&mut state, SessionInput::Open { credential: Some(Credential { digest: 4, sequence: 7 }), pending: None, dropped_pending: false, secret: SecretState::Present(4) });
    state
}

fn begin(state: &mut SessionState, author: bool) -> u64 {
    let input = if author { SessionInput::Mutate { author: 5, owner: None, req_id: 8, epoch: 3, path: "/read".into(), body: "{}".into(), purpose: 0 } } else { SessionInput::SessionCall { operation: "read".into(), body: "{}".into(), reply: 9 } };
    match step(state, input).as_slice() { [SessionEffect::SealProbe { seal_id, .. }] => *seal_id, other => panic!("{other:?}") }
}

#[test]
fn sess_sealing_failed() {
    for (author, error) in [(false, SessionError::StateLost), (true, SessionError::Storage("locked".into()))] {
        let mut state = setup();
        let id = begin(&mut state, author);
        let effects = step(&mut state, SessionInput::SealFailed { seal_id: id, error });
        if author { assert!(matches!(effects.as_slice(), [SessionEffect::Answer { outcome: AuthorOutcome::Error { error: SessionError::Storage(_), .. }, .. }])); }
        else { assert!(matches!(effects.as_slice(), [SessionEffect::Reply { answer: Err(SessionError::StateLost), .. }])); }
        assert_eq!(state.credential().unwrap().sequence, 7);
    }
}

#[test]
fn sess_sealing_queue() {
    let mut state = setup();
    let id = begin(&mut state, false);
    assert!(step(&mut state, SessionInput::SessionCall { operation: "read".into(), body: "{}".into(), reply: 10 }).is_empty());
    let effects = step(&mut state, SessionInput::Sealed { seal_id: id, size: 262145, bodies: None });
    assert!(matches!(effects.as_slice(), [SessionEffect::Reply { id: 9, .. }, SessionEffect::SealProbe { .. }]));
}

#[test]
fn sess_sealing_epoch_ended() {
    for author in [false, true] {
        let mut state = setup();
        let id = begin(&mut state, author);
        let effects = step(&mut state, SessionInput::EpochEnded(EpochEnded { epoch: 3, cause: Cause::SessionReset }));
        if author { assert!(matches!(effects.as_slice(), [SessionEffect::Answer { outcome: AuthorOutcome::Error { error: SessionError::NoSession, .. }, .. }])); }
        else { assert!(matches!(effects.as_slice(), [SessionEffect::Reply { id: 9, answer: Err(SessionError::NoSession) }]), "D-279: the author call in flight ends with the session: {effects:?}"); }
        assert!(step(&mut state, SessionInput::Sealed { seal_id: id, size: 1, bodies: None }).is_empty());
    }
}

#[test]
fn sess_sealing_closing() {
    let mut state = setup();
    begin(&mut state, true);
    let effects = step(&mut state, SessionInput::Closing);
    assert!(matches!(effects.as_slice(), [SessionEffect::Answer { outcome: AuthorOutcome::Error { error: SessionError::Closed, .. }, .. }, SessionEffect::Drained(_)]));
}

fn outbox_mutate(state: &mut SessionState) -> Vec<SessionEffect> {
    step(state, SessionInput::Mutate {
        author: OUTBOX_AUTHOR, owner: Some(MutateOwner::Operation { seq: 11 }), req_id: 8,
        epoch: 3, path: "/read".into(), body: "{}".into(), purpose: 0,
    })
}

fn withdraw(state: &mut SessionState, op_id: u64) -> Vec<SessionEffect> {
    step(state, SessionInput::Withdraw { epoch: 3, op_id, req_id: 8, transfer: 13 })
}

fn pending_batch(state: &mut SessionState, seal_id: u64) -> BatchId {
    let effects = step(state, SessionInput::Sealed { seal_id, size: 1, bodies: None });
    let [SessionEffect::CommitPending { batch, .. }] = effects.as_slice() else { panic!("{effects:?}") };
    *batch
}

fn commit(state: &mut SessionState, batch: BatchId) -> Vec<SessionEffect> {
    step(state, SessionInput::Committed(crate::spec::support::committed_at(batch, 1, &[])))
}

fn assert_refused(effects: Vec<SessionEffect>) {
    assert!(matches!(effects.as_slice(), [SessionEffect::Withdrawn { withdrawn: false, .. }]), "{effects:?}");
}

/// `effects` clear the unsent pair with no answer and no sequence; the one acknowledgement follows the commit of that write.
fn assert_cleared_then_withdrawn(state: &mut SessionState, effects: Vec<SessionEffect>) {
    let [SessionEffect::CommitLanding { batch, request_id: 8, sequence: None, answer: None, resume_answer: None, retain: false, .. }] = effects.as_slice() else { panic!("the unsent pair is cleared before any request: {effects:?}") };
    let effects = commit(state, *batch);
    assert!(matches!(effects.as_slice(), [SessionEffect::Withdrawn { epoch: 3, op_id: 11, req_id: 8, transfer: 13, withdrawn: true }]), "{effects:?}");
    assert_eq!(state.credential().unwrap().sequence, 7);
}

#[test]
fn sess_sealing_withdrawal_stops_only_before_the_first_request() {
    for (seal_started, pending_write, sent) in [(false, false, false), (true, false, false), (true, true, false), (true, true, true)] {
        let mut state = setup();
        step(&mut state, SessionInput::Snapshot { epoch: 3, online: true });
        let blocking_seal = (!seal_started).then(|| begin(&mut state, false));
        let effects = outbox_mutate(&mut state);
        let seal = match (seal_started, effects.as_slice()) {
            (true, [SessionEffect::SealProbe { seal_id, .. }]) => Some(*seal_id),
            (false, []) => None,
            _ => panic!("unexpected initial effects: {effects:?}"),
        };
        let batch = pending_write.then(|| pending_batch(&mut state, seal.unwrap()));
        if let Some(batch) = batch.filter(|_| sent) {
            let effects = commit(&mut state, batch);
            assert!(matches!(effects.as_slice(), [SessionEffect::HttpRequest { pending, .. }] if pending.request_id == 8 && pending.author == Some(OUTBOX_AUTHOR)), "{effects:?}");
        }
        assert_refused(withdraw(&mut state, 12));
        let effects = withdraw(&mut state, 11);
        if sent {
            assert_refused(effects);
        } else if let Some(batch) = batch {
            assert!(effects.is_empty(), "no HttpRequest yet: the withdrawal is not refused and waits for the durable clear: {effects:?}");
            let effects = commit(&mut state, batch);
            assert_cleared_then_withdrawn(&mut state, effects);
        } else {
            assert!(matches!(effects.as_slice(), [SessionEffect::Withdrawn { withdrawn: true, .. }]), "{effects:?}");
            if let Some(seal_id) = seal {
                assert!(step(&mut state, SessionInput::Sealed { seal_id, size: 1, bodies: None }).is_empty());
            } else if let Some(seal_id) = blocking_seal {
                let effects = step(&mut state, SessionInput::Sealed { seal_id, size: 262145, bodies: None });
                assert!(matches!(effects.as_slice(), [SessionEffect::Reply { id: 9, .. }]));
            }
        }
    }
}

#[test]
fn sess_sealing_withdrawal_wins_in_the_first_network_wait() {
    let mut state = setup();
    step(&mut state, SessionInput::Snapshot { epoch: 3, online: true });
    let effects = outbox_mutate(&mut state);
    let [SessionEffect::SealProbe { seal_id, .. }] = effects.as_slice() else { panic!("{effects:?}") };
    let batch = pending_batch(&mut state, *seal_id);
    assert!(step(&mut state, SessionInput::Snapshot { epoch: 3, online: false }).is_empty());
    assert!(commit(&mut state, batch).is_empty());
    assert_refused(withdraw(&mut state, 12));
    let effects = withdraw(&mut state, 11);
    assert_cleared_then_withdrawn(&mut state, effects);
    assert!(step(&mut state, SessionInput::Snapshot { epoch: 3, online: true }).is_empty(), "nothing is sent after the reconnect");
}
