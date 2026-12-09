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
    let effects = step(&mut state, SessionInput::Sealed { seal_id: id, size: 262145 });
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
        assert!(step(&mut state, SessionInput::Sealed { seal_id: id, size: 1 }).is_empty());
    }
}

#[test]
fn sess_sealing_closing() {
    let mut state = setup();
    begin(&mut state, true);
    let effects = step(&mut state, SessionInput::Closing);
    assert!(matches!(effects.as_slice(), [SessionEffect::Answer { outcome: AuthorOutcome::Error { error: SessionError::Closed, .. }, .. }, SessionEffect::Drained(_)]));
}

#[test]
fn sess_sealing_withdrawal_stops_only_before_the_pending_write() {
    for (seal_started, pending_write) in [(false, false), (true, false), (true, true)] {
        let mut state = setup();
        step(&mut state, SessionInput::Snapshot { epoch: 3, online: true });
        let blocking_seal = (!seal_started).then(|| begin(&mut state, false));
        let effects = step(&mut state, SessionInput::Mutate {
            author: OUTBOX_AUTHOR, owner: Some(MutateOwner::Operation { seq: 11 }), req_id: 8,
            epoch: 3, path: "/read".into(), body: "{}".into(), purpose: 0,
        });
        let seal = match (seal_started, effects.as_slice()) {
            (true, [SessionEffect::SealProbe { seal_id, .. }]) => Some(*seal_id),
            (false, []) => None,
            _ => panic!("unexpected initial effects: {effects:?}"),
        };
        let batch = pending_write.then(|| {
            let effects = step(&mut state, SessionInput::Sealed { seal_id: seal.unwrap(), size: 1 });
            let [SessionEffect::CommitPending { batch, .. }] = effects.as_slice() else { panic!("{effects:?}") };
            *batch
        });
        let withdraw = |op_id| SessionInput::Withdraw { epoch: 3, op_id, req_id: 8, transfer: 13 };
        assert!(matches!(step(&mut state, withdraw(12)).as_slice(), [SessionEffect::Withdrawn { withdrawn: false, .. }]));
        assert!(matches!(step(&mut state, withdraw(11)).as_slice(), [SessionEffect::Withdrawn { withdrawn, .. }] if *withdrawn != pending_write));
        if let Some(batch) = batch {
            let effects = step(&mut state, SessionInput::Committed(crate::spec::support::committed_at(batch, 1, &[])));
            assert!(matches!(effects.as_slice(), [SessionEffect::HttpRequest { pending, .. }] if pending.request_id == 8 && pending.author == Some(OUTBOX_AUTHOR)), "{effects:?}");
        } else if let Some(seal_id) = seal {
            assert!(step(&mut state, SessionInput::Sealed { seal_id, size: 1 }).is_empty());
        } else if let Some(seal_id) = blocking_seal {
            let effects = step(&mut state, SessionInput::Sealed { seal_id, size: 262145 });
            assert!(matches!(effects.as_slice(), [SessionEffect::Reply { id: 9, .. }]));
        }
    }
}
