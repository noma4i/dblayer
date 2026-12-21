use super::*;

#[test]
fn sess_prop_login_during_end_admission() {
    for login_first in [false, true] {
        let mut twin = Twin::new();
        if login_first { twin.feed(call_of("login", 1)); }
        twin.feed(published(PubState::Ending));
        if !login_first { twin.feed(call_of("login", 1)); }
        twin.feed(published(PubState::EndingFailed));
        let error = if login_first { Fail::SessionExists } else { Fail::Storage };
        assert_eq!(twin.replies, vec![(1, Err(error))]);
        assert!(!twin.history.iter().any(|effect| matches!(effect, RefEffect::CredentialCommitted(_))));
    }
}

#[test]
fn sess_sealing_failed() {
    let mut twin = Twin::new();
    let effects = twin.feed(call(1));
    let [RefEffect::SealProbe { seal_id, .. }] = effects.as_slice() else { panic!("{effects:?}") };
    twin.feed(Input::SealFailed { seal_id: *seal_id, error: Fail::StateLost });
    assert_eq!(twin.replies, [(1, Err(Fail::StateLost))]);
}

#[test]
fn sess_idle_call_refused() {
    let published_with = |state| { let mut twin = Twin::new(); twin.feed(published(state)); twin };
    for (mut twin, input, error) in [
        (Twin::new(), call_of("nope", 1), Fail::Invalid),
        (published_with(PubState::EndingFailed), call(1), Fail::Storage),
        (published_with(PubState::StorageFailed), call(1), Fail::Storage),
        (Twin::new(), call_of("login", 1), Fail::SessionExists),
        (Twin::bare(), call_of("logout", 1), Fail::NoCredential),
    ] {
        assert!(twin.feed(input).is_empty());
        assert_eq!(twin.replies, vec![(1, Err(error))]);
    }
}

#[test]
fn sess_uid_block_preserves_local_refusals() {
    for (mut twin, operation, error) in [(Twin::new(), "login", Fail::SessionExists), (Twin::bare(), "logout", Fail::NoCredential)] {
        twin.det.post(twin.addr, EpochStamp::Control, SessionInput::Reading { physical: true, ordinary: false });
        twin.feed(call_of(operation, 1));
        assert_eq!(twin.replies, [(1, Err(error))], "{operation}");
    }
}

#[test]
fn sess_idle_call_during_ending() {
    let mut twin = Twin::new();
    twin.feed(published(PubState::Ending));
    assert!(twin.feed(call(1)).is_empty(), "the call waits for Published");
    assert!(matches!(&twin.feed(published(PubState::Session))[..], [RefEffect::SealProbe { .. }]));
}

#[test]
fn sess_idle_login_generate() {
    let mut twin = Twin::bare();
    assert!(matches!(&twin.feed(call_of("login", 1))[..], [RefEffect::GenerateCredential { .. }]));
    let mut twin = Twin::bare();
    assert!(matches!(&twin.feed(call(1))[..], [RefEffect::GenerateCredential { .. }]), "an authenticated call at credential None signs in");
}

#[test]
fn sess_idle_call_seals_the_pair() {
    for (operation, sequence, class) in [("social", 1, Class::Authenticated), ("visit", 0, Class::Sessionless), ("logout", 1, Class::Logout)] {
        let mut twin = Twin::new();
        let effects = twin.feed(call_of(operation, 1));
        assert!(matches!(&effects[..], [RefEffect::SealProbe { pending, .. }] if pending.sequence == sequence && pending.class == class && pending.epoch == EPOCH), "{operation}: {effects:?}");
    }
}

#[test]
fn sess_secret_op_stray() {
    let mut twin = generating();
    let op = twin.op();
    twin.feed_all([Input::CredentialGenerated { op: op + 50, credential: 9 }, Input::SecretStored { op, ok: true }, Input::SecretCleared { op, ok: true }]);
    assert!(matches!(&twin.feed(Input::CredentialGenerated { op, credential: 9 })[..], [RefEffect::StoreSecret { credential: 9, .. }]), "a foreign id changed nothing");
    let mut idle = Twin::new();
    idle.feed_all([Input::CredentialGenerated { op: 1, credential: 9 }, Input::SecretStored { op: 1, ok: true }, Input::SecretCleared { op: 1, ok: true }]);
    assert!(idle.history.is_empty());
}

#[test]
fn sess_generated_store_secret() {
    let mut twin = generating();
    let op = twin.op();
    let effects = twin.feed(Input::CredentialGenerated { op, credential: 42 });
    assert!(matches!(&effects[..], [RefEffect::StoreSecret { credential: 42, .. }]), "the secret goes before the digest");
}

#[test]
fn sess_secret_stored_persist() {
    let mut twin = storing();
    let op = twin.op();
    let effects = twin.feed(Input::SecretStored { op, ok: true });
    assert!(matches!(&effects[..], [RefEffect::CommitPending { pending, session: Some(42), .. }] if pending.sequence == 1 && pending.class == Class::Login && pending.credential == Some(42)));
}

#[test]
fn sess_secret_store_failed() {
    let mut twin = storing();
    let op = twin.op();
    assert!(matches!(&twin.feed(Input::SecretStored { op, ok: false })[..], [RefEffect::ClearSecret { .. }]), "no orphan stays");
    let op = twin.op();
    twin.feed(Input::SecretCleared { op, ok: true });
    assert_eq!(twin.replies, vec![(1, Err(Fail::Storage))]);
}

#[test]
fn sess_secret_stored_then_clear() {
    let mut twin = clearing();
    let op = twin.op();
    twin.feed(Input::SecretCleared { op, ok: true });
    assert_eq!(twin.replies, vec![(1, Err(Fail::NoSession))]);
    assert!(twin.credential().is_none());
}

#[test]
fn sess_secret_cleared() {
    let mut twin = storing();
    twin.feed_all([call(2), mutate(7, 11)]);
    let op = twin.op();
    twin.feed(Input::SecretStored { op, ok: false });
    let op = twin.op();
    let effects = twin.feed(Input::SecretCleared { op, ok: false });
    assert!(matches!(&effects[..], [RefEffect::GenerateCredential { .. }]), "the next call of the queue starts after the secret is cleared: {effects:?}");
}

#[test]
fn sess_secret_stored_drain() {
    let mut twin = storing();
    twin.feed_all([call(2), Input::Closing]);
    assert_eq!(twin.replies, vec![(2, Err(Fail::Closed))]);
    let op = twin.op();
    let effects = twin.feed(Input::SecretStored { op, ok: true });
    assert_eq!(effects, vec![RefEffect::Drained]);
    assert!(twin.replies.contains(&(1, Err(Fail::Closed))));
}

#[test]
fn sess_secret_cleared_drain() {
    let mut twin = clearing();
    assert!(twin.feed(call(2)).is_empty());
    twin.feed_all([Input::Online(false), published(PubState::Session), Input::Tick, ended(EndCause::ServerEnded)]);
    twin.feed(Input::Closing);
    assert_eq!(twin.replies, vec![(2, Err(Fail::Closed))]);
    let op = twin.op();
    assert_eq!(twin.feed(Input::SecretCleared { op, ok: true }), vec![RefEffect::Drained]);
    assert_eq!(twin.replies, vec![(2, Err(Fail::Closed)), (1, Err(Fail::Closed))], "the call hears Closed, not the reason of the clearing");
}

#[test]
fn sess_generating_epoch_ended() {
    let mut twin = generating();
    let op = twin.op();
    twin.feed_all([call(2), ended(EndCause::SessionReset)]);
    assert_eq!(twin.replies, vec![(1, Err(Fail::NoSession)), (2, Err(Fail::NoSession))]);
    assert!(twin.feed(Input::CredentialGenerated { op, credential: 5 }).is_empty(), "a late generated credential is a foreign input");
}

#[test]
fn sess_storing_epoch_ended() {
    let mut twin = storing();
    twin.feed(ended(EndCause::ServerEnded));
    let op = twin.op();
    assert!(matches!(&twin.feed(Input::SecretStored { op, ok: true })[..], [RefEffect::ClearSecret { .. }]), "the stored secret is cleared");
    let op = twin.op();
    twin.feed(Input::SecretCleared { op, ok: true });
    assert_eq!(twin.replies, vec![(1, Err(Fail::NoSession))]);
    assert!(twin.credential().is_none());
}

#[test]
fn sess_generating_closing() {
    let mut twin = generating();
    twin.feed_all([call(2), mutate(7, 1)]);
    let effects = twin.feed(Input::Closing);
    assert!(effects.contains(&RefEffect::Drained) && effects.contains(&answer(7, 1, permanent(Fail::Closed))));
    assert_eq!(twin.replies, vec![(1, Err(Fail::Closed)), (2, Err(Fail::Closed))]);
}

#[test]
fn sess_idle_mutate_stale() {
    let mut twin = Twin::new();
    let stale = Input::Mutate { author: 7, owner: None, req_id: 11, epoch: EPOCH + 1, path: OTP.into(), body: "{}".into(), purpose: 0 };
    assert_eq!(twin.feed(stale), vec![answer(7, 11, permanent(Fail::NoSession))]);
    twin.feed(published(PubState::Closing));
    assert_eq!(twin.feed(mutate(7, 12)), vec![answer(7, 12, permanent(Fail::Closed))]);
    assert_eq!(Twin::bare().feed(mutate(7, 11)), vec![answer(7, 11, permanent(Fail::NoSession))], "no session");
}

#[test]
fn sess_idle_mutate_closed() {
    for closed in [false, true] {
        let mut twin = Twin::new();
        let published = Published { epoch: EPOCH, identity: None, generation: 0, state: PublishedState::Closing, pending_authentication: false, closed };
        twin.det.post(twin.addr, EpochStamp::Control, SessionInput::Published(published));
        twin.det.post(twin.addr, EpochStamp::Control, SessionInput::Mutate { author: 7, owner: None, req_id: 11, epoch: EPOCH + 1, path: OTP.into(), body: "{}".into(), purpose: 0 });
        twin.det.run_until_quiet(100).unwrap();
        let effects = take(&twin.log);
        assert!(matches!(effects.as_slice(), [SessionEffect::Answer { author: 7, req_id: 11, outcome: AuthorOutcome::Error { class: ErrorClass::Permanent, error: SessionError::Closed, .. } }]));
    }
}

#[test]
fn sess_idle_mutate() {
    let mut twin = Twin::new();
    let effects = twin.feed(mutate(7, 11));
    assert!(matches!(&effects[..], [RefEffect::SealProbe { pending, .. }] if pending.request_id == 11 && pending.sequence == 1 && pending.author == Some(7) && pending.reply.is_none() && pending.epoch == EPOCH));
}

#[test]
fn sess_mutate_attempt_pending() {
    let mut twin = held();
    let pending = twin.pending();
    let effects = twin.feed(mutate(7, 11));
    assert!(matches!(&effects[..], [RefEffect::HttpRequest { pending: sent, .. }] if sent.request_id == pending.request_id && sent.sequence == pending.sequence), "the stored pair goes again: {effects:?}");
}

#[test]
fn sess_mutate_duplicate_ignored() {
    for mut twin in [calling_mutate(), { let mut twin = Twin::new(); twin.feed(mutate(7, 11)); twin }] {
        assert!(twin.feed(mutate(7, 11)).is_empty());
    }
}

#[test]
fn sess_entries_wait_in_the_queue_and_start_once() {
    for (mut twin, stage) in [(persisting(), 0), (calling(), 1), (landing(1), 2)] {
        assert!(twin.feed(call(2)).is_empty());
        assert!(twin.feed(mutate(7, 12)).is_empty());
        assert!(twin.feed(mutate(7, 12)).is_empty(), "a repeat of a queued request is not queued twice");
        if stage == 0 { twin.feed(committed()); }
        if stage <= 1 { let input = twin.response(1); twin.feed(input); }
        let started = twin.feed(committed());
        assert!(matches!(&started[..], [RefEffect::SealProbe { pending, .. }] if pending.reply == Some(2)), "the queue starts in order: {started:?}");
        finish_seal(&mut twin);
        twin.feed(committed());
        let input = twin.response(2);
        twin.feed(input);
        let next = twin.feed(committed());
        assert!(matches!(&next[..], [RefEffect::SealProbe { pending, .. }] if pending.request_id == 12 && pending.author == Some(7)), "the mutate starts once: {next:?}");
        finish_seal(&mut twin);
        twin.feed(committed());
        let input = twin.response(3);
        twin.feed(input);
        let done = twin.feed(committed());
        assert_eq!(done.iter().filter(|effect| matches!(effect, RefEffect::Answer { req_id: 12, .. })).count(), 1);
        assert!(!done.iter().any(|effect| matches!(effect, RefEffect::SealProbe { .. })), "the queue is empty: {done:?}");
    }
}

#[test]
fn sess_dequeue_stale_mutate() {
    let mut twin = persisting();
    twin.feed(mutate(7, 11));
    twin.feed(Input::Published { epoch: EPOCH + 1, identity: None, state: PubState::Session });
    twin.feed(Input::Snapshot { epoch: EPOCH + 1, online: true });
    twin.feed(committed());
    let input = twin.response(1);
    twin.feed(input);
    let effects = twin.feed(committed());
    assert!(effects.contains(&answer(7, 11, permanent(Fail::NoSession))), "a queued Mutate keeps its epoch: {effects:?}");
}

#[test]
fn sess_cancel_queued() {
    let mut twin = persisting();
    twin.feed(mutate(7, 12));
    assert_eq!(twin.feed(Input::Cancel { req_id: 12 }), vec![answer(7, 12, permanent(Fail::NotSent))], "no request was made and none will be");
    assert!(matches!(&twin.feed(committed())[..], [RefEffect::HttpRequest { .. }]), "the started request goes on");
    let input = twin.response(1);
    twin.feed(input);
    assert!(!twin.feed(committed()).iter().any(|effect| matches!(effect, RefEffect::SealProbe { .. })), "the cancelled entry never starts");
}

#[test]
fn sess_cancel_started() {
    let mut twin = Twin::new();
    twin.feed(mutate(7, 11));
    assert!(twin.feed(Input::Cancel { req_id: 11 }).is_empty());
    twin.feed(committed());
    assert!(twin.feed(Input::Cancel { req_id: 11 }).is_empty());
    let input = twin.response(1);
    twin.feed(input);
    assert!(twin.feed(Input::Cancel { req_id: 11 }).is_empty());
    let done = twin.feed(committed());
    assert_eq!(done.iter().filter(|effect| matches!(effect, RefEffect::Answer { .. })).count(), 1, "one final answer: {done:?}");
    assert!(twin.feed(Input::Cancel { req_id: 99 }).is_empty());
}

#[test]
fn sess_persisting_committed() {
    let mut twin = persisting();
    let effects = twin.feed(committed());
    assert!(matches!(&effects[..], [RefEffect::HttpRequest { .. }]));
}

#[test]
fn sess_persisting_committed_offline() {
    let mut twin = Twin::offline();
    twin.feed(call(1));
    assert!(twin.feed(committed()).is_empty());
    assert!(matches!(&twin.feed(Input::Online(true))[..], [RefEffect::HttpRequest { .. }]), "the request waits for the network");
}

#[test]
fn sess_persisting_rejected() {
    let mut twin = Twin::new();
    twin.feed_all([mutate(7, 11), call(2)]);
    let effects = twin.feed(rejected(Reason::Invalid));
    assert_eq!(effects.iter().filter(|effect| matches!(effect, RefEffect::Answer { .. })).collect::<Vec<_>>(), vec![&answer(7, 11, permanent(Fail::Invalid))], "the author hears Invalid, the pair was never sent: {effects:?}");
    assert!(!effects.iter().any(|effect| matches!(effect, RefEffect::HttpRequest { .. })), "no request was made: {effects:?}");
    assert!(effects.iter().any(|effect| matches!(effect, RefEffect::SealProbe { pending, .. } if pending.reply == Some(2))), "the next entry of the queue starts: {effects:?}");
}

#[test]
fn sess_calling_response() {
    let mut twin = calling();
    let input = twin.response(1);
    let effects = twin.feed(input);
    assert!(matches!(&effects[..], [RefEffect::CommitLanding { digest: None, sequence: Some(1), answer: None, .. }]));
    assert!(twin.replies.is_empty(), "nothing is answered before the commit");
}

#[test]
fn sess_calling_response_sessionless() {
    let mut twin = Twin::new();
    twin.feed_all([call_of("visit", 1), committed()]);
    let input = Input::Response { request_id: twin.rid(), attempt_id: twin.aid(), body: "{}".into(), sequence: None, refusal: None };
    let effects = twin.feed(input);
    assert!(matches!(&effects[..], [RefEffect::CommitLanding { digest: None, sequence: None, .. }]));
    twin.feed(committed());
    assert_eq!(twin.credential(), Some(RefCredential { digest: CRED, sequence: 0 }), "a call without a session leaves the credential");
    assert_eq!(twin.replies, vec![(1, Ok("{}".into()))]);
}

#[test]
fn sess_calling_revoked() {
    let mut twin = calling();
    let input = Input::Revoked { request_id: twin.rid(), attempt_id: twin.aid(), body: "{}".into(), author_ref: None };
    let effects = twin.feed(input);
    assert!(matches!(&effects[..], [RefEffect::CommitLanding { digest: None, sequence: None, erase_session: true, end_journal: true, answer: None, resume_answer: None, .. }]));
    let done = twin.feed(committed());
    assert!(done.contains(&RefEffect::ServerEnded { epoch: EPOCH }));
    assert!(twin.replies.is_empty(), "the answer waits for the epoch after the one that ended");
    twin.feed(Input::Published { epoch: EPOCH + 1, identity: None, state: PubState::Session });
    assert_eq!(twin.replies, vec![(1, Err(Fail::Revoked))]);
}

#[test]
fn sess_calling_revoked_logout() {
    let mut twin = Twin::new();
    twin.feed_all([call_of("logout", 1), committed()]);
    let input = Input::Revoked { request_id: twin.rid(), attempt_id: twin.aid(), body: r#"{"revoked":true}"#.into(), author_ref: None };
    let effects = twin.feed(input);
    assert!(matches!(&effects[..], [RefEffect::CommitLanding { digest: None, sequence: None, erase_session: true, end_journal: true, answer: None, resume_answer: None, .. }]));
    let done = twin.feed(committed());
    assert!(done.contains(&RefEffect::ServerEnded { epoch: EPOCH }));
    assert!(twin.replies.is_empty(), "the logout answer waits for the new epoch");
    twin.feed(Input::Published { epoch: EPOCH + 1, identity: None, state: PubState::Session });
    assert_eq!(twin.replies, vec![(1, Ok(r#"{"revoked":true}"#.into()))], "a revoked answer to logout confirms the logout");
}

#[test]
fn sess_landing_server_ended_mutate_answers() {
    let mut twin = Twin::new();
    twin.feed_all([mutate(7, 11), committed()]);
    let input = Input::Revoked { request_id: twin.rid(), attempt_id: twin.aid(), body: "{}".into(), author_ref: None };
    twin.feed(input);
    let done = twin.feed(committed());
    assert!(done.contains(&RefEffect::ServerEnded { epoch: EPOCH }));
    assert!(!done.iter().any(|effect| matches!(effect, RefEffect::Answer { .. })), "the author of the pair learns the end from its epoch, no live answer (D-278): {done:?}");
    twin.feed(Input::Published { epoch: EPOCH + 1, identity: None, state: PubState::Session });
    assert!(twin.replies.is_empty(), "nothing waits for a publication");
}

#[test]
fn sess_calling_sequence_conflict() {
    let mut twin = Twin::new();
    twin.feed_all([mutate(7, 11), committed()]);
    let input = twin.response(9);
    let effects = twin.feed(input);
    assert_eq!(effects, vec![answer(7, 11, retained(Fail::SequenceConflict))], "the author learns the pair stays saved");
    assert_eq!(twin.credential(), Some(RefCredential { digest: CRED, sequence: 0 }));
    assert!(twin.feed(call(2)).is_empty(), "a mismatched sequence blocks the queue");
}

#[test]
fn sess_calling_no_sequence() {
    let mut twin = calling();
    let credential = twin.credential();
    let input = Input::Response { request_id: twin.rid(), attempt_id: twin.aid(), body: "{}".into(), sequence: None, refusal: None };
    let effects = twin.feed(input);
    assert!(matches!(&effects[..], [RefEffect::CommitLanding { digest: None, sequence: None, .. }]), "the pending goes, the number stays: {effects:?}");
    twin.feed(committed());
    assert_eq!(twin.replies, vec![(1, Ok("{}".into()))], "the answer goes to the caller");
    assert_eq!(twin.credential(), credential, "credential.sequence is not spent");
    let mut author = calling_mutate();
    let input = Input::Response { request_id: author.rid(), attempt_id: author.aid(), body: "{}".into(), sequence: None, refusal: None };
    author.feed(input);
    let done = author.feed(committed());
    assert!(done.contains(&answer(7, 11, Outcome::Response("{}".into(), false))), "the author gets the answer: {done:?}");
}

#[test]
fn sess_calling_document_missing() {
    let document = "mutation Send { send { id } }";
    let full = crate::transport::encrypted::graphql_body(&crate::transport::GraphQLRequest::new(document, "Send", serde_json::json!({})), true).to_string();
    let missing = serde_json::json!({ "errors": [{ "message": "PERSISTED_QUERY_NOT_FOUND", "extensions": { "code": "PERSISTED_QUERY_NOT_FOUND" } }] }).to_string();
    let mut twin = Twin::new();
    let input = Input::Mutate { author: 7, owner: None, req_id: 11, epoch: EPOCH, path: OTP.into(), body: full.clone(), purpose: 0 };
    twin.feed_all([input, committed()]);
    let first = twin.pending();
    assert!(!first.body.contains("\"query\""), "the first pair is hash-only: {}", first.body);
    let credential = twin.credential();
    let input = Input::Response { request_id: twin.rid(), attempt_id: twin.aid(), body: missing.clone(), sequence: None, refusal: None };
    let effects = twin.feed(input);
    let [RefEffect::CommitPending { pending, session: None, .. }] = effects.as_slice() else { panic!("one Commit, no answer to the caller: {effects:?}") };
    assert_eq!((pending.sequence, pending.body.as_str()), (first.sequence, full.as_str()), "the same number, the full document");
    assert!(twin.replies.is_empty());
    let sent = twin.feed(committed());
    assert!(matches!(&sent[..], [RefEffect::HttpRequest { pending, .. }] if pending.body == full), "{sent:?}");
    assert_eq!(twin.credential(), credential, "the number is not spent");
    let input = Input::Response { request_id: twin.rid(), attempt_id: twin.aid(), body: missing, sequence: None, refusal: None };
    let effects = twin.feed(input);
    assert!(matches!(&effects[..], [RefEffect::CommitLanding { digest: None, sequence: None, .. }]), "a full pair that still misses its document is final: {effects:?}");
}

#[test]
fn sess_calling_server_refusal_code() {
    for (author, code) in [(false, SessionCode::AccountUnavailable), (true, SessionCode::Unauthenticated)] {
        let mut twin = if author { calling_mutate() } else { calling() };
        let input = Input::Response { request_id: twin.rid(), attempt_id: twin.aid(), body: "{}".into(), sequence: Some(1), refusal: Some(code) };
        let before = twin.feed(input);
        assert!(matches!(&before[..], [RefEffect::CommitLanding { sequence: Some(1), .. }]));
        assert!(twin.replies.is_empty() && !before.iter().any(|effect| matches!(effect, RefEffect::Answer { .. })), "answered after the commit");
        let after = twin.feed(committed());
        if author {
            assert!(after.contains(&answer(7, 11, permanent(Fail::Unauthorized))), "{after:?}");
        } else {
            assert_eq!(twin.replies, vec![(1, Err(Fail::Session(code)))]);
        }
        assert_eq!(twin.credential().map(|credential| credential.digest), Some(CRED), "a refusal keeps the credential");
        assert_eq!(twin.credential().map(|credential| credential.sequence), Some(1), "the confirmed sequence is spent");
    }
    let mut twin = calling();
    let input = Input::Response { request_id: twin.rid(), attempt_id: twin.aid(), body: "{}".into(), sequence: None, refusal: Some(SessionCode::AccountUnavailable) };
    twin.feed_all([input, committed()]);
    assert_eq!(twin.credential().map(|credential| credential.sequence), Some(0), "an unconfirmed refusal spends no sequence");
}

#[test]
fn sess_calling_stray() {
    let mut twin = calling();
    let (rid, aid) = (twin.rid(), twin.aid());
    let strays = [
        Input::Response { request_id: rid + 50, attempt_id: aid, body: "{}".into(), sequence: Some(1), refusal: None },
        Input::Response { request_id: rid, attempt_id: aid + 50, body: "{}".into(), sequence: Some(1), refusal: None },
        Input::Revoked { request_id: rid, attempt_id: aid + 50, body: "{}".into(), author_ref: None },
        Input::HttpError { request_id: rid, attempt_id: aid + 50, temporary: false, auth: true, security: None, body: None },
        Input::Dropped { request_id: rid + 50, attempt_id: aid },
    ];
    for stray in strays { assert!(twin.feed(stray).is_empty(), "a foreign answer changes nothing"); }
    let input = twin.response(1);
    assert!(matches!(&twin.feed(input)[..], [RefEffect::CommitLanding { .. }]), "the real attempt is still in flight");
}

#[test]
fn sess_calling_dropped() {
    let mut twin = calling();
    let input = twin.dropped();
    assert_eq!(twin.feed(input), vec![RefEffect::ScheduleTick]);
    assert!(matches!(&twin.feed(Input::Tick)[..], [RefEffect::HttpRequest { .. }]), "the pair waits for its retry");
}

#[test]
fn sess_calling_dropped_mutate() {
    let mut twin = calling_mutate();
    let input = twin.dropped();
    assert_eq!(twin.feed(input), vec![answer(7, 11, Outcome::Dropped)]);
    assert!(matches!(&twin.feed(mutate(7, 11))[..], [RefEffect::HttpRequest { .. }]), "the slot stays with the author");
}

#[test]
fn sess_epoch_ended_close_leaves_the_call_to_closing() {
    for mut twin in [calling(), { let mut twin = Twin::new(); twin.feed(call(1)); twin }] {
        assert!(twin.feed(ended(EndCause::Close)).is_empty(), "an epoch ended by close leaves the call to Closing");
        assert!(twin.replies.is_empty());
        twin.feed(Input::Closing);
        assert_eq!(twin.replies, vec![(1, Err(Fail::Closed))], "Closing ends the call with Closed");
    }
}

#[test]
fn sess_uid_transfer_passes_unsent_ordinary_call() {
    let mut twin = landing(1);
    twin.det.post(twin.addr, EpochStamp::Control, SessionInput::Reading { physical: true, ordinary: false });
    assert!(twin.feed(call(2)).is_empty());
    let owner = crate::transport::RequestOwner::Operation { seq: 9 };
    assert!(twin.feed(Input::Mutate { author: OUTBOX_AUTHOR, owner: Some(owner), req_id: 11, epoch: EPOCH, path: OTP.into(), body: "{}".into(), purpose: 1 }).is_empty());
    let effects = twin.feed(committed());
    let [RefEffect::SealProbe { seal_id, pending, .. }] = effects.as_slice() else { panic!("{effects:?}") };
    assert!(pending.request_id == 11 && pending.sequence == 2 && pending.purpose == 1, "the transfer passes the unsent call: {pending:?}");
    let sealed = twin.feed(Input::Sealed { seal_id: *seal_id, size: 1 });
    assert!(matches!(&sealed[..], [RefEffect::CommitPending { pending, .. }] if pending.request_id == 11 && pending.sequence == 2 && pending.purpose == 1), "{sealed:?}");
    let sent = twin.feed(committed());
    assert!(matches!(&sent[..], [RefEffect::HttpRequest { pending, .. }] if pending.request_id == 11 && pending.sequence == 2 && pending.purpose == 1), "{sent:?}");
    let input = twin.response(2);
    twin.feed(input);
    let after = twin.feed(committed());
    assert!(!after.iter().any(|effect| matches!(effect, RefEffect::SealProbe { .. } | RefEffect::HttpRequest { .. })), "the ordinary call waits for the access: {after:?}");
    twin.det.post(twin.addr, EpochStamp::Control, SessionInput::Reading { physical: true, ordinary: true });
    twin.det.run_until_quiet(100).expect("the owner is quiet");
    let admitted: Vec<RefEffect> = take(&twin.log).iter().filter_map(effect_of).collect();
    assert!(matches!(&admitted[..], [RefEffect::SealProbe { pending, .. }] if pending.reply == Some(2) && pending.purpose == 0 && pending.sequence == 3), "the ordinary call is admitted once and the transfer does not repeat: {admitted:?}");
}

#[test]
fn sess_uid_transfer_waits_for_numbered_call() {
    let mut twin = calling();
    let (rid, aid, stale) = (twin.rid(), twin.aid(), twin.response(1));
    twin.det.post(twin.addr, EpochStamp::Control, SessionInput::Reading { physical: true, ordinary: false });
    let owner = crate::transport::RequestOwner::Operation { seq: 9 };
    let cancelled = twin.feed(Input::Mutate { author: OUTBOX_AUTHOR, owner: Some(owner), req_id: 11, epoch: EPOCH, path: OTP.into(), body: "{}".into(), purpose: 1 });
    assert_eq!(cancelled, vec![RefEffect::HttpCancel { attempt_id: aid }], "only the old attempt is cancelled: {cancelled:?}");
    twin.det.post(twin.addr, EpochStamp::Control, SessionInput::Reading { physical: true, ordinary: true });
    let resent = twin.feed(stale);
    let [RefEffect::HttpRequest { pending, attempt_id }] = resent.as_slice() else { panic!("{resent:?}") };
    assert!(pending.request_id == rid && pending.sequence == 1 && pending.purpose == 0 && *attempt_id != aid, "the original pair is sent again by a fresh attempt: {resent:?}");
    let current = twin.response(1);
    let landing = twin.feed(current);
    assert!(matches!(&landing[..], [RefEffect::CommitLanding { sequence: Some(1), .. }]), "the current attempt lands: {landing:?}");
    let probe = twin.feed(committed());
    let [RefEffect::SealProbe { seal_id, pending, .. }] = probe.as_slice() else { panic!("{probe:?}") };
    assert!(pending.request_id == 11 && pending.sequence == 2 && pending.purpose == 1, "the transfer is admitted after the commit: {pending:?}");
    let sealed = twin.feed(Input::Sealed { seal_id: *seal_id, size: 1 });
    assert!(matches!(&sealed[..], [RefEffect::CommitPending { pending, .. }] if pending.request_id == 11 && pending.sequence == 2), "{sealed:?}");
    let sent = twin.feed(committed());
    assert!(matches!(&sent[..], [RefEffect::HttpRequest { pending, .. }] if pending.request_id == 11 && pending.purpose == 1), "exactly one transfer request: {sent:?}");
}

#[test]
fn sess_held_mutate_stale_epoch() {
    let mut twin = held();
    let pending = twin.pending();
    let stale = Input::Mutate { author: 7, owner: None, req_id: 11, epoch: EPOCH - 1, path: OTP.into(), body: "{}".into(), purpose: 0 };
    let effects = twin.feed(stale);
    assert_eq!(effects, vec![answer(7, 11, permanent(Fail::NoSession))], "a stale epoch gets one permanent NoSession and no HTTP: {effects:?}");
    let current = twin.feed(mutate(7, 11));
    assert!(matches!(&current[..], [RefEffect::HttpRequest { pending: sent, .. }] if sent.request_id == pending.request_id && sent.sequence == pending.sequence), "the stored pair goes again once: {current:?}");
}
