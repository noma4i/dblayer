use super::*;
use crate::owners::write::outbox_types::PURPOSE_STANDARD;

impl SessionState {
    pub fn new(declared: &[&str], online: bool) -> Self {
        let operations = declared.iter().map(|name| SessionOperation { name: name.to_string(), path: format!("/{name}"), class: OperationClass::Authenticated }).collect();
        Self::with_operations(operations, Some(online))
    }

    pub fn with_operations(operations: Vec<SessionOperation>, online: Option<bool>) -> Self {
        Self { phase: SessionPhase::Idle, direct: Withdrawal::None, credential: None, answer_kind: None, queue: VecDeque::new(), online, ordinary: true, epoch: 0, published: PublishedState::Session, published_pending: false, after_publish: None, external_revoked: Default::default(), restored_direct: None, restored_detached: None, restored_transfer: None, released: BTreeSet::new(), restored: false, restored_active: None, restored_answer: None, resume_taking: None, resume_saving: None, resume_landing_saved: false, restore_error: None, resume_waiters: Vec::new(), resume_published: None, resume_clearing: None, failed_batch: None, write_failures: 0, write_session: None, detach_error: None, unresolved: None, operations, actions: Default::default(), rate_pause: None, next_batch: 1, next_attempt: 1, next_secret: 1, restore_ready: false, restore_floor: 0, adopt: false, held: None, config_due: false, returns: Default::default(), reads: Vec::new() }
    }

    pub fn with_actions(mut self, actions: std::collections::HashMap<String, AuthenticationAction>) -> Self {
        self.actions = actions;
        self
    }

    pub fn with_rate_pause(mut self, rate_pause: impl Fn(OperationClass, Epoch) -> Option<Duration> + Send + Sync + 'static) -> Self {
        self.rate_pause = Some(Arc::new(rate_pause));
        self
    }

    pub(super) fn rate_wait(&self) -> Option<(AttemptId, Time)> {
        match self.phase { SessionPhase::Calling { phase: AttemptPhase::WaitingRate(attempt_id, at), .. } => Some((attempt_id, at)), _ => None }
    }

    pub fn phase(&self) -> &SessionPhase { &self.phase }

    pub fn credential(&self) -> Option<&Credential> { self.credential.as_ref() }

    pub fn queued(&self) -> usize { self.queue.len() }


    #[cfg(test)]
    pub fn awaiting_publication(&self) -> Option<(ReplyId, PublishWait)> { self.after_publish.as_ref().map(|held| (held.reply, held.wait)) }

    pub fn restored_direct(&self) -> Option<&PendingCall> { self.restored_direct.as_ref() }

    pub fn restored_detached(&self) -> Option<&PendingCall> { self.restored_detached.as_ref() }

    pub fn released(&self) -> usize { self.released.len() }

    pub(super) fn batch(&mut self) -> BatchId {
        self.next_batch += 1;
        self.next_batch - 1
    }

    pub(super) fn attempt(&mut self) -> AttemptId {
        self.next_attempt += 1;
        self.next_attempt - 1
    }

    pub(super) fn secret_op(&mut self) -> SecretOpId {
        self.next_secret += 1;
        self.next_secret - 1
    }

    /// A request goes out on a physical path; ordinary work also needs the ordinary access of that path, transfer work does not.
    pub(super) fn sendable(&self, pending: &PendingCall) -> bool { self.online == Some(true) && (self.ordinary || pending.purpose != PURPOSE_STANDARD) }

    /// Unsent ordinary work waits in the queue while the path is physically up and the ordinary access is refused; work that `start` refuses locally is not held.
    fn held_back(&self, queued: &Queued) -> bool {
        let purpose = match queued { Queued::Call { .. } => PURPOSE_STANDARD, Queued::Mutate { purpose, .. } => *purpose };
        self.online == Some(true) && !self.ordinary && purpose == PURPOSE_STANDARD && self.local_refusal(queued).is_none()
    }

    /// The only local refusal of queued work, in order: `Closing`, an ended epoch waits, unknown operation, login with a credential, logout without one; for a mutation the epoch and the credential.
    fn local_refusal(&self, queued: &Queued) -> Option<SessionError> {
        match queued {
            Queued::Call { operation, .. } => {
                if let Some(error) = self.admission(None) { return Some(error); }
                if self.epoch_ended() { return None; }
                match self.def(operation).map(|def| def.class) {
                    None => Some(SessionError::Invalid),
                    Some(OperationClass::Login) if self.credential.is_some() => Some(SessionError::SessionExists),
                    Some(OperationClass::Logout) if self.credential.is_none() => Some(SessionError::NoCredential),
                    Some(_) => None,
                }
            }
            Queued::Mutate { epoch, .. } => self.admission(Some(*epoch)).or_else(|| self.credential.is_none().then_some(SessionError::NoSession)),
        }
    }

    pub(super) fn admission(&self, epoch: Option<Epoch>) -> Option<SessionError> {
        if self.published == PublishedState::Closing { return Some(SessionError::Closed); }
        if epoch.is_some_and(|epoch| epoch != self.epoch || !self.current(epoch)) { return Some(SessionError::NoSession); }
        None
    }

    pub(super) fn epoch_ended(&self) -> bool { !self.current(self.epoch) }

    pub(super) fn def(&self, operation: &str) -> Option<SessionOperation> { self.operations.iter().find(|def| def.name == operation).cloned() }

    pub(super) fn refuse_queue(&mut self, fx: &mut Vec<SessionEffect>, error: SessionError) {
        for queued in self.queue.drain(..) { refuse(fx, queued, error.clone()); }
    }

    /// Queued work meets a phase that refuses it: each entry gets the admission of a fresh arrival, in order, until a permitted operation takes the slot; an entry that waits again is not visited twice.
    pub(super) fn drain_refused(&mut self, fx: &mut Vec<SessionEffect>) {
        for _ in 0..self.queue.len() {
            if !matches!(self.phase, SessionPhase::SecretMismatch | SessionPhase::Blocked { .. }) { return; }
            let Some(queued) = self.queue.pop_front() else { return };
            let input = match queued {
                Queued::Call { operation, body, reply } => SessionInput::SessionCall { operation, body, reply },
                Queued::Mutate { author, owner, req_id, epoch, path, body, purpose } => SessionInput::Mutate { author, owner, req_id, epoch, path, body, purpose },
            };
            let phase = std::mem::replace(&mut self.phase, SessionPhase::Idle);
            self.by_phase(phase, input, fx);
            if matches!(self.phase, SessionPhase::Idle) && self.held.is_some() { self.idle(fx); }
        }
    }

    pub(super) fn idle(&mut self, fx: &mut Vec<SessionEffect>) {
        self.phase = SessionPhase::Idle;
        self.direct = Withdrawal::None;
        self.write_settled();
        if let Some(held) = self.held.take() {
            self.phase = held;
            return;
        }
        if self.restore_ready && self.start_restored(fx) { return; }
        self.drain(fx);
    }

    pub(super) fn drain(&mut self, fx: &mut Vec<SessionEffect>) {
        while matches!(self.phase, SessionPhase::Idle) {
            match self.published {
                PublishedState::EndingFailed | PublishedState::StorageFailed => {
                    self.refuse_queue(fx, SessionError::Storage("the session could not be saved".into()));
                    return;
                }
                PublishedState::Ending | PublishedState::Closing => return,
                _ => {}
            }
            if self.awaits_publication() || self.epoch_ended() { return; }
            let Some(queued) = self.queue.iter().position(|queued| !self.held_back(queued)).and_then(|index| self.queue.remove(index)) else { return };
            self.start(queued, fx);
        }
    }

    pub(super) fn begin(&mut self, queued: Queued, fx: &mut Vec<SessionEffect>) {
        if !self.held_back(&queued) { return self.start(queued, fx); }
        match queued {
            Queued::Mutate { .. } => self.queue_mutate(queued),
            call => self.queue.push_back(call),
        }
    }

    pub(super) fn start(&mut self, queued: Queued, fx: &mut Vec<SessionEffect>) {
        if let Some(error) = self.local_refusal(&queued) {
            refuse(fx, queued, error);
            return;
        }
        if let Queued::Mutate { author, owner, req_id, .. } = &queued {
            let operation = *author == OUTBOX_AUTHOR && matches!(owner, Some(MutateOwner::Operation { .. }));
            self.direct = if operation { Withdrawal::OperationBeforeSend(*req_id) } else { Withdrawal::None };
        }
        match queued {
            Queued::Call { operation, body, reply: id } => {
                if self.epoch_ended() { self.queue.push_back(Queued::Call { operation, body, reply: id }); return; }
                let Some(def) = self.def(&operation) else { return };
                self.direct = Withdrawal::BeforeSend(id);
                let epoch = self.epoch;
                let sequence = self.credential.as_ref().map_or(1, |credential| credential.sequence + 1);
                match def.class {
                    OperationClass::Login => self.generate(LoginCall { operation: def, body, reply: id }, fx),
                    OperationClass::Authenticated if self.credential.is_none() => self.generate(LoginCall { operation: def, body, reply: id }, fx),
                    OperationClass::Sessionless => {
                        let request_id = crate::owners::contract::next_request_id();
                        self.seal(PendingCall { request_id, sequence: 0, class: def.class, operation, path: def.path, body, document: None, credential: None, purpose: 0, author: None, owner: None, epoch, reply: Some(id), renumberings: 0 }, fx);
                    }
                    OperationClass::Authenticated | OperationClass::Logout => {
                        let request_id = crate::owners::contract::next_request_id();
                        let (body, document) = pair_bodies(body);
                        self.seal(PendingCall { request_id, sequence, class: def.class, operation, path: def.path, body, document, credential: None, purpose: 0, author: None, owner: None, epoch, reply: Some(id), renumberings: 0 }, fx);
                    }
                }
            }
            Queued::Mutate { author, owner, req_id, epoch, path, body, purpose } => {
                let sequence = self.credential.as_ref().map_or(1, |credential| credential.sequence + 1);
                let (body, document) = pair_bodies(body);
                self.seal(PendingCall { request_id: req_id, sequence, class: OperationClass::Authenticated, operation: String::new(), path, body, document, credential: None, purpose, author: Some(author), owner, epoch, reply: None, renumberings: 0 }, fx);
            }
        }
    }

    pub(super) fn seal(&mut self, pending: PendingCall, fx: &mut Vec<SessionEffect>) {
        let seal_id = self.attempt();
        fx.push(SessionEffect::SealProbe { seal_id, pending: pending.clone(), credential: self.credential.as_ref().map(|credential| credential.digest) });
        self.phase = SessionPhase::Sealing { pending, seal_id };
    }

    pub(super) fn generate(&mut self, call: LoginCall, fx: &mut Vec<SessionEffect>) {
        let op = self.secret_op();
        fx.push(SessionEffect::GenerateCredential { secret_op_id: op });
        self.phase = SessionPhase::Generating { call, op };
    }

    pub(super) fn persist(&mut self, pending: PendingCall, session: Option<Digest>, fx: &mut Vec<SessionEffect>) {
        let batch = self.batch();
        self.write_session = session;
        fx.push(SessionEffect::CommitPending { batch, epoch: pending.epoch, pending: pending.clone(), session });
        self.phase = SessionPhase::Persisting { pending, batch, writing: true };
    }

    pub(super) fn request_http(&mut self, pending: PendingCall, attempts: u64, fx: &mut Vec<SessionEffect>) {
        let attempt_id = self.attempt();
        let first = match self.direct {
            Withdrawal::BeforeSend(id) | Withdrawal::Withdrawing(id) => pending.reply == Some(id),
            Withdrawal::OperationBeforeSend(req_id) => pending.request_id == req_id,
            _ => false,
        };
        if first {
            // A first admission stays unsent, so withdrawable, while the rate pause holds its scope.
            if let Some(until) = self.rate_pause.as_ref().and_then(|rate_pause| rate_pause(pending.class, pending.epoch)) {
                let at = Time(u64::try_from(until.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX));
                self.phase = SessionPhase::Calling { pending, attempts, phase: AttemptPhase::WaitingRate(attempt_id, at) };
                return;
            }
            self.direct = Withdrawal::None;
        }
        fx.push(SessionEffect::HttpRequest { pending: pending.clone(), attempt_id });
        self.phase = SessionPhase::Calling { pending, attempts, phase: AttemptPhase::InFlight(attempt_id) };
    }

    pub(super) fn start_calling(&mut self, pending: PendingCall, fx: &mut Vec<SessionEffect>) {
        if self.sendable(&pending) {
            self.request_http(pending, 0, fx);
        } else {
            self.phase = SessionPhase::Calling { pending, attempts: 0, phase: AttemptPhase::WaitingNetwork };
        }
    }

    /// The server may have accepted a numbered pair: only a numbered outcome or the end of the session settles it.
    pub(super) fn mark_unresolved(&mut self, pending: &PendingCall) {
        if pending.class != OperationClass::Sessionless { self.unresolved = Some(pending.request_id); }
    }

    /// A lost outcome of the attempt in flight marks the pair; a later refusal without its number counts as one more lost answer.
    pub(super) fn keep_unresolved(&mut self, pending: &PendingCall, phase: AttemptPhase, input: SessionInput) -> SessionInput {
        let (request_id, attempt_id) = match &input {
            SessionInput::Dropped { request_id, attempt_id }
            | SessionInput::AnswerTooLarge { request_id, attempt_id, .. }
            | SessionInput::HttpError { request_id, attempt_id, .. }
            | SessionInput::Response { request_id, attempt_id, .. } => (*request_id, *attempt_id),
            _ => return input,
        };
        if request_id != pending.request_id || phase != AttemptPhase::InFlight(attempt_id) { return input; }
        let refused = match &input {
            SessionInput::HttpError { temporary, .. } => !temporary,
            SessionInput::Response { sequence, refusal, kind, .. } if sequence.is_none_or(|sequence| sequence < 0) => {
                let recovers = matches!(kind, crate::transport::AnswerKind::DocumentMissing) && pending.document.is_some();
                *refusal != Some(crate::transport::SessionCode::SequenceConflict) && !matches!(kind, crate::transport::AnswerKind::Transient { .. }) && !recovers
            }
            SessionInput::Response { .. } => false,
            _ => {
                self.mark_unresolved(pending);
                false
            }
        };
        if matches!(input, SessionInput::HttpError { temporary: true, .. }) { self.mark_unresolved(pending); }
        if refused && self.unresolved == Some(pending.request_id) { SessionInput::Dropped { request_id, attempt_id } } else { input }
    }

    /// The pair went out once before the restart: the send counts.
    fn start_calling_again(&mut self, pending: PendingCall, fx: &mut Vec<SessionEffect>) {
        if self.sendable(&pending) {
            self.request_http(pending, 1, fx);
        } else {
            self.phase = SessionPhase::Calling { pending, attempts: 1, phase: AttemptPhase::WaitingNetwork };
        }
    }

    /// The direct caller of an authentication call left after its first request: the active request is the restored one, its answer reaches the recovery once. A held answer awaiting publication moves to the published recovery answer.
    pub(super) fn leave_to_recovery(&mut self, reply: ReplyId) {
        if self.after_publish.as_ref().is_some_and(|held| held.reply == reply && held.authentication) {
            if let Some(AnswerAfterPublish { result: Ok(body), wait: PublishWait::Identity { pending_authentication }, .. }) = self.after_publish.take() { self.resume_published = Some((body, pending_authentication)); }
            return;
        }
        let (epoch, floor) = (self.epoch, self.restore_floor);
        let (SessionPhase::Persisting { pending, .. } | SessionPhase::Calling { pending, .. } | SessionPhase::Landing { pending, .. }) = &mut self.phase else { return };
        let resumable = pending.reply == Some(reply) && pending.author.is_none() && pending.owner.is_none() && self.actions.contains_key(&pending.path) && pending.epoch == epoch && epoch >= floor;
        if !resumable || self.restored_active.is_some() { return; }
        pending.reply = None;
        self.restored_active = Some(pending.request_id);
    }

    pub(super) fn start_restored(&mut self, fx: &mut Vec<SessionEffect>) -> bool {
        if let Some(pending) = self.restored_direct.take() {
            self.restored_active = Some(pending.request_id);
            self.start_calling(pending, fx);
            return true;
        }
        if let Some(pending) = self.restored_transfer.take() {
            self.start_calling_again(pending, fx);
            return true;
        }
        let Some(pending) = self.restored_detached.take() else { return false };
        self.start_calling(pending, fx);
        true
    }

    /// A pair held for the transfer that owned it before the restart: Session sends it itself and the answer goes to that transfer.
    pub(super) fn drive_held_transfer(&mut self, fx: &mut Vec<SessionEffect>) {
        let SessionPhase::PendingHeld { pending, .. } = self.phase.clone() else { return };
        if !matches!(pending.owner, Some(MutateOwner::Transfer { .. } | MutateOwner::Orphan { .. })) || pending.reply.is_some() { return; }
        let author = self.restored_transfer.take().filter(|restored| restored.request_id == pending.request_id).and_then(|restored| restored.author).unwrap_or(TRANSFER_AUTHOR);
        self.start_calling_again(PendingCall { author: Some(author), ..pending }, fx);
    }

    /// A state that keeps the restored pair of a transfer and does not drive it answers the author with the outcome of its `Mutate` row, once: the pair stays saved.
    pub(super) fn answer_stored_transfer(&mut self, fx: &mut Vec<SessionEffect>) {
        if !self.restore_ready { return; }
        let error = match &self.phase {
            SessionPhase::SecretMismatch => SessionError::StateLost,
            SessionPhase::Blocked { reason, .. } => blocked_error(*reason),
            _ => return,
        };
        let Some(pending) = self.restored_transfer.take() else { return };
        author_error_retained(fx, pending.author.unwrap_or(TRANSFER_AUTHOR), pending.request_id, ErrorClass::Permanent, error, true);
    }

    pub(super) fn resume_finish(&mut self, pending: &PendingCall, result: SessionAnswer, fx: &mut Vec<SessionEffect>) { self.resume_finish_retained(pending, result, false, fx); }

    pub(super) fn resume_finish_retained(&mut self, pending: &PendingCall, result: SessionAnswer, pending_retained: bool, fx: &mut Vec<SessionEffect>) {
        let kind = if pending_retained && result.is_err() { None } else { self.answer_kind.take() };
        if self.restored_active == Some(pending.request_id) {
            self.deliver_resume(result, fx);
        } else { finish_retained(fx, pending, result, pending_retained, kind); }
    }

    pub(super) fn deliver_resume(&mut self, result: SessionAnswer, fx: &mut Vec<SessionEffect>) {
        self.restored_active = None;
        let saved = std::mem::take(&mut self.resume_landing_saved);
        if self.resume_waiters.is_empty() || (!saved && self.restored_answer.is_some()) {
            if saved { self.restored_answer = Some(RestoredAnswer::Saved(result)); }
            else {
                let batch = self.batch();
                fx.push(SessionEffect::CommitResumeAnswer { batch, epoch: self.epoch, answer: Some(result.clone()) });
                self.resume_saving = Some((batch, result));
            }
        }
        else if saved {
            self.restored_answer = Some(RestoredAnswer::Saved(result));
            let waiters = std::mem::take(&mut self.resume_waiters);
            self.take_resume(waiters, fx);
        }
        else {
            for (index, id) in self.resume_waiters.drain(..).enumerate() {
                fx.push(SessionEffect::ResumeReply { id, answer: if index == 0 { result.clone().map(Some) } else { Ok(None) } });
            }
        }
    }

    fn deliver_local_resume(&mut self, error: SessionError, fx: &mut Vec<SessionEffect>) {
        self.restored_active = None;
        self.resume_landing_saved = false;
        if self.resume_waiters.is_empty() { self.restored_answer = Some(RestoredAnswer::Local(error)); }
        else {
            for (index, id) in self.resume_waiters.drain(..).enumerate() {
                fx.push(SessionEffect::ResumeReply { id, answer: if index == 0 { Err(error.clone()) } else { Ok(None) } });
            }
        }
    }

    pub(super) fn take_resume(&mut self, waiters: Vec<ReplyId>, fx: &mut Vec<SessionEffect>) {
        let batch = self.batch();
        self.resume_taking = Some((batch, waiters));
        fx.push(SessionEffect::CommitResumeAnswer { batch, epoch: self.epoch, answer: None });
    }

    pub(super) fn end_resume(&mut self, error: SessionError, fx: &mut Vec<SessionEffect>) {
        if let Some((_, waiters)) = self.resume_taking.take() {
            for id in waiters { fx.push(SessionEffect::ResumeReply { id, answer: Err(error.clone()) }); }
        }
        self.resume_saving = None;
        self.resume_landing_saved = false;
        self.restored_answer = None;
        self.restored_active = None;
        self.resume_published = None;
        self.resume_clearing = None;
        for id in self.resume_waiters.drain(..) { fx.push(SessionEffect::ResumeReply { id, answer: Err(error.clone()) }); }
    }

    pub(super) fn report_failed(&mut self, fx: &mut Vec<SessionEffect>) {
        if self.failed_batch.take().is_some() { fx.push(SessionEffect::ExecutorFailed); }
    }

    /// A numbered pair whose HTTP executor failed: its landing confirms nothing about the server.
    pub(super) fn retains(&self, pending: &PendingCall) -> bool { self.failed_batch.is_some() && pending.class != OperationClass::Sessionless }

    pub(super) fn land(&mut self, pending: PendingCall, answer: SessionAnswer, identity: Option<Digest>, sequence: Option<u64>, server_ended: bool, fx: &mut Vec<SessionEffect>) {
        let erase_session = server_ended || login_failed(&pending, &answer, server_ended);
        let accepted = answer.is_ok() && sequence == Some(pending.sequence) && !erase_session && pending.author.is_none() && pending.owner.is_none();
        let authentication = match self.actions.get(&pending.path) {
            Some(AuthenticationAction::Challenge) if accepted && pending.class == OperationClass::Login && identity.is_some() => Some(true),
            Some(AuthenticationAction::Confirmation) if accepted && (identity.is_some() || self.credential.is_some()) => Some(false),
            _ => None,
        };
        self.commit_landing(pending, answer, identity, sequence, server_ended, authentication, fx);
    }

    /// The landing write of an answer; a repeat after a refused write carries the same `authentication`.
    pub(super) fn commit_landing(&mut self, pending: PendingCall, answer: SessionAnswer, identity: Option<Digest>, sequence: Option<u64>, server_ended: bool, authentication: Option<bool>, fx: &mut Vec<SessionEffect>) {
        let batch = self.batch();
        let taken_back = matches!(self.direct, Withdrawal::OperationWithdrawing { req_id, .. } if req_id == pending.request_id);
        let record = pending.author.filter(|_| !taken_back).map(|_| (pending.request_id, answer.clone()));
        let retain = self.retains(&pending);
        let erase_session = !retain && (server_ended || login_failed(&pending, &answer, server_ended));
        self.resume_landing_saved = self.restored_active == Some(pending.request_id) && (self.resume_waiters.is_empty() || pending.class == OperationClass::Login || self.restored_answer.is_some()) && !server_ended;
        let resume_answer = self.resume_landing_saved.then(|| answer.clone());
        let login_body = (pending.class == OperationClass::Login && identity.is_some() && sequence.is_some() && !erase_session).then(|| answer.as_ref().ok().cloned()).flatten();
        fx.push(SessionEffect::CommitLanding { batch, request_id: pending.request_id, epoch: pending.epoch, digest: identity, sequence, answer: record, resume_answer, login_body, authentication, erase_session, end_journal: server_ended && pending.class != OperationClass::Login, retain });
        self.phase = SessionPhase::Landing { pending, batch, writing: true, answer, identity, sequence, server_ended, authentication };
    }

    /// Asks for the due config fetch while the network serves ordinary requests.
    pub(super) fn refresh_due_config(&mut self, fx: &mut Vec<SessionEffect>) {
        if self.config_due && self.online == Some(true) && self.ordinary {
            self.config_due = false;
            fx.push(SessionEffect::RefreshConfig);
        }
    }

    /// The deferred answer of a taken back operation, once: whatever ends the wait takes it.
    pub(super) fn answer_withdrawal(&mut self, withdrawn: bool, fx: &mut Vec<SessionEffect>) {
        let Withdrawal::OperationWithdrawing { epoch, op_id, req_id, transfer } = self.direct else { return };
        self.direct = Withdrawal::None;
        fx.push(SessionEffect::Withdrawn { epoch, op_id, req_id, transfer, withdrawn });
    }

    /// The store refused the write of the pair or the landing with `Storage`: the same write repeats on the `Tick` of this timer.
    pub(super) fn write_refused(&mut self, fx: &mut Vec<SessionEffect>) {
        self.write_failures += 1;
        if let SessionPhase::Persisting { writing, .. } | SessionPhase::Landing { writing, .. } = &mut self.phase { *writing = false; }
        fx.push(SessionEffect::ScheduleTick { attempts: self.write_failures });
    }

    /// The store gave an outcome of the write other than `Storage`.
    pub(super) fn write_settled(&mut self) {
        self.write_failures = 0;
    }

    pub(super) fn clearing(&mut self, call: Option<Queued>, reason: Option<SessionAnswer>, after: AfterClear, fx: &mut Vec<SessionEffect>) {
        let op = self.secret_op();
        fx.push(SessionEffect::ClearSecret { secret_op_id: op });
        self.phase = SessionPhase::ClearingSecret { call, reason, op, after };
    }

    pub(super) fn drained(&mut self, fx: &mut Vec<SessionEffect>) {
        self.refuse_queue(fx, SessionError::Closed);
        self.held = None;
        self.restored_direct = None;
        self.restored_detached = None;
        self.restored_transfer = None;
        self.direct = Withdrawal::None;
        self.phase = SessionPhase::Closed;
        self.write_settled();
        if self.resume_taking.is_none() { fx.push(SessionEffect::Drained(Drained { owner: "session" })); }
    }

    pub(super) fn answer_publication(&mut self, fx: &mut Vec<SessionEffect>, epoch: Epoch, state: PublishedState, identity: Option<Digest>) {
        if let Some((body, pending)) = self.resume_published.take() {
            let digest = self.credential.as_ref().map(|credential| credential.digest);
            if state == PublishedState::Session && identity.is_some() && identity == digest && self.published_pending == pending { self.deliver_resume(Ok(body), fx); }
            else if matches!(state, PublishedState::StorageFailed | PublishedState::EndingFailed) { self.deliver_local_resume(SessionError::Storage("the session could not be saved".into()), fx); }
            else if state == PublishedState::Ending { self.deliver_local_resume(SessionError::NoSession, fx); }
            else { self.resume_published = Some((body, pending)); }
        }
        let Some(held) = self.after_publish.take() else { return };
        let digest = self.credential.as_ref().map(|credential| credential.digest);
        let failed = matches!(state, PublishedState::StorageFailed | PublishedState::EndingFailed);
        match held.wait {
            _ if failed => reply(fx, held.reply, Err(SessionError::Storage("the session could not be saved".into()))),
            PublishWait::Identity { pending_authentication } if state == PublishedState::Session && identity.is_some() && identity == digest && self.published_pending == pending_authentication => reply(fx, held.reply, held.result),
            PublishWait::Identity { .. } if state == PublishedState::Ending => reply(fx, held.reply, Err(SessionError::NoSession)),
            PublishWait::EpochAfter(ended) if matches!(state, PublishedState::Session | PublishedState::NoSession) && epoch > ended => reply(fx, held.reply, held.result),
            _ => self.after_publish = Some(held),
        }
    }

    pub(super) fn adopt_epoch(&mut self, epoch: Epoch) {
        if let Some(pending) = self.restored_direct.as_mut().or(self.restored_detached.as_mut()).or(self.restored_transfer.as_mut()) { pending.epoch = epoch; }
        if let SessionPhase::PendingHeld { pending, .. } | SessionPhase::Calling { pending, .. } = &mut self.phase { pending.epoch = epoch; }
    }

    pub(super) fn current(&self, epoch: Epoch) -> bool { epoch >= self.epoch && epoch >= self.restore_floor }

    /// A signed-in call waits for the publication that confirms its credential.
    pub(super) fn awaits_publication(&self) -> bool { self.after_publish.is_some() || self.resume_published.is_some() }

    pub(super) fn queue_mutate(&mut self, queued: Queued) {
        let Queued::Mutate { req_id, .. } = &queued else { return };
        if !self.queue.iter().any(|entry| matches!(entry, Queued::Mutate { req_id: seen, .. } if seen == req_id)) { self.queue.push_back(queued); }
    }

}

pub(crate) fn pair_bodies(body: String) -> (String, Option<String>) {
    match crate::transport::encrypted::hash_only(&body) {
        Some(hash_only) => (hash_only, Some(body)),
        None => (body, None),
    }
}

/// What the write receipt in an answer says about a receipted pair.
pub(super) enum Receipted {
    /// The server never ran the write: the replacement pair to send.
    Renumber(PendingCall),
    /// The server settled the write at `sequence` and gives no result.
    Settle { sequence: u64, error: SessionError },
}

/// Reads the receipt evidence of the answer to the attempt in flight; `None` leaves the answer to the ordinary rules.
/// A conflict counts only without a sequence of its own, a spent answer only for a repeated pair at its own number.
pub(super) fn receipted(pending: &PendingCall, returned: Option<i64>, refusal: Option<crate::transport::SessionCode>, answer: &str) -> Option<Receipted> {
    if pending.class != OperationClass::Authenticated { return None; }
    let (_, repeat) = held_receipt(&pending.body)?;
    let answer: serde_json::Value = serde_json::from_str(answer).ok()?;
    let cursor = answer.get("serverSequence");
    let sequence = match (refusal, returned) {
        (Some(crate::transport::SessionCode::SequenceConflict), None) => cursor?.as_u64().filter(|cursor| *cursor >= pending.sequence && *cursor < i64::MAX as u64)?,
        (None, Some(returned)) if repeat && u64::try_from(returned) == Ok(pending.sequence) => {
            if cursor.is_some_and(|cursor| cursor.as_u64() != Some(pending.sequence)) { return None; }
            if ["data", "error", "errors"].iter().any(|key| answer.get(key).is_some_and(|value| !value.is_null())) { return None; }
            pending.sequence
        }
        _ => return None,
    };
    let error = match answer["receipt"].as_str()? {
        "none" if refusal.is_some() => return renumbered(pending, sequence).map(Receipted::Renumber),
        "done" => SessionError::CompletedWithoutData { receipt_ids: answer["receiptIds"].as_array()?.iter().map(|id| id.as_str().map(str::to_string)).collect::<Option<_>>()? },
        "unknown" => SessionError::Unconfirmed,
        _ => return None,
    };
    Some(Receipted::Settle { sequence, error })
}

/// The same write at the number after the server cursor, at most 3 times in a row.
fn renumbered(pending: &PendingCall, cursor: u64) -> Option<PendingCall> {
    if pending.renumberings >= 3 { return None; }
    let document = match &pending.document { Some(document) => Some(repeated(document)?), None => None };
    Some(PendingCall { sequence: cursor + 1, body: repeated(&pending.body)?, document, renumberings: pending.renumberings + 1, ..pending.clone() })
}

/// A body with a complete write receipt, and its `repeat` flag.
fn held_receipt(body: &str) -> Option<(serde_json::Value, bool)> {
    let body: serde_json::Value = serde_json::from_str(body).ok()?;
    let receipt = body.get("receipt")?;
    let named = |key: &str| receipt[key].as_str().is_some_and(|value| !value.is_empty());
    if !named("id") || !named("epoch") { return None; }
    let repeat = receipt["repeat"].as_bool()?;
    Some((body, repeat))
}

fn repeated(body: &str) -> Option<String> {
    let (mut body, _) = held_receipt(body)?;
    body["receipt"]["repeat"] = true.into();
    Some(body.to_string())
}
