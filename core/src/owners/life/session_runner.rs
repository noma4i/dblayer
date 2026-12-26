//! Executor of the effects of Session: the HTTP exchange of `Exchange` (encoding only), the random credential,
//! the `CredentialStore` calls and the writes of `encrypted_*` that go to Store as batches by value. It does IO and returns the result as an input; it takes no transition.

use std::collections::HashMap;
use std::sync::mpsc::{Receiver, Sender};
use std::sync::Arc;

use serde_json::Value;
use tokio::task::AbortHandle;

use super::{LifeReply, Wiring};
use crate::owners::contract::{BatchAuthor, RejectReason, Rejected, ReplyId, RequestId};
use crate::owners::lifecycle::{LifecycleInput, Peer};
use crate::owners::network::NetworkInput;
use crate::owners::session::{secret_id, stored_answer, AttemptId, Credential, OperationClass, PendingCall, SecretState, SessionCalls, SessionEffect, SessionError, SessionInput};
use crate::owners::store::{StoreBatch, StoreInput, StoreOp};
use crate::runtime::{Back, EffectRunner, EpochStamp, OutcomeId};
use crate::transport::encrypted::credential::{dropped_pending, stored_answers, stored_pending, stored_session, Secret};
use crate::transport::encrypted::exchange::{digest_of, Exchange};
use crate::transport::{classify_answer, AnswerKind, WireOutcome};
use crate::store::Store;
use crate::transport::encrypted::jwe::random_token;
use crate::transport::encrypted::CredentialSlot;
use crate::transport::{NetworkPurpose, TransportError};

pub(super) fn session_erasure_ops(remove_pending: bool, end_journal: bool) -> Vec<StoreOp> {
    let mut ops = vec![StoreOp::EraseSession];
    if remove_pending { ops.push(StoreOp::RemovePending); }
    if end_journal { ops.push(StoreOp::JournalSessionEnd); }
    ops
}

struct Wire {
    id: String,
    key: String,
    cut: u64,
}

enum SecretFailure {
    Lost,
    Store,
}

pub(super) struct SessionRunner {
    wiring: Arc<Wiring>,
    exchange: Arc<Exchange>,
    secret: Arc<Secret>,
    store: Arc<Store>,
    account_path: Option<String>,
    seal: Arc<crate::owners::session_seal::SealConfig>,
    executor: tokio::runtime::Handle,
    running: HashMap<AttemptId, AbortHandle>,
    /// The only config fetch in flight: a later request joins it, `Drained` cancels it.
    refresh: Option<AbortHandle>,
    /// The identity of a credential to its full digest.
    digests: HashMap<u64, String>,
    /// The generated secrets that `StoreSecret` has not written yet, by identity.
    generated: HashMap<u64, String>,
    /// The credentials generated off the owner threads reach the maps above through this channel before the owner hears of them.
    minted: Receiver<(u64, String, String)>,
    mint: Sender<(u64, String, String)>,
    wires: HashMap<RequestId, Wire>,
    operations: HashMap<RequestId, i64>,
    /// The sessionless requests that went out once: a repeat is a new request on the wire, the server refuses the old id as replayed.
    sent: std::collections::HashSet<RequestId>,
    /// The requests that went out while a `requests` stream was open: a second attempt is a retry.
    requested: std::collections::HashSet<RequestId>,
}

/// What the stored rows and the secret give to the owner and its executor at open.
pub(crate) struct Restored {
    pub credential: Option<Credential>,
    pub pending: Option<PendingCall>,
    pub dropped_pending: bool,
    pub answers: std::collections::BTreeMap<RequestId, crate::owners::session::StoredAnswer>,
    pub resume_answer: Option<crate::owners::session::SessionAnswer>,
    pub secret: SecretState,
    pub restore_error: Option<String>,
    pub unowned_pending: bool,
    wire: Option<(RequestId, Wire)>,
    digest: Option<(u64, String)>,
}

impl Restored {
    /// Every request id of a stored pair or answer is spent: the counter of the process passes it before the first issue.
    pub(crate) fn spend_request_ids(&self) {
        for request_id in self.pending.iter().map(|pending| pending.request_id).chain(self.answers.keys().copied()) { crate::owners::contract::seen_request_id(request_id); }
    }
}

impl SessionRunner {
    pub fn new(wiring: Arc<Wiring>, (exchange, secret, store): (Arc<Exchange>, Arc<Secret>, Arc<Store>), seal: Arc<crate::owners::session_seal::SealConfig>, executor: tokio::runtime::Handle, restored: &Restored, account_path: Option<String>) -> Self {
        let wires = restored.wire.iter().map(|(request_id, wire)| (*request_id, Wire { id: wire.id.clone(), key: wire.key.clone(), cut: wiring.gate.cut() })).collect();
        let digests = restored.digest.iter().cloned().collect();
        let (mint, minted) = std::sync::mpsc::channel();
        let operations = restored.pending.iter().filter_map(|pending| match pending.owner { Some(crate::transport::RequestOwner::Operation { seq }) => Some((pending.request_id, seq)), _ => None }).collect();
        Self { wiring, exchange, secret, store, account_path, seal, executor, running: HashMap::new(), refresh: None, digests, generated: HashMap::new(), minted, mint, wires, operations, sent: Default::default(), requested: Default::default() }
    }

    /// What `Open` of the owner takes: the rows and what `CredentialStore.get` found.
    pub fn stored(exchange: &Exchange, secret: &Secret, store: &Store) -> Result<Restored, TransportError> {
        let secret = match crate::blocking::blocking_unit(|| secret.slot().get()) {
            Ok(Some(secret)) => crate::store::identity_of(&digest_of(&secret)).map_or(SecretState::Missing, SecretState::Present),
            Ok(None) => SecretState::Missing,
            Err(error) => SecretState::Error(error.to_string()),
        };
        match Self::rows(exchange, store) {
            Ok(rows) => Ok(Restored { secret, ..rows }),
            Err(error) => {
                let session = stored_session(store)?;
                let credential = session.as_ref().map(|session| {
                    let sequence = u64::try_from(session.sequence).map_err(|_| TransportError::Decode(format!("the stored session has the sequence {}", session.sequence)))?;
                    Ok::<_, TransportError>(crate::store::identity_of(&session.credential_digest).map(|digest| Credential { digest, sequence }))
                }).transpose()?.flatten();
                let unowned_pending = store.read_locked(crate::store::session_state::unowned_pending).map_err(|error| TransportError::Network(format!("session storage: {error}")))?;
                Ok(Restored { credential, pending: None, dropped_pending: false, answers: Default::default(), resume_answer: None, secret, restore_error: Some(error.to_string()), unowned_pending, wire: None, digest: None })
            }
        }
    }

    /// The stored `encrypted_session`, `encrypted_pending` and `encrypted_answer`: the snapshot of `ReadIntents` reads no secret.
    pub(super) fn rows(exchange: &Exchange, store: &Store) -> Result<Restored, TransportError> {
        let session = stored_session(store)?;
        let credential = match &session {
            Some(session) => {
                let sequence = u64::try_from(session.sequence).map_err(|_| TransportError::Decode(format!("the stored session has the sequence {}", session.sequence)))?;
                crate::store::identity_of(&session.credential_digest).map(|digest| Credential { digest, sequence })
            }
            None => None,
        };
        let secret = SecretState::Missing;
        let answers = stored_answers(store)?;
        let resume_answer = store.read_locked(crate::store::session_state::resume_answer).map_err(|error| TransportError::Network(format!("session storage: {error}")))?;
        let dropped_pending = dropped_pending(store)?;
        let row = if dropped_pending { None } else { stored_pending(store)? };
        let Some(row) = row else {
            return Ok(Restored { credential, pending: None, dropped_pending, answers, resume_answer, secret, restore_error: None, unowned_pending: false, wire: None, digest: None });
        };
        let sequence = u64::try_from(row.sequence).map_err(|_| TransportError::Decode(format!("the stored pending has the sequence {}", row.sequence)))?;
        let sessionless = row.credential_digest.is_empty();
        let first_sign_in = !sessionless && sequence == 1 && credential.as_ref().is_some_and(|credential| credential.sequence == 0);
        let identity = first_sign_in.then(|| crate::store::identity_of(&row.credential_digest)).flatten();
        let operations = exchange.session_operations();
        let operation = operations.iter().find(|def| def.path == row.path && row.owner.is_none()).map_or_else(String::new, |def| def.name.clone());
        let class = if sessionless { OperationClass::Sessionless } else if row.path == exchange.logout_path() { OperationClass::Logout } else if first_sign_in { OperationClass::Login } else { OperationClass::Authenticated };
        let request_id = row.req_id;
        let pending = PendingCall {
            request_id,
            sequence,
            class,
            operation,
            path: row.path,
            body: row.body,
            document: row.document,
            credential: identity,
            purpose: u8::from(row.purpose == NetworkPurpose::Transfer),
            author: row.owner.as_ref().and_then(crate::owners::session::author_of),
            owner: row.owner,
            epoch: 0,
            reply: None,
            renumberings: row.renumberings,
        };
        let digest = identity.map(|identity| (identity, row.credential_digest));
        let unowned_pending = pending.author.is_none();
        Ok(Restored { credential, pending: Some(pending), dropped_pending: false, answers, resume_answer, secret, restore_error: None, unowned_pending, wire: Some((request_id, Wire { id: row.request_id, key: row.response_key, cut: 0 })), digest })
    }

    fn take_minted(&mut self) {
        while let Ok((identity, digest, secret)) = self.minted.try_recv() {
            self.digests.insert(identity, digest);
            self.generated.insert(identity, secret);
        }
    }

    fn commit(&self, batch: u64, epoch: u64, ops: Vec<StoreOp>) {
        self.wiring.to_store(StoreInput::Commit(StoreBatch { author: BatchAuthor::Session, id: batch, stamp: crate::runtime::EpochStamp::Epoch(epoch), rows: Vec::new(), intents: 1, credential: None, ops }));
    }

    /// Writes the pair with `wire`. The wire is kept before anything can fail: the retry of a refused write continues it.
    fn commit_pending(&mut self, (batch, epoch): (u64, u64), pending: PendingCall, session: Option<u64>, wire: Wire, back: &Back<SessionCalls>) {
        let (wire_id, response_key) = (wire.id.clone(), wire.key.clone());
        self.wires.clear();
        self.wires.insert(pending.request_id, wire);
        let credential_digest = match self.digest_for(&pending) {
            Ok(digest) => digest,
            Err(error) => return back.reply(EpochStamp::Control, SessionInput::Rejected(Rejected { batch, reason: RejectReason::Storage(error.to_string()) })),
        };
        let mut ops = vec![StoreOp::Pending { pending: pending.clone(), credential_digest: credential_digest.clone(), wire_id, response_key }];
        if session.is_some() { ops.push(StoreOp::Session { digest: Some(credential_digest), sequence: Some(0) }); }
        else if pending.renumberings > 0 { ops.push(StoreOp::Session { digest: None, sequence: Some(pending.sequence - 1) }); }
        self.operations.clear();
        if let Some(crate::transport::RequestOwner::Operation { seq }) = pending.owner { self.operations.insert(pending.request_id, seq); }
        self.commit(batch, epoch, ops);
    }

    fn digest_for(&self, pending: &PendingCall) -> Result<String, TransportError> {
        if pending.class == OperationClass::Sessionless {
            return Ok(String::new());
        }
        match pending.credential {
            Some(identity) => self.digests.get(&identity).cloned().ok_or_else(|| TransportError::Decode(format!("no digest for the identity {identity}"))),
            None => Ok(stored_session(&self.store)?.map_or_else(String::new, |session| session.credential_digest)),
        }
    }

    /// The IO of the secret runs off the thread of the owners: the result comes back as an input with the same `secret_op_id`.
    fn off_thread(&self, back: &Back<SessionCalls>, id: crate::runtime::EffectId, work: impl FnOnce() -> SessionInput + Send + 'static) {
        let back = back.clone();
        let watch = back.watch(id);
        let launch = self.wiring.handle.launch();
        drop(crate::task::spawn_blocking_on(&self.executor, Some(launch), move || {
            let _watch = watch;
            back.reply(EpochStamp::Control, work());
        }));
    }

}

/// The bodies of a new pair of an offline operation or an upload step with its write receipt; `None` when the pair keeps its bytes.
fn receipted_bodies(exchange: &Exchange, store: &Store, pending: &PendingCall) -> Result<Option<(String, Option<String>)>, SessionError> {
    use crate::transport::RequestOwner;
    let operation = match pending.owner {
        Some(RequestOwner::Operation { seq }) => Some(seq),
        Some(RequestOwner::Transfer { .. } | RequestOwner::Orphan { .. }) => None,
        _ => return Ok(None),
    };
    let failed = |detail: String| SessionError::Storage(detail);
    if let Some(seq) = operation {
        let consented = store.read_disk(|connection| {
            let Some(frozen) = crate::store::operation::read_value(connection, seq, "receipt")?.filter(|frozen| frozen["receipt"]["repeat"] == true) else { return Ok(None) };
            Ok(Some((frozen, crate::store::operation::client_mutation_id(connection, seq)?)))
        }).map_err(|error| failed(error.to_string()))?;
        if let Some((frozen, key)) = consented {
            if frozen["receipt"]["id"] != key.as_str() { return Err(failed(format!("the kept receipt of the operation {seq} is not its idempotency key"))); }
            return Ok(Some(crate::owners::session::pair_bodies(frozen.to_string())));
        }
    }
    let mut body: Value = serde_json::from_str(pending.document.as_ref().unwrap_or(&pending.body)).map_err(|error| failed(error.to_string()))?;
    let inserted = exchange.receipted(&mut body, || {
        let Some(seq) = operation else { return Ok(uuid::Uuid::new_v4().to_string()) };
        let id = store.read_disk(|connection| Ok(crate::store::operation::client_mutation_id(connection, seq)?)).map_err(|error| failed(error.to_string()))?;
        if id.is_empty() { return Err(failed(format!("the operation {seq} has no idempotency key"))); }
        Ok(id)
    })?;
    Ok(inserted.then(|| crate::owners::session::pair_bodies(body.to_string())))
}

/// The secret the request is signed with: the stored one when its digest is the expected one. The read runs off the owner threads.
fn secret_for(credentials: &dyn CredentialSlot, expected: Option<&str>) -> Result<Option<String>, SecretFailure> {
    let Some(expected) = expected else { return Ok(None) };
    match crate::blocking::blocking_unit(|| credentials.get()).map_err(|_| SecretFailure::Store)? {
        Some(secret) if digest_of(&secret) == expected => Ok(Some(secret)),
        _ => Err(SecretFailure::Lost),
    }
}

pub(super) fn session_input(request_id: RequestId, attempt_id: AttemptId, _logout: bool, sequenced: bool, has_document: bool, result: Result<crate::transport::encrypted::Answer, TransportError>) -> SessionInput {
    match result {
        Ok(answer) => {
            let kind = classify_answer(&WireOutcome::Answer { sequence: answer.sequence, body: answer.body.clone() }, sequenced, has_document);
            let refusal = match kind { AnswerKind::Refused { code } | AnswerKind::NotConsumed { code } | AnswerKind::PermanentSession { code } => Some(code), _ => None };
            if matches!(kind, AnswerKind::Revoked) {
                return SessionInput::Revoked { request_id, attempt_id, body: answer.body.to_string(), author_ref: None, epoch: 0 };
            }
            SessionInput::Response { request_id, attempt_id, body: answer.body.to_string(), sequence: answer.sequence, refusal, kind }
        }
        Err(TransportError::Security { code, detail }) => SessionInput::HttpError { request_id, attempt_id, temporary: false, auth: false, status: 0, too_large: None, security: Some((code, detail)), body: None },
        Err(TransportError::Http { status: 401, .. }) => SessionInput::HttpError { request_id, attempt_id, temporary: false, auth: true, status: 0, too_large: None, security: None, body: None },
        Err(TransportError::Decode(_)) if matches!(classify_answer(&WireOutcome::Unreadable, sequenced, has_document), AnswerKind::Unknown) => SessionInput::Dropped { request_id, attempt_id },
        Err(error) if matches!(&error, TransportError::Http { status, .. } if matches!(classify_answer(&WireOutcome::Status(*status), sequenced, has_document), AnswerKind::Permanent { .. })) || matches!(error, TransportError::RequestTooLarge { .. } | TransportError::Decode(_) | TransportError::Graphql { .. } | TransportError::GraphqlAnswer { .. } | TransportError::Storage(_) | TransportError::Internal(_)) => {
            let (status, too_large) = match &error {
                TransportError::Http { status, .. } => (*status, None),
                TransportError::RequestTooLarge { size, limit } => (0, Some((*size, *limit))),
                _ => (0, None),
            };
            SessionInput::HttpError { request_id, attempt_id, temporary: false, auth: false, status, too_large, security: None, body: None }
        }
        Err(TransportError::Interrupted(_)) => SessionInput::Dropped { request_id, attempt_id },
        Err(TransportError::ResponseTooLarge { limit }) => SessionInput::AnswerTooLarge { request_id, attempt_id, limit },
        Err(TransportError::Http { status, .. }) => SessionInput::HttpError { request_id, attempt_id, temporary: true, auth: false, status, too_large: None, security: None, body: None },
        Err(_) => SessionInput::HttpError { request_id, attempt_id, temporary: true, auth: false, status: 0, too_large: None, security: None, body: None },
    }
}

impl EffectRunner<SessionCalls> for SessionRunner {
    fn run(&mut self, _stamp: EpochStamp, effect: SessionEffect, back: &Back<SessionCalls>) {
        let control = EpochStamp::Control;
        self.take_minted();
        match effect {
            SessionEffect::SealProbe { seal_id, pending, credential } => {
                let (seal, credentials) = (self.seal.clone(), self.secret.slot());
                let (exchange, store) = (self.exchange.clone(), self.store.clone());
                self.off_thread(back, crate::owners::session::seal_id(seal_id), move || {
                    let sealed = receipted_bodies(&exchange, &store, &pending).and_then(|bodies| {
                        let mut pending = pending;
                        if let Some((body, document)) = &bodies { pending.body = body.clone(); pending.document = document.clone(); }
                        seal.probe(credentials.as_ref(), credential, &pending).map(|size| (size, bodies))
                    });
                    match sealed {
                        Ok((size, bodies)) => SessionInput::Sealed { seal_id, size, bodies },
                        Err(error) => SessionInput::SealFailed { seal_id, error },
                    }
                });
            }
            SessionEffect::GenerateCredential { secret_op_id } => {
                let mint = self.mint.clone();
                self.off_thread(back, secret_id(0, secret_op_id), move || {
                    let secret = random_token();
                    let digest = digest_of(&secret);
                    let Some(identity) = crate::store::identity_of(&digest) else { return SessionInput::SecretStored { secret_op_id, ok: false } };
                    let _ = crate::lock::effect(|| mint.send((identity, digest, secret)));
                    SessionInput::CredentialGenerated { secret_op_id, credential: identity }
                });
            }
            SessionEffect::StoreSecret { credential, secret_op_id } => {
                let (secret, credentials) = (self.generated.remove(&credential), self.secret.slot());
                self.off_thread(back, secret_id(1, secret_op_id), move || {
                    let ok = secret.is_some_and(|secret| credentials.set(&secret).is_ok());
                    SessionInput::SecretStored { secret_op_id, ok }
                });
            }
            SessionEffect::ClearSecret { secret_op_id } => {
                let secret = self.secret.clone();
                self.off_thread(back, secret_id(2, secret_op_id), move || SessionInput::SecretCleared { secret_op_id, ok: secret.erase().is_ok() });
            }
            SessionEffect::ReadSecret { secret_op_id } => {
                let credentials = self.secret.slot();
                self.off_thread(back, secret_id(3, secret_op_id), move || {
                    let read = match credentials.get() {
                        Ok(Some(secret)) => crate::store::identity_of(&digest_of(&secret)).map_or(SecretState::Missing, SecretState::Present),
                        Ok(None) => SecretState::Missing,
                        Err(error) => SecretState::Error(error.to_string()),
                    };
                    SessionInput::SecretRead { secret_op_id, read }
                });
            }
            SessionEffect::CommitPending { batch, epoch, pending, session } => {
                let wire = Wire { id: uuid::Uuid::new_v4().to_string(), key: random_token(), cut: self.wiring.gate.cut() };
                self.commit_pending((batch, epoch), pending, session, wire, back);
            }
            SessionEffect::ContinuePending { batch, epoch, pending, session } => {
                let Some(wire) = self.wires.remove(&pending.request_id) else {
                    return back.reply(control, SessionInput::Rejected(Rejected { batch, reason: RejectReason::Storage("the pending request has no wire identity".into()) }));
                };
                self.commit_pending((batch, epoch), pending, session, wire, back);
            }
            SessionEffect::CommitLanding { batch, request_id, epoch, digest, sequence, answer, resume_answer, login_body, authentication, erase_session, end_journal, retain } => {
                let identity = digest;
                let digest = match digest.map(|identity| self.digests.get(&identity).cloned().ok_or(identity)).transpose() {
                    Ok(digest) => digest,
                    Err(identity) => return back.reply(control, SessionInput::Rejected(Rejected { batch, reason: RejectReason::Storage(format!("no digest for the identity {identity}")) })),
                };
                self.sent.remove(&request_id);
                self.requested.remove(&request_id);
                match identity {
                    Some(identity) => self.digests.retain(|current, _| *current == identity),
                    None if erase_session => self.digests.clear(),
                    None => {}
                }
                let mut ops = if retain { vec![StoreOp::ReleasePendingOwner { request_id }] } else if erase_session { session_erasure_ops(true, end_journal) } else if digest.is_none() && sequence.is_none() { vec![StoreOp::RemovePending] } else { { let mut ops = vec![StoreOp::Session { digest: digest.clone(), sequence }]; ops.extend(authentication.map(|pending| StoreOp::SetSessionAuthentication { pending })); ops.push(StoreOp::RemovePending); ops } };
                if let (Some(path), Some(body)) = (&self.account_path, login_body) {
                    use sha2::{Digest, Sha256};
                    let scalar = serde_json::from_str::<Value>(&body).ok().and_then(|body| crate::owners::read::codec::root_value(&body, path).and_then(|value| match value {
                        Value::String(text) if !text.is_empty() => Some(value.to_string()),
                        Value::Number(number) if number.is_i64() || number.is_u64() => Some(value.to_string()),
                        _ => None,
                    }));
                    if let (Some(scalar), Some(credential_digest)) = (scalar, digest) {
                        let key = Sha256::digest(scalar.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect();
                        ops.push(StoreOp::CloudApplication { key, credential_digest });
                    } else { self.wiring.fault("cloud application account path is missing or invalid".into()); }
                }
                ops.extend(answer.and_then(|(request_id, answer)| Some(StoreOp::Answer { request_id, operation: self.operations.get(&request_id).copied(), result: stored_answer(&answer)? })));
                ops.extend(resume_answer.map(|answer| StoreOp::ResumeAnswer { answer }));
                self.commit(batch, epoch, ops);
            }
            SessionEffect::CommitRevoked { batch, epoch } => self.commit(batch, epoch, session_erasure_ops(false, true)),
            SessionEffect::CommitResumeAnswer { batch, epoch, answer } => self.commit(batch, epoch, vec![match answer { Some(answer) => StoreOp::ResumeAnswer { answer }, None => StoreOp::RemoveResumeAnswer }]),
            SessionEffect::HttpRequest { pending, attempt_id } => {
                let request_id = pending.request_id;
                if pending.class == OperationClass::Sessionless && pending.author.is_none() && !self.sent.insert(request_id) {
                    let cut = self.wiring.gate.cut();
                    self.wires.insert(request_id, Wire { id: uuid::Uuid::new_v4().to_string(), key: random_token(), cut });
                }
                let Some(wire) = self.wires.get(&request_id) else {
                    return back.reply(control, SessionInput::SecretMissing { request_id, attempt_id, lost: true });
                };
                let (wire, key, cut) = (wire.id.clone(), wire.key.clone(), wire.cut);
                let expected = if pending.class == OperationClass::Sessionless { None } else {
                    match self.digest_for(&pending) {
                        Ok(digest) => Some(digest),
                        Err(_) => return back.reply(control, SessionInput::SecretMissing { request_id, attempt_id, lost: false }),
                    }
                };
                let admitted_pending = pending.path == self.exchange.graphql_path() && (pending.owner.is_some() || pending.author.is_some()) && self.wiring.published.read(|published| published.is_some_and(|published| published.epoch == pending.epoch && published.pending_authentication));
                let (exchange, back, credentials) = (self.exchange.clone(), back.clone(), self.secret.slot());
                let logout = pending.class == OperationClass::Logout;
                let has_document = pending.document.is_none();
                let Ok(body) = serde_json::from_str::<Value>(&pending.body) else {
                    return back.reply(control, SessionInput::HttpError { request_id, attempt_id, temporary: false, auth: false, status: 0, too_large: None, security: None, body: None });
                };
                let purpose = if pending.purpose == 0 { NetworkPurpose::Standard } else { NetworkPurpose::Transfer };
                let sequence = (pending.class != OperationClass::Sessionless).then_some(i64::try_from(pending.sequence).unwrap_or(i64::MAX));
                let watch = back.watch(crate::owners::session::http_id(attempt_id));
                let launch = self.wiring.handle.launch();
                let gate = self.wiring.gate.clone();
                let hold = request_hold(pending.class, pending.epoch);
                let reason = if !gate.watching_requests() || self.requested.insert(request_id) { crate::transport::RequestReason::Send } else { crate::transport::RequestReason::Retry };
                let task = crate::task::spawn_on(&self.executor, crate::runtime::counted(Some(launch), async move {
                    let _watch = watch;
                    crate::lock::assert_no_library_lock("HttpExchange::post");
                    let credential = match secret_for(credentials.as_ref(), expected.as_deref()) {
                        Ok(secret) => secret,
                        Err(failure) => return back.reply(EpochStamp::Control, SessionInput::SecretMissing { request_id, attempt_id, lost: matches!(failure, SecretFailure::Lost) }),
                    };
                    let author = author_kind(&pending);
                    let send = |correction: Option<crate::transport::encrypted::ClockSample>, attempt: u64| exchange.send_once(crate::transport::encrypted::SendOnce { credential: credential.as_deref(), request_id: &wire, response_key: &key, sequence, path: &pending.path, body: &body, purpose, wire: crate::transport::WireIds::new(author, request_id, attempt), correction });
                    let mut sent = crate::runtime::send_in_cut_held(&gate, (cut, hold), || { gate.note(|| crate::transport::RequestRecord { operation: body["operationName"].as_str().unwrap_or_default().to_string(), variables_json: body["variables"].to_string(), reason }); send(None, attempt_id) }).await;
                    if let Ok(Ok(crate::transport::encrypted::Sent::Marked(marked))) = sent {
                        sent = crate::runtime::send_in_cut_held(&gate, (cut, hold), || send(Some(marked), crate::transport::WireIds::next_attempt())).await;
                    }
                    let sent = sent.map(|result| result.and_then(crate::transport::encrypted::Sent::settled));
                    if credential.is_some() {
                        let refusal = match &sent { Ok(Ok(answer)) if !logout || crate::transport::refusal_name(&answer.body).is_some() => Some(crate::transport::answer_kind::SessionRefusalInput::Answer(&answer.body)), Ok(Err(error)) => Some(crate::transport::answer_kind::SessionRefusalInput::Error(error)), _ => None };
                        if let Some(reason) = refusal.and_then(|input| crate::transport::answer_kind::request_refusal(input, admitted_pending)) { gate.report_refusal(pending.epoch, reason); }
                    }
                    match &sent {
                        Ok(Ok(answer)) if crate::transport::rate_limit_pause(&answer.body).is_some() => {
                            let consumed = sequence.is_some() && answer.sequence == sequence;
                            let challenge = consumed && exchange.authentication_action(&pending.path) == Some(crate::owners::session::AuthenticationAction::Challenge);
                            if let Some(hold) = refusal_hold(pending.class, pending.epoch, (challenge, consumed)) { gate.note_rate_limit(hold, &answer.body.to_string()); }
                        }
                        Ok(Err(TransportError::Session { detail, .. })) => if let Some(hold) = refusal_hold(pending.class, pending.epoch, (false, false)) { gate.note_rate_limit(hold, detail); },
                        _ => {}
                    }
                    back.reply(EpochStamp::Control, match sent {
                        Ok(result) => match session_input(request_id, attempt_id, logout, sequence.is_some(), has_document, result) {
                            SessionInput::Revoked { request_id, attempt_id, body, author_ref, .. } => SessionInput::Revoked { request_id, attempt_id, body, author_ref, epoch: pending.epoch },
                            input => input,
                        },
                        Err(_) => SessionInput::GateClosed { request_id, attempt_id },
                    });
                }));
                self.running.retain(|_, running| !running.is_finished());
                if let Some(previous) = self.running.insert(attempt_id, task.abort_handle()) {
                    crate::lock::effect(|| previous.abort());
                }
            }
            SessionEffect::HttpCancel { attempt_id } => {
                if let Some(task) = self.running.remove(&attempt_id) {
                    crate::lock::effect(|| task.abort());
                }
            }
            SessionEffect::RefreshConfig => {
                if self.refresh.as_ref().is_some_and(|task| !task.is_finished()) { return; }
                let (exchange, launch) = (self.exchange.clone(), self.wiring.handle.launch());
                let task = crate::task::spawn_on(&self.executor, crate::runtime::counted(Some(launch), async move { exchange.refresh_config().await }));
                self.refresh = Some(task.abort_handle());
            }
            SessionEffect::ScheduleTick { .. } => {}
            SessionEffect::CredentialCommitted(committed) => self.wiring.to_lifecycle(LifecycleInput::CredentialCommitted(committed)),
            SessionEffect::ServerEnded(ended) => self.wiring.to_lifecycle(LifecycleInput::ServerEnded(ended)),
            SessionEffect::SessionReset => self.wiring.to_lifecycle(LifecycleInput::SessionReset { reply: None }),
            SessionEffect::RestoreClassified { epoch } => self.wiring.to_lifecycle(LifecycleInput::RestoreClassified { owner: Peer::Session, epoch }),
            SessionEffect::SnapshotRequest { epoch } => self.wiring.to_network(NetworkInput::SnapshotRequest { owner: Peer::Session, epoch }),
            SessionEffect::Reply { id, answer } => {
                let (id, reply) = (OutcomeId::from_raw(id as ReplyId), LifeReply::Session(answer));
                self.wiring.outcomes.settle(id, reply);
            }
            SessionEffect::PrecedingWritesSettled { call_id, request_id } => self.wiring.to_calls(crate::owners::calls::CallsInput::PrecedingWritesSettled { call_id, request_id }),
            SessionEffect::ResumeReply { id, answer } => {
                self.wiring.outcomes.settle(OutcomeId::from_raw(id), LifeReply::SessionResume(answer));
            }
            SessionEffect::ExecutorFailed => self.wiring.to_lifecycle(LifecycleInput::ExecutorFailed { executor: "session".into() }),
            SessionEffect::Answer { author, req_id, outcome } => {
                self.wiring.answer_author(author, req_id, outcome);
            }
            SessionEffect::Withdrawn { epoch, op_id, req_id, transfer, withdrawn } => self.wiring.to_outbox(crate::owners::write::outbox::OutboxInput::Withdrawn { epoch, op_id, req_id, transfer, withdrawn }),
            SessionEffect::Drained(drained) => {
                if let Some(task) = self.refresh.take() { crate::lock::effect(|| task.abort()); }
                self.wiring.to_lifecycle(LifecycleInput::Drained(drained));
            }
        }
    }
}

/// D-479: the pause a request of `class` waits behind: a first sign-in waits for the start pause, a sessionless call for none, any other call for the pause of its epoch.
pub(super) fn request_hold(class: OperationClass, epoch: crate::runtime::Epoch) -> Option<crate::runtime::Hold> {
    use crate::runtime::Hold;
    match class {
        OperationClass::Sessionless => None,
        OperationClass::Login => Some(Hold::Start),
        OperationClass::Authenticated | OperationClass::Logout => Some(Hold::Epoch(epoch)),
    }
}

/// D-479: the pause a sealed refusal sets. An unconsumed first sign-in sets the start pause, a challenge with its own sequence consumed and a sessionless call set none, any other call, a confirmation included, sets the pause of its epoch.
fn refusal_hold(class: OperationClass, epoch: crate::runtime::Epoch, (challenge, consumed): (bool, bool)) -> Option<crate::runtime::Hold> {
    match class {
        OperationClass::Login if consumed => None,
        OperationClass::Authenticated | OperationClass::Logout if challenge => None,
        _ => request_hold(class, epoch),
    }
}

fn author_kind(pending: &crate::owners::session::PendingCall) -> crate::transport::Author {
    use crate::owners::session::{CALLS_AUTHOR, OUTBOX_AUTHOR, RELEASED_INIT_AUTHOR, TRANSFER_AUTHOR};
    use crate::transport::{Author, RequestOwner};
    match (&pending.owner, pending.author) {
        (Some(RequestOwner::Transfer { .. }), _) | (_, Some(TRANSFER_AUTHOR | RELEASED_INIT_AUTHOR)) => Author::Transfer,
        (Some(RequestOwner::Operation { .. } | RequestOwner::Unmatched { .. }), _) | (_, Some(OUTBOX_AUTHOR)) => Author::Outbox,
        (_, Some(CALLS_AUTHOR)) => Author::Calls,
        _ => Author::Session,
    }
}
