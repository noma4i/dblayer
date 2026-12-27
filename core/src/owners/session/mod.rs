//! Owner `SessionCalls`: the credential, `sequence`, `encrypted_session` and `encrypted_pending`.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use super::contract::{BatchId, Committed, CredentialCommitted, Drained, EpochEnded, ErrorClass, Online, Published, PublishedState, RejectReason, Rejected, ReplyId, RequestId, ServerEnded};
pub use crate::store::session_state::StoredAnswer;
use crate::runtime::{Cause, Effect, EffectId, Effects, Epoch, ScheduleId, StateOwner, Time};

pub type Digest = u64;
pub type AuthorId = u64;
pub type AttemptId = u64;
pub type SecretOpId = u64;

pub const OUTBOX_AUTHOR: AuthorId = 1;
pub const TRANSFER_AUTHOR: AuthorId = 2;
pub const CALLS_AUTHOR: AuthorId = 3;
pub const RELEASED_INIT_AUTHOR: AuthorId = 4;

/// The owner of a `Mutate`: `encrypted_pending` keeps it, and a pending restored at open answers the author this owner names.
pub type MutateOwner = crate::transport::RequestOwner;

pub fn author_of(owner: &MutateOwner) -> Option<AuthorId> {
    match owner {
        MutateOwner::Operation { .. } | MutateOwner::Unmatched { .. } => Some(OUTBOX_AUTHOR),
        MutateOwner::Transfer { .. } | MutateOwner::Orphan { .. } => Some(TRANSFER_AUTHOR),
        MutateOwner::Detached => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionError {
    Invalid,
    Rejected(RejectReason),
    Session { code: crate::transport::SessionCode, body: String },
    Graphql { code: String, body: String },
    Storage(String),
    SessionExists,
    NoCredential,
    Revoked { body: String },
    StateLost,
    SequenceConflict,
    /// The server cannot say whether the receipted write ran; its number is spent.
    Unconfirmed,
    /// The receipted write ran and the server gives only the ids the caller may see.
    CompletedWithoutData { receipt_ids: Vec<String> },
    Unauthorized,
    Security { code: crate::transport::SecurityCode, detail: String },
    Http { status: u16 },
    Network,
    TooLarge { size: u64, limit: u64 },
    /// The answer was above the limit of the transport: a sent request has an unknown outcome and repeats with its pair.
    ResponseTooLarge { limit: u64 },
    Interrupted,
    /// The request of a `Mutate` was taken back before its first request: it was not sent and will not be.
    NotSent,
    NoSession,
    Closed,
}

pub type SessionAnswer = Result<String, SessionError>;

#[derive(Clone, Debug)]
enum RestoredAnswer { Saved(SessionAnswer), Local(SessionError) }

/// The row of `encrypted_answer` for a terminal outcome of a `Mutate`; the other errors of a call never land.
pub fn stored_answer(answer: &SessionAnswer) -> Option<StoredAnswer> {
    match answer {
        Ok(body) => Some(StoredAnswer::Ok(body.clone())),
        Err(SessionError::Http { status }) => Some(StoredAnswer::Http { status: *status }),
        Err(SessionError::TooLarge { size, limit }) => Some(StoredAnswer::TooLarge { size: *size, limit: *limit }),
        Err(SessionError::Unauthorized) => Some(StoredAnswer::Unauthorized),
        Err(SessionError::Security { code, detail }) => Some(StoredAnswer::Security { code: *code, detail: detail.clone() }),
        Err(SessionError::Revoked { body }) => Some(StoredAnswer::Revoked { body: body.clone() }),
        Err(SessionError::Session { code, body }) => Some(StoredAnswer::Session { code: *code, body: body.clone() }),
        Err(SessionError::Unconfirmed) => Some(StoredAnswer::Unconfirmed),
        Err(SessionError::CompletedWithoutData { receipt_ids }) => Some(StoredAnswer::CompletedWithoutData { receipt_ids: receipt_ids.clone() }),
        Err(_) => None,
    }
}

/// The answer a saved row stands for, with the variant the Session kept.
pub fn session_answer(stored: StoredAnswer) -> SessionAnswer {
    match stored {
        StoredAnswer::Ok(body) => Ok(body),
        StoredAnswer::Http { status } => Err(SessionError::Http { status }),
        StoredAnswer::TooLarge { size, limit } => Err(SessionError::TooLarge { size, limit }),
        StoredAnswer::Unauthorized => Err(SessionError::Unauthorized),
        StoredAnswer::Security { code, detail } => Err(SessionError::Security { code, detail }),
        StoredAnswer::Revoked { body } => Err(SessionError::Revoked { body }),
        StoredAnswer::Session { code, body } => Err(SessionError::Session { code, body }),
        StoredAnswer::Unconfirmed => Err(SessionError::Unconfirmed),
        StoredAnswer::CompletedWithoutData { receipt_ids } => Err(SessionError::CompletedWithoutData { receipt_ids }),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credential {
    pub digest: Digest,
    pub sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationClass {
    Login,
    Authenticated,
    Sessionless,
    Logout,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthenticationAction {
    Challenge,
    Confirmation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionOperation {
    pub name: String,
    pub path: String,
    pub class: OperationClass,
}

/// `pending` of the table: the row `encrypted_pending`, by value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingCall {
    pub request_id: RequestId,
    pub sequence: u64,
    pub class: OperationClass,
    pub operation: String,
    pub path: String,
    pub body: String,
    pub document: Option<String>,
    pub credential: Option<Digest>,
    pub purpose: u8,
    pub author: Option<AuthorId>,
    pub owner: Option<MutateOwner>,
    pub epoch: Epoch,
    pub reply: Option<ReplyId>,
    /// How many times in a row a write receipt conflict moved this pair to a new number.
    pub renumberings: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Queued {
    Call { operation: String, body: String, reply: ReplyId },
    Mutate { author: AuthorId, owner: Option<MutateOwner>, req_id: RequestId, epoch: Epoch, path: String, body: String, purpose: u8 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoginCall {
    pub operation: SessionOperation,
    pub body: String,
    pub reply: ReplyId,
}

impl From<LoginCall> for Queued {
    fn from(call: LoginCall) -> Self {
        Self::Call { operation: call.operation.name, body: call.body, reply: call.reply }
    }
}

/// What `CredentialStore.get` found: the digest of the secret, nothing, or an access error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SecretState {
    Present(Digest),
    Missing,
    Error(String),
}

/// An `Open` of a stored credential whose secret entry is absent and whose pending call was not dropped: the account is unusable. A read error is not this case.
pub fn open_missing_secret(credential: &Option<Credential>, dropped_pending: bool, secret: &SecretState) -> bool { credential.is_some() && !dropped_pending && matches!(secret, SecretState::Missing) }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttemptPhase {
    InFlight(AttemptId),
    WaitingRetry,
    WaitingNetwork,
    WaitingSecret,
    /// A fresh operation before its first request waits for the rate pause of its epoch: the wake of this attempt at this time.
    WaitingRate(AttemptId, Time),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Block {
    Invalid,
    SequenceConflict { held_sequence: u64, returned_sequence: Option<u64> },
    StateLost,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AfterStore {
    Persist,
    Clear(SessionError),
    Drain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterClear {
    Idle,
    Drain,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionPhase {
    Idle,
    Sealing { pending: PendingCall, seal_id: u64 },
    Generating { call: LoginCall, op: SecretOpId },
    Storing { call: LoginCall, credential_new: Digest, op: SecretOpId, after: AfterStore },
    ClearingSecret { call: Option<Queued>, reason: Option<SessionAnswer>, op: SecretOpId, after: AfterClear },
    PendingHeld { pending: PendingCall, told: bool },
    SecretMismatch,
    SecretUnavailable { error: String, read: Option<SecretOpId> },
    Persisting { pending: PendingCall, batch: BatchId, writing: bool },
    Calling { pending: PendingCall, attempts: u64, phase: AttemptPhase },
    Landing { pending: PendingCall, batch: BatchId, writing: bool, answer: SessionAnswer, identity: Option<Digest>, sequence: Option<u64>, server_ended: bool, authentication: Option<bool> },
    Blocked { pending: Option<PendingCall>, reason: Block },
    /// The executor of the pair `answered` is lost: its retained landing is committed, or a queued write needs none. Nothing is in flight, commands queue until `Closing`.
    AwaitingClose { answered: RequestId },
    Closed,
}

/// What the author of a `Mutate` hears: `Transport{req_id, Response(body) / Error{class, X} / Dropped}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthorOutcome {
    Response { body: String, kind: crate::transport::AnswerKind, pending_retained: bool },
    Error { class: ErrorClass, error: SessionError, pending_retained: bool },
    Dropped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionEffect {
    SealProbe { seal_id: u64, pending: PendingCall, credential: Option<Digest> },
    /// Store `Commit{encrypted_pending = pending}`, with `Session{digest, 0}` at the first sign-in.
    CommitPending { batch: BatchId, epoch: Epoch, pending: PendingCall, session: Option<Digest> },
    /// The same store write for a pair already reserved: it keeps its wire identity.
    ContinuePending { batch: BatchId, epoch: Epoch, pending: PendingCall, session: Option<Digest> },
    /// Store `Commit{Session{digest or the previous one, sequence}, RemovePending, Answer}`; no `sequence` for a call without a session.
    /// `erase_session`: the sign-in failed, `encrypted_session` of its new credential goes with the pending.
    /// `retain`: the server outcome is unknown, so the pair stays saved without its owner and only the answer of the caller is written.
    CommitLanding { batch: BatchId, request_id: RequestId, epoch: Epoch, digest: Option<Digest>, sequence: Option<u64>, answer: Option<(RequestId, SessionAnswer)>, resume_answer: Option<SessionAnswer>, login_body: Option<String>, authentication: Option<bool>, erase_session: bool, end_journal: bool, retain: bool },
    CommitRevoked { batch: BatchId, epoch: Epoch },
    CommitResumeAnswer { batch: BatchId, epoch: Epoch, answer: Option<SessionAnswer> },
    HttpRequest { pending: PendingCall, attempt_id: AttemptId },
    HttpCancel { attempt_id: AttemptId },
    /// `Schedule Tick` by the Backoff of Http for the number `attempts`: the attempt of a send, or the count of `Storage` refusals in a row of a write (P-DATA-102). `step` turns it into the Runtime effect `Backoff` (R5b).
    ScheduleTick { attempts: u64 },
    GenerateCredential { secret_op_id: SecretOpId },
    StoreSecret { credential: Digest, secret_op_id: SecretOpId },
    ClearSecret { secret_op_id: SecretOpId },
    ReadSecret { secret_op_id: SecretOpId },
    CredentialCommitted(CredentialCommitted),
    ServerEnded(ServerEnded),
    /// Lifecycle `SessionReset{reply = None}`.
    SessionReset,
    /// 1 config fetch of the origin after an unknown write receipt; no input answers it.
    RefreshConfig,
    /// Lifecycle `RestoreClassified{Session, epoch}`.
    RestoreClassified { epoch: Epoch },
    /// Network `SnapshotRequest{Session, epoch}`.
    SnapshotRequest { epoch: Epoch },
    Reply { id: ReplyId, answer: SessionAnswer },
    /// The pairs that the query attempt of Calls waited for left.
    PrecedingWritesSettled { call_id: u64, request_id: RequestId },
    ResumeReply { id: ReplyId, answer: Result<Option<String>, SessionError> },
    ExecutorFailed,
    Answer { author: AuthorId, req_id: RequestId, outcome: AuthorOutcome },
    /// The single answer to a `Withdraw`: `withdrawn` is true only when the request was removed before its first `HttpRequest`, after the durable clear of a pair that was written.
    Withdrawn { epoch: Epoch, op_id: u64, req_id: RequestId, transfer: u64, withdrawn: bool },
    Drained(Drained),
}

#[derive(Clone, Debug)]
pub enum SessionInput {
    /// `bodies` replaces the body and the document of the sealing pair; `None` keeps them byte for byte.
    Sealed { seal_id: u64, size: u64, bodies: Option<(String, Option<String>)> },
    SealFailed { seal_id: u64, error: SessionError },
    Open { credential: Option<Credential>, pending: Option<PendingCall>, dropped_pending: bool, secret: SecretState },
    SessionCall { operation: String, body: String, reply: ReplyId },
    SessionResume { reply: ReplyId },
    Mutate { author: AuthorId, owner: Option<MutateOwner>, req_id: RequestId, epoch: Epoch, path: String, body: String, purpose: u8 },
    /// Outbox, Transfer and Calls take their request back: the one in the network goes on, the one in the queue is removed.
    Cancel { req_id: RequestId },
    /// The author gives up the outcome of its request: a held pair goes on with no author.
    Release { req_id: RequestId },
    /// A query attempt of Calls with target models asks to go to the server, `operation` names its declaration.
    AdmitRead { call_id: u64, request_id: RequestId, operation: String },
    /// Calls gave up the query attempt `request_id`.
    ForgetRead { request_id: RequestId },
    /// The caller of a direct call left: a call that is not sent yet is withdrawn, one that may be sent finishes unchanged.
    CallerCancel { reply: ReplyId },
    /// Outbox asks to take back the `Mutate` of its operation `op_id` before its first request for the reservation of `transfer`: the answer is `SessionEffect::Withdrawn` carrying the same identity.
    Withdraw { epoch: Epoch, op_id: u64, req_id: RequestId, transfer: u64 },
    CredentialGenerated { secret_op_id: SecretOpId, credential: Digest },
    SecretStored { secret_op_id: SecretOpId, ok: bool },
    SecretCleared { secret_op_id: SecretOpId, ok: bool },
    SecretRead { secret_op_id: SecretOpId, read: SecretState },
    SecretMissing { request_id: RequestId, attempt_id: AttemptId, lost: bool },
    /// The gate of the epoch refused the request before the transport call.
    GateClosed { request_id: RequestId, attempt_id: AttemptId },
    Foreground { seq: u64 },
    RestoreReady { epoch: Epoch },
    RestoreFailed { epoch: Epoch, error: String },
    /// The snapshot of `ReadIntents`: Session classifies `pending`; `answers` go to the authors, `pending_lost` is the dropped `encrypted_pending` (also `Open.dropped_pending`).
    Restored { epoch: Epoch, pending: Option<PendingCall>, answers: std::collections::BTreeMap<RequestId, StoredAnswer>, pending_lost: bool, resume_answer: Option<SessionAnswer> },
    Response { request_id: RequestId, attempt_id: AttemptId, body: String, sequence: Option<i64>, refusal: Option<crate::transport::SessionCode>, kind: crate::transport::AnswerKind },
    Revoked { request_id: RequestId, attempt_id: AttemptId, body: String, author_ref: Option<ReplyId>, epoch: Epoch },
    HttpError { request_id: RequestId, attempt_id: AttemptId, temporary: bool, auth: bool, status: u16, too_large: Option<(u64, u64)>, security: Option<(crate::transport::SecurityCode, String)>, body: Option<String> },
    Dropped { request_id: RequestId, attempt_id: AttemptId },
    AnswerTooLarge { request_id: RequestId, attempt_id: AttemptId, limit: u64 },
    /// The executor of the HTTP exchange of `attempt_id` died.
    HttpFailed { attempt_id: AttemptId },
    Committed(Committed),
    Rejected(Rejected),
    Tick,
    /// The rate pause that the wait of `attempt_id` saw is over.
    RateDue { attempt_id: AttemptId },
    /// The physical path and the ordinary access moved together: `Reading { physical: online, ordinary: online }`.
    Online(Online),
    /// The first online value that Network addresses to Session for `epoch`; one of an ended epoch is dropped.
    Snapshot { epoch: Epoch, online: bool },
    /// 1 reading of the physical path and the ordinary access when they differ.
    Reading { physical: bool, ordinary: bool },
    /// The first reading for `epoch` when the physical path and the ordinary access differ; one of an ended epoch is dropped.
    SnapshotReading { epoch: Epoch, physical: bool, ordinary: bool },
    Published(Published),
    EpochEnded(EpochEnded),
    Closing,
}

/// What the answer of a call waits for: the publication that confirms the credential and its phase, or the first epoch after the one the answer ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishWait {
    Identity { pending_authentication: bool },
    EpochAfter(Epoch),
}

struct AnswerAfterPublish {
    reply: ReplyId,
    result: SessionAnswer,
    wait: PublishWait,
    /// The answer confirms an authentication action: a caller that leaves hands it to the interrupted-answer recovery.
    authentication: bool,
}

/// The one chance of a fresh direct call or Outbox operation to be taken back before its first request: it ends with the first `HttpRequest` of that pair. A restored pair never gets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Withdrawal {
    None,
    BeforeSend(ReplyId),
    OperationBeforeSend(RequestId),
    /// The pair write of the call settles first, then the call lands `NotSent`.
    Withdrawing(ReplyId),
    /// Outbox took its operation back: the unsent pair is cleared with no answer, and the commit of that write gives the one `Withdrawn`.
    OperationWithdrawing { epoch: Epoch, op_id: u64, req_id: RequestId, transfer: u64 },
}

pub struct SessionState {
    phase: SessionPhase,
    direct: Withdrawal,
    credential: Option<Credential>,
    answer_kind: Option<crate::transport::AnswerKind>,
    queue: VecDeque<Queued>,
    /// The physical path.
    online: Option<bool>,
    /// The ordinary access of that path; transfer work ignores it.
    ordinary: bool,
    epoch: Epoch,
    published: PublishedState,
    published_pending: bool,
    after_publish: Option<AnswerAfterPublish>,
    external_revoked: std::collections::BTreeMap<BatchId, Epoch>,
    restored_direct: Option<PendingCall>,
    restored_detached: Option<PendingCall>,
    restored_transfer: Option<PendingCall>,
    released: BTreeSet<RequestId>,
    restored: bool,
    restored_active: Option<RequestId>,
    restored_answer: Option<RestoredAnswer>,
    resume_taking: Option<(BatchId, Vec<ReplyId>)>,
    resume_saving: Option<(BatchId, SessionAnswer)>,
    resume_landing_saved: bool,
    restore_error: Option<String>,
    resume_waiters: Vec<ReplyId>,
    resume_published: Option<(String, bool)>,
    resume_clearing: Option<SessionAnswer>,
    failed_batch: Option<BatchId>,
    /// `Storage` refusals in a row of the pair or the landing write: any other outcome of the write resets it.
    write_failures: u64,
    /// The `Session{digest}` that the first sign-in writes with its pair: the repeat carries it again.
    write_session: Option<Digest>,
    detach_error: Option<SessionError>,
    /// The numbered pair whose earlier attempt the server may have accepted.
    unresolved: Option<RequestId>,
    operations: Vec<SessionOperation>,
    actions: std::collections::HashMap<String, AuthenticationAction>,
    /// The deadline of the rate pause that holds a request of a class, read from the store of the gate.
    rate_pause: Option<Arc<dyn Fn(OperationClass, Epoch) -> Option<Duration> + Send + Sync>>,
    next_batch: BatchId,
    next_attempt: AttemptId,
    next_secret: SecretOpId,
    restore_ready: bool,
    /// The first epoch whose `Restored` and `RestoreReady` count: an ended epoch raises it.
    restore_floor: Epoch,
    adopt: bool,
    held: Option<SessionPhase>,
    /// A committed unknown write receipt waits for the network to ask for the config.
    config_due: bool,
    returns: Arc<std::collections::HashMap<String, crate::schema::OperationSpec>>,
    reads: Vec<reads::WaitingRead>,
}

fn is_ended(cause: Cause) -> bool { matches!(cause, Cause::SessionReset | Cause::ServerEnded) }

fn author_error(fx: &mut Vec<SessionEffect>, author: AuthorId, req_id: RequestId, class: ErrorClass, error: SessionError) {
    author_error_retained(fx, author, req_id, class, error, false);
}

fn author_error_retained(fx: &mut Vec<SessionEffect>, author: AuthorId, req_id: RequestId, class: ErrorClass, error: SessionError, pending_retained: bool) {
    fx.push(SessionEffect::Answer { author, req_id, outcome: AuthorOutcome::Error { class, error, pending_retained } });
}

/// A sign-in that the server did not accept: the credential its call issued goes, the server did not end the session.
fn login_failed(pending: &PendingCall, answer: &SessionAnswer, server_ended: bool) -> bool {
    let refused = answer.as_ref().map_or(true, |body| serde_json::from_str(body).ok().and_then(|body| crate::transport::refusal(&body)).is_some());
    pending.class == OperationClass::Login && pending.credential.is_some() && refused && !server_ended
}

fn reply(fx: &mut Vec<SessionEffect>, id: ReplyId, answer: SessionAnswer) { fx.push(SessionEffect::Reply { id, answer }); }

fn sequence_conflict(source: &str, held_sequence: u64, returned_sequence: Option<u64>) -> SessionError {
    let returned = returned_sequence.map_or_else(|| "none".to_string(), |sequence| sequence.to_string());
    let detail = format!("sequence conflict: source={source} held_sequence={held_sequence} returned_sequence={returned}");
    SessionError::Session { code: crate::transport::SessionCode::SequenceConflict, body: detail }
}

fn blocked_error(reason: Block) -> SessionError {
    match reason {
        Block::Invalid => SessionError::Invalid,
        Block::SequenceConflict { held_sequence, returned_sequence } => sequence_conflict("blocked", held_sequence, returned_sequence),
        Block::StateLost => SessionError::StateLost,
    }
}

fn pending_of(phase: &SessionPhase) -> Option<PendingCall> {
    match phase {
        SessionPhase::Persisting { pending, .. } | SessionPhase::Calling { pending, .. } | SessionPhase::Landing { pending, .. } => Some(pending.clone()),
        _ => None,
    }
}

/// The result of the pending request goes to its call (`reply`) and to its `Mutate` author.
fn finish(fx: &mut Vec<SessionEffect>, pending: &PendingCall, result: SessionAnswer) { finish_retained(fx, pending, result, false, None); }

fn finish_retained(fx: &mut Vec<SessionEffect>, pending: &PendingCall, result: SessionAnswer, pending_retained: bool, kind: Option<crate::transport::AnswerKind>) {
    if let Some(id) = pending.reply { reply(fx, id, result.clone()); }
    if let Some(author) = pending.author {
        let outcome = match (result, kind) {
            (Ok(body), Some(kind)) => AuthorOutcome::Response { body, kind, pending_retained },
            (Ok(_), None) => AuthorOutcome::Error { class: ErrorClass::Permanent, error: SessionError::Invalid, pending_retained },
            (Err(error), _) => AuthorOutcome::Error { class: ErrorClass::Permanent, error, pending_retained },
        };
        fx.push(SessionEffect::Answer { author, req_id: pending.request_id, outcome });
    }
}

fn refuse(fx: &mut Vec<SessionEffect>, queued: Queued, error: SessionError) {
    match queued {
        Queued::Call { reply: id, .. } => reply(fx, id, Err(error)),
        Queued::Mutate { author, req_id, .. } => author_error(fx, author, req_id, ErrorClass::Permanent, error),
    }
}

/// The only retry timer of Session: a new `Schedule` replaces the previous one.
const RETRY_TICK: ScheduleId = ScheduleId(1);
/// The wake of the only rate wait of Session.
const RATE_WAKE: ScheduleId = ScheduleId(2);

pub struct SessionCalls;

impl StateOwner for SessionCalls {
    const EPOCHED: bool = false;

    type State = SessionState;
    type Input = SessionInput;
    type Effect = SessionEffect;


    fn step(state: &mut SessionState, input: SessionInput, _now: crate::runtime::Time) -> Effects<Self> {
        let mut fx = Vec::new();
        let waited = state.rate_wait();
        // The pair reserved before this input: writing its number again continues it, another number is a new reservation.
        let reserved = match &state.phase {
            SessionPhase::Persisting { pending, .. } | SessionPhase::Calling { pending, .. } | SessionPhase::Landing { pending, .. } => Some((pending.request_id, pending.sequence)),
            _ => None,
        };
        state.run(input, &mut fx);
        state.drain_refused(&mut fx);
        state.answer_stored_transfer(&mut fx);
        state.grant_reads(&mut fx);
        let mut effects: Effects<Self> = fx.into_iter().map(|effect| match effect {
            SessionEffect::ScheduleTick { attempts } => Effect::Backoff { id: RETRY_TICK, policy: crate::runtime::RetryPolicy::Http, attempt: u32::try_from(attempts.max(1)).unwrap_or(u32::MAX), floor: std::time::Duration::ZERO, input: SessionInput::Tick },
            SessionEffect::CommitPending { batch, epoch, pending, session } if reserved == Some((pending.request_id, pending.sequence)) => Effect::Run(SessionEffect::ContinuePending { batch, epoch, pending, session }),
            other => Effect::Run(other),
        }).collect();
        let waits = state.rate_wait();
        if waits != waited {
            effects.push(match waits {
                Some((attempt_id, at)) => Effect::ScheduleAt { id: RATE_WAKE, at, input: SessionInput::RateDue { attempt_id } },
                None => Effect::Cancel(RATE_WAKE),
            });
        }
        effects
    }

    fn epoch_ended(epoch: Epoch, cause: Cause) -> SessionInput { SessionInput::EpochEnded(EpochEnded { epoch, cause }) }

    fn closing() -> SessionInput { SessionInput::Closing }

    fn effect_id(effect: &SessionEffect) -> Option<EffectId> { effect.io_id() }

    fn defer_executor_failure(pending: &[EffectId]) -> bool { pending.iter().any(|id| id & HTTP_ID != 0) }

    fn executor_failed(_executor: &str, pending: Vec<EffectId>) -> Vec<SessionInput> { pending.into_iter().filter_map(SessionInput::io_failed).collect() }
}

const HTTP_ID: EffectId = 1 << 63;
const SECRET_ID: EffectId = 1 << 62;
const SEAL_ID: EffectId = 1 << 61;

pub fn seal_id(id: u64) -> EffectId { SEAL_ID | id }

/// The id of the HTTP exchange of the attempt.
pub fn http_id(attempt_id: AttemptId) -> EffectId { HTTP_ID | attempt_id }

/// The id of a secret operation: `kind` 0 generate, 1 store, 2 clear, 3 read.
pub fn secret_id(kind: u64, secret_op_id: SecretOpId) -> EffectId { SECRET_ID | (kind << 56) | secret_op_id }

impl SessionEffect {
    /// The id of an effect that does IO: a batch, an HTTP attempt or a secret operation. The other effects answer or notify and need no executor.
    pub fn io_id(&self) -> Option<EffectId> {
        match self {
            Self::SealProbe { seal_id: id, .. } => Some(seal_id(*id)),
            Self::CommitPending { batch, .. } | Self::ContinuePending { batch, .. } | Self::CommitLanding { batch, .. } | Self::CommitRevoked { batch, .. } | Self::CommitResumeAnswer { batch, .. } => Some(*batch),
            Self::HttpRequest { attempt_id, .. } => Some(http_id(*attempt_id)),
            Self::GenerateCredential { secret_op_id } => Some(secret_id(0, *secret_op_id)),
            Self::StoreSecret { secret_op_id, .. } => Some(secret_id(1, *secret_op_id)),
            Self::ClearSecret { secret_op_id } => Some(secret_id(2, *secret_op_id)),
            Self::ReadSecret { secret_op_id } => Some(secret_id(3, *secret_op_id)),
            _ => None,
        }
    }
}

impl SessionInput {
    /// The failure cell of the IO effect `id`.
    fn io_failed(id: EffectId) -> Option<SessionInput> {
        let detail = "the executor of Session failed".to_string();
        Some(match id {
            id if id & HTTP_ID != 0 => SessionInput::HttpFailed { attempt_id: id & !HTTP_ID },
            id if id & SEAL_ID != 0 => SessionInput::SealFailed { seal_id: id & !SEAL_ID, error: SessionError::Storage(detail) },
            id if id & SECRET_ID != 0 => {
                let secret_op_id = id & ((1 << 56) - 1);
                match (id >> 56) & 0x3 {
                    2 => SessionInput::SecretCleared { secret_op_id, ok: false },
                    3 => SessionInput::SecretRead { secret_op_id, read: SecretState::Error(detail) },
                    _ => SessionInput::SecretStored { secret_op_id, ok: false },
                }
            }
            batch => SessionInput::Rejected(Rejected { batch, reason: RejectReason::Storage(detail) }),
        })
    }
}

mod flow;
pub(crate) use flow::pair_bodies;
mod events;
mod reads;
