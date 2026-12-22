//! Owner `Outbox`: operations of the queue, optimism, receipts and local writes.
//! One instance per epoch with an identity. Types of the table: inputs, effects, stages. The rows are in `step`.

use std::collections::{BTreeMap};

use super::transfer::{Transfers};
use crate::owners::contract::{Committed, Drained, EpochEnded, EpochStarted, Online, RejectReason, Rejected, ReplyId, RequestId};
use crate::owners::session::{SessionCalls};
use crate::owners::store::{IntentEffects, RowValue, StoreWriter};

use crate::schema::OnFailure;
use crate::runtime::{Address, Epoch, Time};

/// `purpose` of a `Mutate`: a call of the queue, and the final mutation of a transfer.
pub(crate) const PURPOSE_STANDARD: u8 = 0;
pub(super) const PURPOSE_TRANSFER: u8 = 1;
/// Timers of `Expire` use ids above the ids of the retry timers (`ScheduleId(op_id)`).
pub(super) const EXPIRE_TIMER: u64 = 1 << 32;
/// Attempts of an operation before the permanent error.
pub(super) const ATTEMPT_LIMIT: u32 = 40;
/// Operations with a `Mutate` in flight at the same time: Session sends by `sequence`, so the Outbox is the only queue.
pub const DRAIN_LIMIT: usize = 1;

/// The owners Outbox sends to.
#[derive(Clone, Copy, Debug)]
pub struct OutboxPeers {
    pub store: Address<StoreWriter>,
    /// `None` in a database without a session: only local writes run, a mutation answers `NoSession`.
    pub session: Option<Address<SessionCalls>>,
    /// `None` until the owner Transfer is installed: no operation of the origin `Transfer` exists then.
    pub transfer: Option<Address<Transfers>>,
}

pub type OpId = u64;
/// The id of the task that decodes the answer of an operation: the operation in the low bits.
pub const DECODE_TASK: crate::runtime::EffectId = 1 << 62;
/// The id of the task that reads an outcome for the reply in the low bits.
pub const OUTCOME_READ_TASK: crate::runtime::EffectId = 1 << 61;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectKind {
    Retry,
    Discard,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReserveTarget {
    Transfer(u64),
    Group(u64),
}

#[derive(Clone, Debug)]
pub struct ReplacementOperation {
    pub op_id: OpId,
    pub request_id: RequestId,
    pub release_pending: bool,
}

/// What the old operation was when an active reservation took it: a rejected replacement puts it back to this.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Restore {
    Queued,
    Sent,
}

/// The withdrawal of an operation that is not `Failed`, keyed by the transfer that asked: `proven` is set once the old request cannot be written or sent any more.
#[derive(Clone, Debug)]
pub(super) struct ActiveReplacement {
    pub(super) op_id: OpId,
    pub(super) request_id: RequestId,
    pub(super) restore: Restore,
    pub(super) proven: bool,
    /// The cycle of the transfer whose `cancel_upload` asked; `None` = a replacement.
    pub(super) cancel: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpSource {
    Api,
    Transfer { transfer_id: u64, cycle_id: u64 },
    TransferGroup { batch_id: u64, members: Vec<TransferMember> },
}

impl OpSource {
    /// Each upload of the operation with its current cycle; a write of the app has none.
    pub(super) fn cycles(&self) -> Vec<(u64, u64)> {
        match self {
            Self::Api => Vec::new(),
            Self::Transfer { transfer_id, cycle_id } => vec![(*transfer_id, *cycle_id)],
            Self::TransferGroup { members, .. } => members.iter().map(|member| (member.transfer_id, member.cycle_id)).collect(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferMember {
    pub transfer_id: u64,
    pub cycle_id: u64,
    pub row_id: String,
    /// The operation of the member that holds its optimistic values: the landing of the group ends it in its own batch.
    pub op_id: Option<u64>,
}

/// The action of a call: the row it changes and the rule on refusal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewOp {
    pub model: String,
    pub row_id: String,
    pub action: String,
    pub on_failure: OnFailure,
    pub origin: OpSource,
    /// The request of the mutation.
    pub path: String,
    pub body: String,
    /// The optimistic changes of the operation. `RollBack` takes them back by `op_id`.
    pub effects: IntentEffects,
    /// The time the operation may wait in the queue before it is rolled back with `Rejected{Expired}`.
    pub expires_after: Option<std::time::Duration>,
}

/// An intent kept in the base (`encrypted_pending` pair when a request left before the close).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredOp {
    /// The saved answer of the server to the request of this operation: `(request_id, answer)`.
    pub answered: Option<(RequestId, crate::owners::session::StoredAnswer)>,
    pub op_id: OpId,
    pub op: NewOp,
    /// The time the operation entered the queue, as its row keeps it.
    pub created_at: u64,
    /// The status column of the operation row.
    pub status: crate::owners::write::operation_status::OperationStatus,
    pub pending: Option<(RequestId, u64)>,
    /// The durable attempt counter and the cycle of the intent (`0` = a layout without the columns).
    pub attempts: u32,
    pub cycle_id: u64,
    /// The cause of the last failed attempt that the Backoff keeps: `Failed` carries it when the attempts run out.
    pub cause: Option<crate::value::sync::FailureKind>,
    /// The intent was dropped by the layout move or cannot be read: the operation is `Failed{RestoreFailed}`.
    pub restore_failed: Option<String>,
    /// The `(table, key)` of the element of `restore_failed` this operation stands for.
    pub restore_element: Option<(String, String)>,
    pub removed_rows: Vec<(String, String, u64)>,
    /// The kept receipt says the user allowed the repeat of this cycle.
    pub consented: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub epoch: Epoch,
    pub op_id: OpId,
    pub cycle_id: u64,
    pub revision: i64,
    /// The row of the call as its intent batch wrote it.
    pub optimistic: Option<crate::store::Row>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboxOutcome {
    Confirmed { revision: i64, result: Option<String>, row_id: Option<String> },
    Rejected { error: String },
    Failed { error: String },
    /// The server cannot say whether the write ran: the operation stays.
    Unconfirmed,
    /// The write ran and the server gives no result: only the ids the caller may see, in the server order.
    CompletedWithoutData { receipt_ids: Vec<String> },
    Discarded,
    /// A transfer only: an explicit `cancel_upload` won the removal of the cycle.
    UploadCancelled,
    Ended(crate::owners::read::deliveries::EndCause),
}

pub(super) fn end_cause(reason: &RejectReason) -> crate::ffi::EndCause {
    match reason {
        RejectReason::Closed => crate::ffi::EndCause::Closed,
        RejectReason::NoSession => crate::ffi::EndCause::SessionEnded,
        RejectReason::Storage(error) => crate::ffi::EndCause::Storage { error: error.clone() },
        RejectReason::Invalid(detail) => crate::ffi::EndCause::Invalid { detail: detail.clone() },
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    Discarded { reason: crate::ffi::DiscardReason },
    NoSession,
    NotFound,
    /// The row of the batch element at this index does not exist.
    NotFoundAt(usize),
    InFlight,
    /// A direct upload met a final mutation that the server holds: the previous upload keeps its request.
    PreviousUploadRunning,
    /// The final answer of the previous upload is landing: the direct start waits for its removal.
    Landing,
    Ended(crate::ffi::EndCause),
    /// The intent was dropped by the layout move: only `discard` ends it.
    RestoreFailed,
    /// The session lost its pending state: `retry` waits for `session_reset`.
    StateLost,
    Internal,
    Invalid,
    Copy(String),
    Rejected(RejectReason),
    /// A task of the owner panicked: the call ends with `Runtime`.
    Runtime(String),
}

impl Fault {
    pub(crate) fn of_reject(reason: RejectReason) -> Self {
        match reason {
            RejectReason::NoSession => Self::Ended(crate::ffi::EndCause::SessionEnded),
            RejectReason::Closed => Self::Ended(crate::ffi::EndCause::Closed),
            reason => Self::Rejected(reason),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboxAnswer {
    Receipt(Receipt),
    Outcome(OutboxOutcome),
    Ok,
    /// The consent of the user is saved: the receipt of the cycle that carries the repeat, with the model of its operation.
    Consented { model: String, receipt: Receipt },
    Resolved(String),
    /// A local write committed: the revision of its batch and the row the batch shows.
    Written { revision: i64, shown: Option<crate::store::Row>, files_removed: usize },
    /// The first open operation of the row belongs to the owner Transfer under this action.
    Transfer { action: String },
    Err(Fault),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LocalWriteKind {
    SetLocal,
    /// The row is not in the base yet: the value sits on the row when it lands.
    SetLocalPending,
    SetEphemeral { expire_after: Option<u64> },
    /// The file of a field leaves the row.
    Detach,
    /// A source file of the platform the library already copied (`row` is the row, `values` the field).
    AttachCopy { copy: crate::store::files::CopiedFile, name: String, mime: String },
    /// The final rows of a call on a local model or of an action without a mutation.
    Model(IntentEffects),
    /// The rows of the answer of a standalone operation: they land in one batch before the call answers.
    Landing { rows: Vec<(String, Vec<RowValue>)>, read: Option<crate::store::late_reads::LateRead> },
    /// A call that changes nothing: the row and the revision of one snapshot of the Store, without a new revision.
    Snapshot,
}

#[derive(Clone, Debug)]
pub enum OutboxInput {
    CloudRowsErased { rows: std::collections::BTreeSet<(String, String)> },
    ActivateEpoch(Epoch),
    Submit { epoch: Epoch, op: NewOp, reply: ReplyId },
    /// Transfer asks for the `op_id` of the optimistic effects it writes with the acceptance (`out_reserve_op`).
    ReserveOp { epoch: Epoch, target: ReserveTarget },
    /// `terminal_failure`: a direct upload replaces a `Failed` transfer, a retained final request (`pending_owned` or `pair_in_flight`) of its standalone operation refuses with `PreviousUploadRunning`.
    ReserveReplacement { epoch: Epoch, target: ReserveTarget, transfer_id: u64, cycle_id: u64, terminal_failure: bool },
    /// `ReserveReplacement` of an operation that waits or is sent: Outbox gives the reservation only after Session proves the request is withdrawn.
    ReserveActiveReplacement { epoch: Epoch, target: ReserveTarget, transfer_id: u64, cycle_id: u64 },
    /// The single answer of Session to the withdrawal of `req_id` of the operation `op_id` for the reservation of `transfer`.
    Withdrawn { epoch: Epoch, op_id: OpId, req_id: RequestId, transfer: u64, withdrawn: bool },
    FinishReplacement { target: ReserveTarget, committed: bool },
    /// `cancel_upload` of a transfer in `Mutating`: the operation is discarded only after its request is proven withdrawn.
    CancelTransfer { epoch: Epoch, transfer_id: u64, cycle_id: u64 },
    /// The final mutation of a transfer whose intent the batch of Transfer wrote under `op_id` (`out_submit_intent_written`).
    /// `created_at` = the time Transfer wrote into the intent of the operation.
    SubmitReserved { epoch: Epoch, op_id: OpId, op: NewOp, created_at: u64 },
    /// The highest `op_id` a restored transfer holds: `ReserveOp` gives only higher ones.
    ReservedFloor { op_id: OpId },
    AliasesRestored { aliases: BTreeMap<(String, String), String>, ended: std::collections::BTreeSet<String> },
    Restored { ops: Vec<StoredOp>, pending_lost: bool },
    RestoreFailed { error: String },
    /// The saved answers of the open that no stored operation owns: the owner removes them (`out_open_orphan_answer`).
    OrphanAnswers { request_ids: Vec<RequestId> },
    OrphanTransfers { op_ids: Vec<OpId> },
    RestoreReady { epoch: Epoch },
    /// `complete`: the registration checked the operations of the app, so a declaration that is missing now will not come.
    RegisterOperations { declarations: Vec<(String, String)>, complete: bool },
    Committed(Committed),
    Rejected(Rejected),
    /// `errors = Some(temporary)`: the answer carries errors, the codec classified them.
    Response { op_id: OpId, rows: Vec<(String, Vec<RowValue>)>, swaps: Vec<(String, String)>, stale: Vec<(String, String)>, result: Option<String>, missing: Vec<String>, errors: Option<bool> },
    MissingDestroy { op_id: OpId, stale: Vec<(String, String)> },
    /// The server accepted the mutation but the rows of its answer do not decode: the answer lands without rows (D-470).
    Unreadable { op_id: OpId, stale: Vec<(String, String)> },
    /// A write receipt of a run without a result: the operation lands with no rows and owes its rereads.
    NoData { op_id: OpId, stale: Vec<(String, String)>, owe: Vec<(String, String)> },
    TransportError { op_id: OpId, temporary: bool },
    /// The answer of Session to the `Mutate` with `req_id`: Outbox finds its operation and has the answer read.
    Answered { req_id: RequestId, outcome: crate::owners::session::AuthorOutcome },
    /// The answer could not be landed: `detail` is the text the row and the outcome show.
    Refused { op_id: OpId, temporary: bool, detail: String },
    /// What the server refusal owes a reread when it rolls the change back; it comes before its `Refused`.
    RefusalDebt { op_id: OpId, stale: Vec<(String, String)>, owe: Vec<(String, String)> },
    Dropped { op_id: OpId },
    /// The task that reads the outcome of `reply` from the Store panicked.
    OutcomeReadFailed { reply: ReplyId },
    Retry { model: String, row_id: String, action: Option<String>, reply: ReplyId },
    RetryTransfer { model: String, row_id: String, reply: ReplyId, uploads: Vec<crate::owners::store::UploadRow> },
    /// The user allows 1 repeat of the unconfirmed write `op_id` under its `key`: `Ok` once it is back in the queue.
    SendAgain { op_id: OpId, key: String, reply: ReplyId },
    Discard { model: String, row_id: String, action: Option<String>, reply: ReplyId },
    /// The discard of the operation of one transfer, addressed by the identity of the transfer and its cycle, never by the row.
    DiscardTransfer { transfer_id: u64, cycle_id: u64, reply: ReplyId },
    /// Transfer found no open transfer of the row that precedes `outbox_min`: the call continues here with the action of that operation.
    SelectedOutbox { model: String, row_id: String, action: String, kind: SelectKind, reply: ReplyId, version: u64 },
    SelectedNone { reply: ReplyId, version: u64 },
    SelectedTransfer { reply: ReplyId, transfer_id: u64, version: u64 },
    Outcome { receipt: Receipt, reply: ReplyId, discard_on_failure: bool },
    /// Answers `Ok` when no operation is on its way (the platform `settled`).
    #[cfg(test)]
    WhenQuiet { reply: ReplyId },
    /// The id a temporary id has after its `create` landed (the same id before).
    Resolve { model: String, row: String, reply: ReplyId },
    Online(Online),
    /// D-491: the physical path and the ordinary access of 1 reading when they differ; `Online(on)` is the pair `(on, on)`.
    Access { physical: bool, ordinary: bool },
    /// The generation at the start of the epoch.
    EpochStarted(EpochStarted),
    EpochEnded(EpochEnded),
    Closing,
    /// `Tick(op_id, cycle_id)`: the retry timer of an operation (Backoff, repeat of a batch).
    RetryDue { op_id: OpId, cycle_id: u64 },
    LocalWrite { model: String, epoch: Epoch, write: LocalWriteKind, row: String, values: String, reply: ReplyId },
    /// `Tick(expire)` of an ephemeral row, scheduled by the owner when the write commits: `due` is the expiry it was scheduled for.
    Expire { model: String, row: String, due: Time },
    ArmExpiry { model: String, row: String, revision: u64, deadline: u64 },
    DisarmExpiry { model: String, row: String },
    ArmReset { reset: crate::owners::store::EphemeralReset },
    ResetField { reset: crate::owners::store::EphemeralReset },
    /// An authoritative delete removed these intents and recorded `NOT_FOUND` for them: they end with it, with no `Mutate` and no rollback.
    RowsGone { ops: Vec<(OpId, crate::owners::store::OperationRemoval)> },
    /// The server deleted a row (event or NOT_FOUND answer), cascade children included: every operation of it ends (P-OUT-19).
    RowRemoved { model: String, row_id: String, revision: u64 },
    /// The temporary ids a commit of any author replaced `(model, temp, real)` or ended: the operations that wait for their fate go out with the real id or end by P-OUT-57.
    AliasFacts { swaps: Vec<(String, String, String)>, ended: Vec<(String, String)> },
    ExpireRow { model: String, row: String, revision: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitKind {
    Intent,
    Attempt,
    Land,
    Rollback,
    ErrorMark,
    Unconfirmed,
    ClearMark,
    Cause,
    Requeue,
    LocalWrite,
    RemoveRow,
    /// The record of the outcome of an operation that ended without a terminal batch: the operation leaves the memory when it commits.
    Record,
}

/// What the executor does. Store batches, `Mutate`, `MutationOutcome` and timers are `Effect::Send` and `Effect::Schedule` of the owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboxEffect {
    Reply { reply: ReplyId, answer: OutboxAnswer },
    Drained(Drained),
    Started { epoch: Epoch },
    SnapshotRequest { epoch: Epoch },
    RestoreClassified { epoch: Epoch },
    /// Read the answer of an operation outside the actor: the result is `Response` or `Refused`.
    Decode(super::answer::DecodeJob),
    /// The receipt of an operation that left the memory: the record of the Store answers.
    ReadOutcome { reply: ReplyId, op_id: OpId, cycle_id: u64 },
    /// The windows of these (model, relation) pairs are stale in memory: the answer of an action that refetches them landed.
    Stale { families: Vec<(String, String)>, rows: Vec<(String, String, String)>, revision: i64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    Rejected,
    Discarded,
    /// The discard that a proven withdrawal for `cancel_upload` started.
    UploadCancelled,
}

impl Why {
    pub(super) fn discards(self) -> bool { matches!(self, Why::Discarded | Why::UploadCancelled) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    WaitingDeclaration,
    Submitting,
    Queued,
    PersistingAttempt,
    Sending,
    Landing,
    RollingBack(Why),
    MarkingFailed,
    MarkingRetry,
    Failed,
    MarkingUnconfirmed,
    /// Quiescent: no send, no rollback, no expiry; the row stays blocked.
    Unconfirmed,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Restoring,
    Classified,
    Ready,
}

#[derive(Clone, Debug)]
pub struct QueuedOperation {
    pub op_id: OpId,
    pub op: NewOp,
    /// The time of the step that queued the operation, or the saved time of a restored one.
    pub created_at: u64,
    pub stage: Stage,
    /// The durable attempt counter of the cycle.
    pub attempts: u32,
    /// Storage refusals in a row of the batches of the operation (P-DATA-102).
    pub storage_refusals: u32,
    /// The Store refused the batch as `Invalid` after the server outcome: the batch goes again without rows (P-OUT-60).
    pub answer_rows_dropped: bool,
    pub cycle_id: u64,
    pub request_id: RequestId,
    pub sequence: u64,
    pub sends: u32,
    /// A `Mutate` of this operation left in this cycle.
    pub sent: bool,
    /// The recorded attempt has not sent its `Mutate` yet: a start sends it without a new attempt batch (P-OUT-61).
    pub attempt_unsent: bool,
    /// An unresolved `encrypted_pending` of `request_id` exists: `Restored.pending` and `pending_retained = true` set it, `pending_retained = false` clears it.
    pub pending_owned: bool,
    pub pair_in_flight: bool,
    /// `Online(false)` came while the pair was in flight (D-491): Session cancels it and answers `Dropped`, which is no failure when the phone is online again by then, the operation goes out at once.
    pub path_bounced: bool,
    /// `Sending` after a temporary failure: the backoff timer is set.
    pub waiting_retry: bool,
    /// The rows of the server answer, kept for every attempt to land them.
    pub landing: Vec<(String, Vec<RowValue>)>,
    pub missing_destroy: bool,
    pub swaps: Vec<(String, String)>,
    /// The temporary rows of the elements of a batch the answer has no row for.
    pub missing: Vec<String>,
    /// The fields of the `returns` block of the answer, as a JSON object.
    pub result: Option<String>,
    /// The (model, relation) pairs the action refetches: their windows turn stale when the answer lands.
    pub stale: Vec<(String, String)>,
    /// The (model, `node` relation) pairs that can reread a row: the receiver after a rolled back refusal, the visible ids of a receipt.
    pub owe: Vec<(String, String)>,
    /// The root row of the answer that landed (the real id of a `create`, the row an action returned).
    pub landed: Option<String>,
    /// The row the landing batch shows: the value of the confirmed outcome, fixed by that batch.
    pub shown: Option<crate::store::Row>,
    /// A batch that holds the record of the outcome of this operation was built: the operation leaves the memory when it ends.
    pub recorded: bool,
    pub outcome: Option<OutboxOutcome>,
    /// The error of the batch `MarkFailed` that is in flight, and the error shown on the row.
    pub error: Option<String>,
    /// The error of each cycle that ended with `Failed` (the outcome of a receipt is immutable).
    pub failed_errors: BTreeMap<u64, String>,
    pub retry_uploads: Vec<crate::owners::store::UploadRow>,
    /// The reason of the terminal refusal: only the outcome `Rejected` of the rollback batch carries it.
    pub reject_error: Option<String>,
    /// The `create` of the row of this operation ended without a real id: its `Rejected` tells Transfer so (D-325).
    pub row_never_created: bool,
    pub ended_dependents: Vec<OpId>,
    /// The cause of the last failed attempt and the one the operation row keeps.
    pub cause: Option<crate::value::sync::FailureKind>,
    pub cause_stored: Option<crate::value::sync::FailureKind>,
    /// A `destroy` that waits for the rollback of the unsent `create` it cancels.
    pub cancels: Option<OpId>,
    pub before_cancel: Option<Stage>,
    pub restore_element: Option<(String, String)>,
    /// A saved answer was restored: the operation is `Landing` and waits for the rows the codec reads from the saved body.
    pub rows_pending: bool,
    /// The temp ids of the body the operation waits for, read when it is queued and when a swap or the send rewrites the body.
    pub body_temps: Result<Vec<String>, String>,
    /// The user allowed the repeat of the current cycle: it never expires, and `unknown` replaces the key.
    pub consented: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Held { Retry, Discard, Cancel { transfer_id: u64, cycle_id: u64 } }
