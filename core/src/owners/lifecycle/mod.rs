//! Owner `Lifecycle`: the epoch, the identity of the session, the model generation and the close.
//! Every output is an effect for the executor: it publishes, broadcasts the control inputs and sends the Store its requests.

use std::collections::BTreeSet;

use super::contract::{CredentialCommitted, Drained, Published, PublishedState, ReplyId, ServerEnded};
use crate::runtime::{Cause, Effect, Effects, Epoch, StateOwner, Time};

pub type Identity = u64;
pub type EraseId = u64;
pub type PublicationId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Peer {
    Network,
    Session,
    Windows,
    Feed,
    Deliveries,
    Outbox,
    Transfer,
    Calls,
    LocalWrites,
    Rounds,
    Cloud,
}

/// `all owners` of the table.
pub const ALL_OWNERS: [Peer; 11] = [Peer::Network, Peer::Session, Peer::Windows, Peer::Feed, Peer::Deliveries, Peer::Outbox, Peer::Transfer, Peer::Calls, Peer::LocalWrites, Peer::Rounds, Peer::Cloud];

impl Peer {
    pub fn name(self) -> &'static str {
        match self {
            Self::Network => "network",
            Self::Session => "session",
            Self::Windows => "windows",
            Self::Feed => "feed",
            Self::Deliveries => "deliveries",
            Self::Outbox => "outbox",
            Self::Transfer => "transfer",
            Self::Calls => "calls",
            Self::LocalWrites => "local_writes",
            Self::Rounds => "rounds",
            Self::Cloud => "cloud",
        }
    }

    fn named(name: &str) -> Option<Self> { ALL_OWNERS.into_iter().find(|peer| peer.name() == name) }
}

/// An erase in the Store without an answer, with the waits bound to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Erase {
    pub id: EraseId,
    /// The generation reserved for this erase (`issued_generation` + 1 at the time of issue).
    pub target: u64,
    pub replies: Vec<ReplyId>,
}

/// The restore of the intents of an epoch with an identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restoring {
    pub epoch: Epoch,
    pub start_waiting: BTreeSet<Peer>,
    pub restore_waiting: BTreeSet<Peer>,
    pub open_reply: Option<ReplyId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LifecyclePhase {
    NoSession { epoch: Epoch },
    Session { epoch: Epoch, identity: Identity },
    Ending { epoch_old: Epoch, cause: Cause, next: Option<CredentialCommitted>, failed: bool, erase_credential: bool, erases: Vec<Erase> },
    Closing { waiting: BTreeSet<Peer>, erases: Vec<Erase>, close_replies: Vec<ReplyId>, store_closing: bool, store_closed: bool, observers_stopped: bool },
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleError {
    Storage,
    Closed,
    Runtime,
    Interrupted,
}

/// The epoch whose `EpochStarted` waits for the first `Saved` of an active publication of the epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Started {
    pub epoch: Epoch,
    pub identity: Option<Identity>,
    pub generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub id: PublicationId,
    pub published: Published,
    pub replies: Vec<ReplyId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LifecycleEffect {
    /// The cell at once, the Store saves the value as `publication_id`.
    Publish { publication_id: PublicationId, published: Published },
    /// The cell only: the Store did not save the value.
    PublishCell(Published),
    EpochStarted { epoch: Epoch, identity: Option<Identity>, generation: u64 },
    EpochEnded { epoch: Epoch, cause: Cause },
    Closing,
    StopObserving,
    ClearAccount { epoch_old: Epoch, cause: Cause, generation_new: u64, erase_id: EraseId },
    ReadIntents { epoch: Epoch },
    RestoreReady { epoch: Epoch },
    StoreClose,
    Reply { id: ReplyId, result: Result<(), LifecycleError> },
}

#[derive(Clone, Debug)]
pub enum LifecycleInput {
    Open { saved_epoch: Epoch, saved_generation: u64, saved_identity: Option<Identity>, saved_pending_authentication: bool, saved_unowned_pending: bool, reply: Option<ReplyId> },
    /// The saved identity has no secret: the boot ends the epoch it would start and erases the account, `reply` waits for the signed-out `Saved`.
    OpenReset { saved_epoch: Epoch, saved_generation: u64, reply: Option<ReplyId> },
    CredentialCommitted(CredentialCommitted),
    SessionReset { reply: Option<ReplyId> },
    ServerEnded(ServerEnded),
    Cleared { erase_id: EraseId },
    ClearFailed { erase_id: EraseId, error: String },
    Saved { publication_id: PublicationId },
    SaveFailed { publication_id: PublicationId, error: String },
    StoreClosed,
    ObserversStopped,
    ExecutorFailed { executor: String },
    Close { reply: ReplyId },
    Drained(Drained),
    Started { owner: Peer, epoch: Epoch },
    RestoreClassified { owner: Peer, epoch: Epoch },
    /// The platform is online (`true`) or not: only `true` repeats a refused save.
    Online(bool),
    Foreground,
    /// `Tick`, `EpochEnded` and `Closing` are not inputs of Lifecycle.
    Idle,
}

pub struct LifecycleState {
    phase: LifecyclePhase,
    published: Published,
    publishing: Vec<Publication>,
    /// The value of `PublishedCell`: restricting publications are written at once, active ones at `Saved`.
    cell: Published,
    cell_publication: PublicationId,
    ended_up_to: Option<Epoch>,
    restoring: Option<Restoring>,
    open_reply: Option<ReplyId>,
    starting: Option<Started>,
    next_publication: PublicationId,
    next_erase: EraseId,
    /// `issued_generation`: the highest generation reserved for an erase.
    allocated: u64,
}

fn reply_all(replies: Vec<ReplyId>, result: Result<(), LifecycleError>, fx: &mut Vec<LifecycleEffect>) {
    fx.extend(replies.into_iter().map(|id| LifecycleEffect::Reply { id, result }));
}

fn restricting(state: PublishedState) -> bool { matches!(state, PublishedState::Ending | PublishedState::EndingFailed | PublishedState::Closing | PublishedState::StorageFailed) }

fn settled_state(identity: Option<Identity>) -> PublishedState { if identity.is_some() { PublishedState::Session } else { PublishedState::NoSession } }

fn settled(epoch: Epoch, identity: Option<Identity>) -> LifecyclePhase {
    match identity {
        Some(identity) => LifecyclePhase::Session { epoch, identity },
        None => LifecyclePhase::NoSession { epoch },
    }
}

fn take_erase(erases: &mut Vec<Erase>, id: EraseId) -> Option<Erase> {
    let at = erases.iter().position(|erase| erase.id == id)?;
    Some(erases.remove(at))
}

impl Default for LifecycleState {
    fn default() -> Self { Self::new() }
}

impl LifecycleState {
    /// Before `Open`: no session, epoch 0.
    pub fn new() -> Self {
        Self { phase: LifecyclePhase::NoSession { epoch: 0 }, published: Published::initial(), publishing: Vec::new(), cell: Published::initial(), cell_publication: 0, ended_up_to: None, restoring: None, open_reply: None, starting: None, next_publication: 1, next_erase: 1, allocated: 0 }
    }

    pub fn phase(&self) -> &LifecyclePhase { &self.phase }

    pub fn published(&self) -> &Published { &self.published }

    pub fn publishing(&self) -> &[Publication] { &self.publishing }

    pub fn cell(&self) -> &Published { &self.cell }

    pub fn restoring(&self) -> Option<&Restoring> { self.restoring.as_ref() }

    fn publish(&mut self, replies: Vec<ReplyId>, fx: &mut Vec<LifecycleEffect>) {
        let id = self.next_publication;
        self.next_publication += 1;
        fx.push(LifecycleEffect::Publish { publication_id: id, published: self.published.clone() });
        if restricting(self.published.state) {
            self.cell = self.published.clone();
            self.cell_publication = id;
        }
        self.publishing.push(Publication { id, published: self.published.clone(), replies });
    }

    fn set_published(&mut self, epoch: Epoch, identity: Option<Identity>, generation: u64, state: PublishedState, pending_authentication: bool) {
        self.published = Published { epoch, identity, generation, state, pending_authentication: identity.is_some() && pending_authentication, closed: false };
    }

    fn start(&mut self, epoch: Epoch, identity: Option<Identity>, generation: u64, pending_authentication: bool, replies: Vec<ReplyId>, fx: &mut Vec<LifecycleEffect>) {
        self.set_published(epoch, identity, generation, settled_state(identity), pending_authentication);
        if identity.is_some() {
            self.restoring = Some(self.new_restoring(epoch, None));
        }
        self.starting = Some(Started { epoch, identity, generation });
        self.publish(replies, fx);
    }

    fn new_restoring(&self, epoch: Epoch, open_reply: Option<ReplyId>) -> Restoring {
        Restoring { epoch, start_waiting: [Peer::Outbox, Peer::Transfer].into(), restore_waiting: [Peer::Outbox, Peer::Transfer, Peer::Session].into(), open_reply }
    }

    fn restore_progress(&mut self, epoch: Epoch, fx: &mut Vec<LifecycleEffect>) {
        let Some(restoring) = self.restoring.as_ref().filter(|restoring| restoring.epoch == epoch) else { return };
        if restoring.start_waiting.is_empty() {
            fx.push(LifecycleEffect::ReadIntents { epoch });
        }
        if restoring.restore_waiting.is_empty() {
            self.finish_restore(epoch, fx);
        }
    }

    fn finish_restore(&mut self, epoch: Epoch, fx: &mut Vec<LifecycleEffect>) {
        let Some(restoring) = self.restoring.take() else { return };
        reply_all(restoring.open_reply.into_iter().collect(), Ok(()), fx);
        fx.push(LifecycleEffect::RestoreReady { epoch });
    }

    /// The restore of an epoch that ended, or of a close, ends with the wait of `open`.
    fn drop_restoring(&mut self, result: Result<(), LifecycleError>, fx: &mut Vec<LifecycleEffect>) {
        if let Some(restoring) = self.restoring.take() {
            reply_all(restoring.open_reply.into_iter().collect(), result, fx);
        }
    }

    /// The epoch of a restore ended by a new identity or a reset: `open` already passed `Saved` -> `Ok`, its publication still waits -> `Interrupted`.
    fn end_restoring(&mut self, fx: &mut Vec<LifecycleEffect>) {
        let saved = self.restoring.as_ref().is_some_and(|restoring| self.starting.as_ref().is_none_or(|starting| starting.epoch != restoring.epoch));
        self.drop_restoring(if saved { Ok(()) } else { Err(LifecycleError::Interrupted) }, fx);
    }

    fn ended(&mut self, epoch: Epoch) {
        self.ended_up_to = Some(self.ended_up_to.map_or(epoch, |ended| ended.max(epoch)));
        self.starting = self.starting.take().filter(|starting| starting.epoch > epoch);
    }

    fn new_erase(&mut self, replies: Vec<ReplyId>) -> Erase {
        let id = self.next_erase;
        self.next_erase += 1;
        self.allocated = self.allocated.max(self.published.generation) + 1;
        Erase { id, target: self.allocated, replies }
    }

    fn closing(&mut self, erases: Vec<Erase>, close_replies: Vec<ReplyId>, end: Option<Epoch>, fx: &mut Vec<LifecycleEffect>) -> LifecyclePhase {
        self.published.state = PublishedState::Closing;
        self.published.closed = true;
        self.publish(Vec::new(), fx);
        self.drop_restoring(Err(LifecycleError::Closed), fx);
        if let Some(id) = self.open_reply.take() {
            if let Some(publication) = self.publishing.iter_mut().find(|publication| publication.replies.contains(&id)) {
                publication.replies.retain(|reply| *reply != id);
                reply_all(vec![id], Err(LifecycleError::Closed), fx);
            }
        }
        if let Some(epoch) = end {
            self.ended(epoch);
            fx.push(LifecycleEffect::EpochEnded { epoch, cause: Cause::Close });
        }
        fx.push(LifecycleEffect::Closing);
        fx.push(LifecycleEffect::StopObserving);
        LifecyclePhase::Closing { waiting: ALL_OWNERS.into_iter().collect(), erases, close_replies, store_closing: false, store_closed: false, observers_stopped: false }
    }

    /// `Ending` entered from a state with a live epoch: `EpochEnded` · `Publish` · `ClearAccount`.
    fn ending(&mut self, epoch: Epoch, cause: Cause, next: Option<CredentialCommitted>, mut erases: Vec<Erase>, replies: Vec<ReplyId>, fx: &mut Vec<LifecycleEffect>) {
        self.end_restoring(fx);
        self.ended(epoch);
        fx.push(LifecycleEffect::EpochEnded { epoch, cause });
        self.published.state = PublishedState::Ending;
        self.publish(Vec::new(), fx);
        let erase = self.new_erase(replies);
        fx.push(LifecycleEffect::ClearAccount { epoch_old: epoch, cause, generation_new: erase.target, erase_id: erase.id });
        erases.push(erase);
        self.phase = LifecyclePhase::Ending { epoch_old: epoch, cause, next, failed: false, erase_credential: false, erases };
    }

}

pub struct Lifecycle;

#[cfg(test)]
pub(crate) static LOGIN_ENDING_INPUTS: [std::sync::atomic::AtomicUsize; 2] = [const { std::sync::atomic::AtomicUsize::new(0) }; 2];

impl StateOwner for Lifecycle {
    const EPOCHED: bool = false;

    type State = LifecycleState;
    type Input = LifecycleInput;
    type Effect = LifecycleEffect;

    #[cfg(test)]
    fn diagnostic(state: &LifecycleState) -> Option<String> {
        Some(format!("phase={:?}, restoring={:?}, starting={}", state.phase, state.restoring.as_ref().map(|restoring| (restoring.epoch, &restoring.start_waiting, &restoring.restore_waiting)), state.starting.is_some()))
    }

    fn step(state: &mut LifecycleState, input: LifecycleInput, _now: Time) -> Effects<Self> {
        #[cfg(test)]
        if let LifecycleInput::CredentialCommitted(ref credential) = input {
            let index = match &state.phase {
                LifecyclePhase::Session { identity, .. } if *identity != credential.identity => Some(0),
                LifecyclePhase::Ending { .. } if state.published.identity != Some(credential.identity) => Some(1),
                _ => None,
            };
            if let Some(index) = index { LOGIN_ENDING_INPUTS[index].fetch_add(1, std::sync::atomic::Ordering::SeqCst); }
        }
        let mut fx = Vec::new();
        state.run(input, &mut fx);
        fx.into_iter().map(Effect::Run).collect()
    }

    fn epoch_ended(_epoch: Epoch, _cause: Cause) -> LifecycleInput { LifecycleInput::Idle }

    fn closing() -> LifecycleInput { LifecycleInput::Idle }

    fn executor_failed(executor: &str, _pending: Vec<crate::runtime::EffectId>) -> Vec<LifecycleInput> { vec![LifecycleInput::ExecutorFailed { executor: executor.to_string() }] }
}

mod flow;
