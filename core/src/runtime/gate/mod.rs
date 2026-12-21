use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use super::{Cause, Clock, Epoch};
use crate::transport::{GraphQLRequest, PutReply, PutRequest, RequestRecord, Response, TransportError, Upstream};

const CLOSED: u64 = 1;
const CUT_SHIFT: u32 = 1;
const CUT_BITS: u64 = 0x7FFF_FFFF;
const EPOCH_SHIFT: u32 = 32;

type RequestSink = Arc<dyn Fn(RequestRecord) + Send + Sync>;

#[derive(Default)]
struct RefusalReaders {
    closed: bool,
    next: u64,
    senders: std::collections::HashMap<u64, (tokio::sync::mpsc::UnboundedSender<crate::ffi::SessionRefusal>, tokio::sync::watch::Sender<bool>)>,
}

type Revoked = Arc<dyn Fn(Epoch, String) -> std::pin::Pin<Box<dyn Future<Output = TransportError> + Send>> + Send + Sync>;

/// The gate of the epochs of one database: one atomic value, the epoch above, the `cut` counter in the middle and the closed bit below. The gate owns the transport of the database: the only way to it is a request through the gate, which lends it in the step that checks the epoch.
pub struct EpochGate {
    state: AtomicU64,
    transport: OnceLock<Arc<dyn Upstream>>,
    revoked: OnceLock<Revoked>,
    clock: OnceLock<Arc<dyn Clock>>,
    requests: OnceLock<RequestSink>,
    /// The open streams of `requests`: with 0 the gate records nothing.
    watching: AtomicU64,
    refusals: Mutex<RefusalReaders>,
    /// The deadlines of the sealed `RATE_LIMITED` answers, one per scope.
    pause: Mutex<Pauses>,
    /// Test builds record every request that reaches the network after `shutdown`; the gate fails the test that sent it when it is dropped.
    #[cfg(test)]
    recorder: recorder::Recorder,
}

#[cfg(test)]
mod recorder {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    #[derive(Default)]
    pub(super) struct Recorder {
        shut: AtomicBool,
        late: Mutex<Vec<String>>,
    }

    impl Recorder {
        pub(super) fn shut(&self) { self.shut.store(true, Ordering::SeqCst); }

        pub(super) fn sent(&self, what: &str) {
            if self.shut.load(Ordering::SeqCst) { self.late.lock().unwrap_or_else(|error| error.into_inner()).push(what.to_string()); }
        }
    }

    impl Drop for Recorder {
        fn drop(&mut self) {
            let late = std::mem::take(&mut *self.late.lock().unwrap_or_else(|error| error.into_inner()));
            assert!(late.is_empty() || std::thread::panicking(), "requests reached the network after the database was closed: {late:?}");
        }
    }
}

/// What a request waits behind: the pause of its epoch, or the pause of a refused first sign-in that holds the creation of a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hold {
    Epoch(Epoch),
    Start,
}

#[derive(Default)]
struct Pauses {
    epoch: Option<(Epoch, Duration)>,
    start: Option<Duration>,
}

#[derive(Clone, Copy)]
enum Admit {
    Epoch(Epoch),
    Cut(u64),
}

impl Default for EpochGate {
    fn default() -> Self { Self { state: AtomicU64::new(CLOSED), transport: OnceLock::new(), revoked: OnceLock::new(), clock: OnceLock::new(), requests: OnceLock::new(), watching: AtomicU64::new(0), refusals: Mutex::new(RefusalReaders::default()), pause: Mutex::new(Pauses::default()), #[cfg(test)] recorder: recorder::Recorder::default() } }
}

fn epoch_of(state: u64) -> u64 { state >> EPOCH_SHIFT }

fn cut_of(state: u64) -> u64 { (state >> CUT_SHIFT) & CUT_BITS }

fn pack(epoch: u64, cut: u64, closed: bool) -> u64 { (epoch.min(u64::from(u32::MAX)) << EPOCH_SHIFT) | ((cut & CUT_BITS) << CUT_SHIFT) | u64::from(closed) }

impl EpochGate {
    fn update(&self, change: impl Fn(u64) -> u64) {
        let _readers = crate::lock::lock(&self.refusals);
        let mut seen = self.state.load(Ordering::SeqCst);
        while let Err(now) = self.state.compare_exchange(seen, change(seen), Ordering::SeqCst, Ordering::SeqCst) { seen = now; }
    }

    pub fn attach(&self, transport: Arc<dyn Upstream>) { let _ = self.transport.set(transport); }

    pub(crate) fn attach_revoked(&self, revoked: Revoked) { let _ = self.revoked.set(revoked); }

    pub(crate) fn attach_requests(&self, sink: RequestSink) { let _ = self.requests.set(sink); }

    pub(crate) fn refusal_reader(self: &Arc<Self>) -> Result<Arc<crate::ffi::SessionRefusalSubscription>, crate::ffi::DbError> {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let stopped = tokio::sync::watch::channel(false).0;
        let mut readers = crate::lock::lock(&self.refusals);
        if readers.closed { return Err(crate::ffi::DbError::Closed { detail: "the database is closed".into() }); }
        readers.next += 1;
        let id = readers.next;
        readers.senders.insert(id, (sender, stopped.clone()));
        Ok(crate::ffi::SessionRefusalSubscription::new(self, id, receiver, stopped))
    }

    pub(crate) fn remove_refusal_reader(&self, id: u64) {
        let removed = crate::lock::lock(&self.refusals).senders.remove(&id);
        drop(removed);
    }

    pub(crate) fn report_refusal(&self, epoch: Epoch, reason: crate::ffi::SessionRefusalReason) {
        let senders = {
            let readers = crate::lock::lock(&self.refusals);
            if readers.closed || !self.admits(epoch) { return; }
            readers.senders.values().map(|(sender, _)| sender.clone()).collect::<Vec<_>>()
        };
        let event = crate::ffi::SessionRefusal { epoch, reason };
        for sender in senders { let _ = crate::lock::effect(|| sender.send(event)); }
    }

    pub(crate) fn watch_requests(&self, plus: bool) {
        if plus { self.watching.fetch_add(1, Ordering::SeqCst); } else { let _ = self.watching.try_update(Ordering::SeqCst, Ordering::SeqCst, |open| open.checked_sub(1)); }
    }

    pub(crate) fn watching_requests(&self) -> bool { self.watching.load(Ordering::SeqCst) != 0 }

    /// A request that passed the gate goes to the open `requests` streams; with none open the record is not built.
    pub(crate) fn note(&self, record: impl FnOnce() -> RequestRecord) {
        if !self.watching_requests() { return; }
        if let Some(sink) = self.requests.get() { crate::lock::effect(|| sink(record())); }
    }

    fn note_graphql(&self, request: &GraphQLRequest) {
        self.note(|| RequestRecord { operation: request.operation_name.clone(), variables_json: request.variables.to_string(), reason: request.reason });
    }

    pub(crate) fn attach_clock(&self, clock: Arc<dyn Clock>) { let _ = self.clock.set(clock); }

    /// A sealed `RATE_LIMITED` body with `retryAfter` N >= 1 holds the requests of `hold` until now + N s; the later deadline of the scope wins. An answer for an epoch that ended sets nothing, and a new epoch never inherits the deadline of the old one.
    pub(crate) fn note_rate_limit(&self, hold: Hold, body: &str) {
        let Some(clock) = self.clock.get() else { return };
        let Ok(body) = serde_json::from_str::<serde_json::Value>(body) else { return };
        let Some(after) = crate::transport::rate_limit_pause(&body) else { return };
        let deadline = clock.now().saturating_add(Duration::from_secs(after));
        let mut pauses = crate::lock::lock(&self.pause);
        if matches!(hold, Hold::Epoch(epoch) if !self.admits(epoch)) { return; }
        match hold {
            Hold::Start => pauses.start = Some(pauses.start.map_or(deadline, |held| held.max(deadline))),
            Hold::Epoch(epoch) => pauses.epoch = Some((epoch, pauses.epoch.filter(|(held, _)| *held == epoch).map_or(deadline, |(_, held)| held.max(deadline)))),
        }
    }

    fn deadline(&self, hold: Hold) -> Option<Duration> {
        let pauses = crate::lock::lock(&self.pause);
        match hold {
            Hold::Start => pauses.start,
            Hold::Epoch(epoch) => pauses.epoch.filter(|(held, _)| *held == epoch).map(|(_, deadline)| deadline),
        }
    }

    /// The deadline of `hold` while it still holds requests.
    pub(crate) fn held_until(&self, hold: Hold) -> Option<Duration> {
        let deadline = self.deadline(hold)?;
        (self.clock.get()?.now() < deadline).then_some(deadline)
    }

    /// Waits until the pause of `hold` ends: a request that waits here is not on the way yet. `None` waits for nothing.
    pub(crate) async fn paused(&self, hold: Option<Hold>) {
        let (Some(clock), Some(hold)) = (self.clock.get(), hold) else { return };
        while let Some(deadline) = self.held_until(hold) { clock.sleep_until(deadline).await }
    }

    pub fn has_transport(&self) -> bool { self.transport.get().is_some() }

    fn lend(&self, epoch: Option<Epoch>, variables: Option<&mut serde_json::Value>) -> Result<Arc<dyn Upstream>, TransportError> {
        if epoch.is_some_and(|epoch| !self.admits(epoch)) {
            return Err(TransportError::Interrupted("the epoch ended before the request was sent".into()));
        }
        if let Some(variables) = variables {
            let mut found = false;
            crate::identity::walk_temp_ids(variables, &mut |_| found = true);
            if found { return Err(TransportError::Invalid("the request carries a temporary id".into())); }
        }
        #[cfg(test)]
        self.recorder.sent("lend");
        self.transport.get().cloned().ok_or_else(|| TransportError::Network("the database has no transport".into()))
    }

    /// A request to the network of `epoch` (`None` belongs to no epoch): the epoch check, the borrow of the transport, the call and the first poll of its future run in one synchronous stretch, a closed gate ends the request as `Interrupted` without a transport to call. The borrow lasts as long as the call.
    pub async fn query(&self, epoch: Option<Epoch>, mut request: GraphQLRequest) -> Result<Response, TransportError> {
        self.paused(epoch.map(Hold::Epoch)).await;
        let transport = self.lend(epoch, Some(&mut request.variables))?;
        request.epoch = epoch;
        self.note_graphql(&request);
        self.answer(epoch, transport.query(request).await).await
    }

    pub async fn mutate(&self, epoch: Option<Epoch>, mut request: GraphQLRequest) -> Result<Response, TransportError> {
        self.paused(epoch.map(Hold::Epoch)).await;
        let transport = self.lend(epoch, Some(&mut request.variables))?;
        self.note_graphql(&request);
        self.answer(epoch, transport.mutate(request).await).await
    }

    /// The session of `epoch` ended by the server: the one way every origin of the end (HTTP answer, cable close) enters `Session`.
    pub(crate) async fn server_ended(&self, epoch: Epoch, detail: String) -> TransportError {
        match self.revoked.get() {
            Some(revoked) => revoked(epoch, detail).await,
            None => TransportError::Session { code: crate::transport::SessionCode::SessionEnded, detail },
        }
    }

    async fn answer(&self, epoch: Option<Epoch>, result: Result<Response, TransportError>) -> Result<Response, TransportError> {
        if let (Some(epoch), Err(TransportError::Session { code: crate::transport::SessionCode::RateLimited, detail })) = (epoch, &result) { self.note_rate_limit(Hold::Epoch(epoch), detail); }
        match (epoch, result) {
            (Some(epoch), Err(TransportError::Session { code: crate::transport::SessionCode::SessionEnded, detail })) => Err(self.server_ended(epoch, detail).await),
            (_, result) => result,
        }
    }

    pub async fn put(&self, epoch: Option<Epoch>, request: PutRequest) -> Result<PutReply, TransportError> {
        self.paused(epoch.map(Hold::Epoch)).await;
        let transport = self.lend(epoch, None)?;
        self.note(|| RequestRecord { operation: "put".into(), variables_json: serde_json::json!({ "operation": request.identity.operation_id, "item": request.identity.item_id }).to_string(), reason: request.reason });
        transport.put(request).await
    }

    pub fn open(&self, epoch: Epoch) { self.update(|state| pack(epoch, cut_of(state), false)); }

    pub fn end(&self, epoch: Epoch, cause: Cause) {
        let grown = u64::from(matches!(cause, Cause::SessionReset | Cause::ServerEnded));
        self.update(|state| pack(epoch_of(state), cut_of(state) + grown, state & CLOSED != 0 || epoch_of(state) == epoch.min(u64::from(u32::MAX))));
    }

    pub fn close(&self, epoch: Epoch) { self.end(epoch, Cause::IdentityChanged); }

    pub fn shutdown(&self) {
        let senders = {
            let mut readers = crate::lock::lock(&self.refusals);
            let state = self.state.load(Ordering::SeqCst);
            self.state.store(pack(epoch_of(state), cut_of(state) + 1, true), Ordering::SeqCst);
            readers.closed = true;
            std::mem::take(&mut readers.senders)
        };
        for (_, (_, stopped)) in &senders { crate::lock::effect(|| stopped.send_replace(true)); }
        drop(senders);
        #[cfg(test)]
        self.recorder.shut();
    }

    pub fn cut(&self) -> u64 { cut_of(self.state.load(Ordering::SeqCst)) }

    pub fn admits(&self, epoch: Epoch) -> bool { self.accepts(Admit::Epoch(epoch)) }

    fn accepts(&self, admit: Admit) -> bool {
        let state = self.state.load(Ordering::SeqCst);
        match admit {
            Admit::Epoch(epoch) => state & CLOSED == 0 && epoch_of(state) == epoch.min(u64::from(u32::MAX)),
            Admit::Cut(cut) => cut_of(state) == cut,
        }
    }
}

/// A request to the network of `epoch`: the gate check, the call of the transport method and the first poll of its future run in one synchronous stretch, a closed gate ends the request as `Interrupted` without calling the transport. `None` is a step that belongs to no epoch.
pub async fn send_in_epoch<T, F: Future<Output = Result<T, TransportError>>>(gate: &EpochGate, epoch: Option<Epoch>, request: impl FnOnce() -> F) -> Result<T, TransportError> {
    gate.paused(epoch.map(Hold::Epoch)).await;
    if epoch.is_some_and(|epoch| !gate.admits(epoch)) {
        return Err(TransportError::Interrupted("the epoch ended before the request was sent".into()));
    }
    #[cfg(test)]
    gate.recorder.sent("send_in_epoch");
    request().await
}

pub async fn send_in_cut<T, F: Future<Output = Result<T, TransportError>>>(gate: &EpochGate, cut: u64, request: impl FnOnce() -> F) -> Result<Result<T, TransportError>, GateClosed> {
    let hold = Hold::Epoch(epoch_of(gate.state.load(Ordering::SeqCst)));
    send_in_cut_held(gate, (cut, Some(hold)), request).await
}

/// `send_in_cut` that waits behind `hold`: the first sign-in waits for the start pause, a sessionless call for none.
pub(crate) async fn send_in_cut_held<T, F: Future<Output = Result<T, TransportError>>>(gate: &EpochGate, (cut, hold): (u64, Option<Hold>), request: impl FnOnce() -> F) -> Result<Result<T, TransportError>, GateClosed> {
    gate.paused(hold).await;
    if !gate.accepts(Admit::Cut(cut)) { return Err(GateClosed); }
    #[cfg(test)]
    gate.recorder.sent("send_in_cut");
    Ok(request().await)
}

#[derive(Debug, PartialEq, Eq)]
pub struct GateClosed;

#[cfg(test)]
mod tests;
