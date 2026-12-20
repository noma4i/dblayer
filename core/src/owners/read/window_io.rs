//! Runner of the effects of `Windows`: the request of a page goes through the `Upstream` of the core, the answer comes back as
//! `WindowsInput::Upstream`. A cancelled request gives no answer.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::runtime::Handle;

use super::ports::{Admit, Rest};
use crate::owners::contract::{ErrorClass, RequestError, RequestId, TransportOutcome};
use crate::owners::read::windows::{request_task, read_task, AnswerPage, RequestKind, SavedWindow, WindowEffect, WindowKey, Windows, WindowsEffect, WindowsInput};
use crate::runtime::{Back, EffectRunner, Epoch, EpochStamp};
use crate::task::spawn_on;
use crate::transport::{CancelToken, GraphQLRequest, Response, RetryClass, TransportError};

/// The wire form of a window: how a page is asked and how its answer reads.
pub trait WindowCodec: Send + Sync + 'static {
    fn request(&self, key: &WindowKey, page: u32, cursor: Option<&str>, kind: RequestKind) -> Result<GraphQLRequest, String>;
    fn answer(&self, key: &WindowKey, page: u32, kind: RequestKind, response: Response) -> Result<AnswerPage, String>;

    fn consumes_absent_node(&self, _key: &WindowKey, _kind: RequestKind) -> bool { false }

    fn null_marker_parent(&self, _key: &WindowKey, _kind: RequestKind, _response: &Response) -> bool { false }

    fn refusal(&self, key: &WindowKey, kind: RequestKind, response: &Response) -> Option<RequestError> {
        if response.errors.is_empty() && self.null_marker_parent(key, kind, response) {
            return Some(RequestError { class: ErrorClass::Permanent, failure: crate::ffi::DbError::NotFound { detail: "the parent of the media marker is null".into() } });
        }
        if response.errors.is_empty() || (self.consumes_absent_node(key, kind) && response.absent_node()) { return None; }
        let kind = match response.answer_kind() {
            Ok(kind) => kind,
            Err(error) => return Some(RequestError { class: ErrorClass::Permanent, failure: crate::ffi::DbError::Internal { detail: error.to_string() } }),
        };
        let class = if response.errors.iter().any(|error| error.code() == Some(crate::transport::retry::INVALID_CURSOR)) { ErrorClass::InvalidCursor } else if matches!(kind, crate::transport::AnswerKind::Transient { .. }) { ErrorClass::Server } else { ErrorClass::Permanent };
        let source = TransportError::Graphql { messages: response.errors.iter().map(|error| error.message.clone()).collect(), extensions: response.extensions() };
        Some(RequestError { class, failure: crate::ffi::DbError::from(source) })
    }
}

type Open = HashMap<(RequestId, u32), CancelToken>;

pub type WindowReader = Arc<dyn Fn(&WindowKey) -> Result<Option<SavedWindow>, String> + Send + Sync>;

/// Runs the derive of the preload keys of a Store commit.
pub type Derive = Box<dyn FnMut(EpochStamp, crate::runtime::FailureWatch<Windows>) + Send>;

pub struct WindowIo {
    codec: Arc<dyn WindowCodec>,
    admit: Admit,
    gate: Arc<crate::runtime::EpochGate>,
    handle: Handle,
    counted: Option<crate::runtime::Handle>,
    open: Open,
    reader: Option<WindowReader>,
    rest: Rest<WindowsEffect>,
    derive: Option<Derive>,
    #[cfg(test)]
    flights: Option<super::ports::RequestsOnTheWay>,
}

impl WindowIo {
    pub fn new(codec: Arc<dyn WindowCodec>, (admit, gate): (Admit, Arc<crate::runtime::EpochGate>), handle: Handle, rest: Rest<WindowsEffect>) -> Self {
        Self { codec, admit, gate, handle, counted: None, open: Open::default(), reader: None, rest, derive: None, #[cfg(test)] flights: None }
    }

    #[cfg(test)]
    pub fn flights_in(mut self, flights: super::ports::RequestsOnTheWay) -> Self {
        self.flights = Some(flights);
        self
    }

    /// Starts the derive of the preload keys: the task holds the watch to its end.
    pub fn deriving(mut self, derive: Derive) -> Self {
        self.derive = Some(derive);
        self
    }

    pub fn reading(mut self, reader: WindowReader) -> Self {
        self.reader = Some(reader);
        self
    }

    /// The barrier of the owners waits for the requests this executor starts.
    pub fn counted_by(mut self, owners: crate::runtime::Handle) -> Self {
        self.counted = Some(owners);
        self
    }

    fn request(&mut self, stamp: EpochStamp, key: WindowKey, (request, attempt): (RequestId, u32), (page, epoch, kind, reason): (u32, Epoch, RequestKind, crate::transport::RequestReason), cursor: Option<String>, back: &Back<Windows>) {
        if let Err(refused) = (self.admit)(epoch) {
            return back.reply(stamp, WindowsInput::Failure { request, attempt, error: RequestError { class: ErrorClass::Permanent, failure: crate::ffi::DbError::Interrupted { detail: refused.0, discard_reason: None } } });
        }
        let token = CancelToken::new();
        self.open.retain(|_, flight| !flight.is_cancelled());
        self.open.insert((request, attempt), token.clone());
        let (codec, back, admit, gate) = (self.codec.clone(), back.clone(), self.admit.clone(), self.gate.clone());
        let launch = self.counted.as_ref().map(crate::runtime::Handle::launch);
        #[cfg(test)]
        let flights = self.flights.clone();
        spawn_on(&self.handle, crate::runtime::counted(launch, async move {
            let _watch = back.watch(request_task(request, attempt));
            gate.paused(Some(crate::runtime::Hold::Epoch(epoch))).await;
            #[cfg(test)]
            let _flight = flights.as_ref().map(super::ports::InFlight::start);
            let outcome = tokio::select! {
                biased;
                () = token.cancelled() => None,
                outcome = async {
                    if let Err(refused) = admit(epoch) { return TransportOutcome::Error(RequestError { class: ErrorClass::Permanent, failure: crate::ffi::DbError::Interrupted { detail: refused.0, discard_reason: None } }); }
                    ask((&gate, epoch), codec.as_ref(), (&key, page, kind), (cursor.as_deref(), crate::transport::WireIds::new(crate::transport::Author::Window, request, u64::from(attempt))), reason).await
                } => Some(outcome),
            };
            let delivered = outcome.filter(|_| !token.is_cancelled());
            token.cancel();
            if let Some(outcome) = delivered {
                back.reply(stamp, match outcome {
                    TransportOutcome::Response(page) => WindowsInput::Response { request, attempt, page },
                    TransportOutcome::Error(error) => WindowsInput::Failure { request, attempt, error },
                    TransportOutcome::Dropped => WindowsInput::Dropped { request, attempt },
                });
            }
        }));
    }

    fn read(&self, stamp: EpochStamp, (key, read_id): (WindowKey, u64), back: &Back<Windows>) -> Option<(WindowKey, u64)> {
        let Some(reader) = self.reader.clone() else { return Some((key, read_id)) };
        let back = back.clone();
        let launch = self.counted.as_ref().map(crate::runtime::Handle::launch);
        crate::task::spawn_blocking_on(&self.handle, launch, move || {
            let _watch = back.watch(read_task(read_id));
            let result = reader(&key);
            back.reply(stamp, WindowsInput::WindowRead { key, read_id, result });
        });
        None
    }

    fn cancel(&mut self, request: RequestId, attempt: u32) {
        if let Some(token) = self.open.remove(&(request, attempt)) {
            token.cancel();
        }
    }
}

impl EffectRunner<Windows> for WindowIo {
    fn run(&mut self, stamp: EpochStamp, effect: WindowsEffect, back: &Back<Windows>) {
        match effect {
            WindowsEffect::Window { key, effect: WindowEffect::Request { request, attempt, page, cursor, epoch, kind, reason } } => self.request(stamp, key, (request, attempt), (page, epoch, kind, reason), cursor, back),
            WindowsEffect::Window { effect: WindowEffect::Cancel { request, attempt }, .. } => self.cancel(request, attempt),
            WindowsEffect::ReadWindow { key, read_id } => {
                if let Some((key, read_id)) = self.read(stamp, (key, read_id), back) { (self.rest)(stamp, WindowsEffect::ReadWindow { key, read_id }); }
            }
            WindowsEffect::Window { effect: WindowEffect::DerivePreload { .. }, .. } if self.derive.is_some() => {
                if let Some(derive) = self.derive.as_mut() { derive(stamp, back.watch(super::windows::DERIVE_TASK)); }
            }
            other => (self.rest)(stamp, other),
        }
    }
}

async fn ask((gate, epoch): (&crate::runtime::EpochGate, Epoch), codec: &dyn WindowCodec, (key, page, kind): (&WindowKey, u32, RequestKind), (cursor, wire): (Option<&str>, crate::transport::WireIds), reason: crate::transport::RequestReason) -> TransportOutcome<AnswerPage> {
    let request = match codec.request(key, page, cursor, kind) {
        Ok(request) => request.by(wire).why(reason),
        Err(detail) => return TransportOutcome::Error(RequestError { class: ErrorClass::Permanent, failure: crate::ffi::DbError::Invalid { detail } }),
    };
    match gate.query(Some(epoch), request).await {
        Ok(response) => match codec.refusal(key, kind, &response) {
            Some(error) => TransportOutcome::Error(error),
            None => match codec.answer(key, page, kind, response) {
                Ok(answer) => TransportOutcome::Response(answer),
                Err(detail) => TransportOutcome::Error(RequestError { class: ErrorClass::Permanent, failure: crate::ffi::DbError::Invalid { detail } }),
            },
        },
        Err(error) => failure(&error),
    }
}

/// `Interrupted` = the request left and no answer came; every other error has the class of its retry policy.
pub(super) fn failure<R>(error: &TransportError) -> TransportOutcome<R> {
    if matches!(error, TransportError::Graphql { extensions: Some(extensions), .. } if extensions.code.as_deref() == Some(crate::transport::retry::INVALID_CURSOR)) {
        return TransportOutcome::Error(RequestError { class: ErrorClass::InvalidCursor, failure: crate::ffi::DbError::from(error.clone()) });
    }
    let class = match RetryClass::of_error(error) {
        _ if matches!(error, TransportError::Interrupted(_)) => return TransportOutcome::Dropped,
        RetryClass::Network => ErrorClass::Network,
        RetryClass::Server | RetryClass::Retriable => ErrorClass::Server,
        RetryClass::Fatal => ErrorClass::Permanent,
    };
    TransportOutcome::Error(RequestError { class, failure: crate::ffi::DbError::from(error.clone()) })
}

impl Drop for WindowIo {
    fn drop(&mut self) { crate::lock::assert_no_library_lock("WindowIo drop"); }
}
