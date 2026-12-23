//! Executor of the effects of Calls: a query goes to the transport, a mutation goes through the owner Session.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::Value;
use tokio::task::AbortHandle;

use super::{LifeReply, Ports, Wiring};
use crate::owners::calls::{CallError, CallKind, Calls, CallsEffect, CallsInput};
use crate::owners::contract::{ErrorClass, RequestId};
use crate::owners::lifecycle::{LifecycleInput, Peer};
use crate::owners::network::NetworkInput;
use crate::owners::session::{AuthorOutcome, SessionInput, CALLS_AUTHOR};
use crate::runtime::{Back, EffectRunner, EpochStamp, OutcomeId};
use crate::transport::{GraphQLRequest, TransportError};

pub(super) struct CallsRunner {
    wiring: Arc<Wiring>,
    session: Option<Arc<crate::transport::Exchange>>,
    executor: tokio::runtime::Handle,
    returns: Arc<HashMap<String, crate::schema::OperationSpec>>,
    running: HashMap<u64, AbortHandle>,
}

pub(super) fn calls_input(call_id: u64, root: &str, result: Result<crate::transport::Response, TransportError>) -> CallsInput {
    match result {
        Ok(response) => {
            let Ok(kind) = response.answer_kind() else { return CallsInput::TransportError { call_id, error: CallError::InvalidResponse } };
            response_input(call_id, root, response, kind)
        }
        Err(error) => CallsInput::TransportError { call_id, error: call_error(crate::ffi::DbError::from(error)) },
    }
}

fn response_input(call_id: u64, root: &str, response: crate::transport::Response, kind: crate::transport::AnswerKind) -> CallsInput {
    let body = response.data.as_ref().and_then(|data| data.get(root).filter(|value| !value.is_null()).map(Value::to_string));
    CallsInput::Response { call_id, body, data: response.data, errors: response.errors, kind }
}

/// The one translation of a typed refusal into the answer of a call: the class and the fields stay.
fn call_error(error: crate::ffi::DbError) -> CallError {
    use crate::ffi::DbError;
    match error {
        DbError::Network { .. } => CallError::Network,
        DbError::Graphql { messages, extensions } => CallError::Graphql { messages, extensions },
        DbError::Session { code, detail } => CallError::Session { code, detail },
        DbError::Http { status, detail } => CallError::Http { status, detail },
        DbError::Unauthorized { .. } => CallError::Unauthorized,
        DbError::Interrupted { .. } => CallError::Interrupted,
        DbError::NoSession { .. } => CallError::NoSession,
        typed => CallError::Failed(typed),
    }
}

pub(super) fn answer_input(call_id: u64, root: &str, outcome: AuthorOutcome) -> CallsInput {
    match outcome {
        AuthorOutcome::Response { body: text, kind, .. } => match serde_json::from_str::<Value>(&text) {
            Ok(body) => match crate::transport::encrypted::response_from_answer_with_kind(crate::transport::encrypted::Answer { sequence: None, body }, kind.clone()) {
                Ok(response) => response_input(call_id, root, response, kind),
                Err(error) => calls_input(call_id, root, Err(error)),
            },
            Err(error) => calls_input(call_id, root, Err(TransportError::Decode(error.to_string()))),
        },
        AuthorOutcome::Dropped => CallsInput::Dropped { call_id },
        AuthorOutcome::Error { error: crate::owners::session::SessionError::NotSent, .. } => CallsInput::TransportError { call_id, error: CallError::NotSent },
        AuthorOutcome::Error { error: crate::owners::session::SessionError::ResponseTooLarge { limit }, pending_retained: true, .. } => CallsInput::TransportError { call_id, error: CallError::Failed(crate::ffi::DbError::ResponseTooLarge { limit }) },
        AuthorOutcome::Error { class: ErrorClass::Network | ErrorClass::Server, pending_retained: true, .. } => CallsInput::Dropped { call_id },
        AuthorOutcome::Error { error, .. } => CallsInput::TransportError { call_id, error: call_error(crate::ffi::session_failure(error)) },
    }
}

struct CallRequest {
    call_id: u64,
    request_id: RequestId,
    epoch: crate::runtime::Epoch,
    operation: String,
    variables: String,
    document: String,
    root: String,
    kind: CallKind,
    reason: crate::transport::RequestReason,
}

impl CallsRunner {
    pub fn new(wiring: Arc<Wiring>, ports: &Ports) -> Self {
        Self { wiring, session: ports.exchange.clone(), executor: ports.executor.clone(), returns: ports.returns.clone(), running: HashMap::new() }
    }

    /// A query of an encrypted database whose answer lands rows goes after the direct writes that Session holds (P-DATA-125).
    fn admit_or_query(&mut self, call: CallRequest, back: &Back<Calls>) {
        let ordered = self.session.is_some() && self.wiring.addresses().is_some_and(|addresses| addresses.session.is_some()) && self.returns.get(&call.operation).is_some_and(|read| !read.lands.is_empty());
        if ordered { self.wiring.to_session(SessionInput::AdmitRead { call_id: call.call_id, request_id: call.request_id, operation: call.operation }); }
        else { self.query(call, back); }
    }

    fn query(&mut self, call: CallRequest, back: &Back<Calls>) {
        let CallRequest { call_id, request_id, epoch, operation, variables, document, root, kind, reason } = call;
        if !self.wiring.gate.has_transport() { return back.reply(EpochStamp::Control, CallsInput::TransportError { call_id, error: CallError::Invalid }); }
        let back = back.clone();
        let (launch, gate) = (self.wiring.handle.launch(), self.wiring.gate.clone());
        #[cfg(test)]
        let flight = crate::owners::read::InFlight::start(&self.wiring.flights);
        let task = crate::task::spawn_on(&self.executor, crate::runtime::counted(Some(launch), async move {
            let _watch = back.watch(call_id);
            #[cfg(test)]
            let _flight = flight;
            let variables: Value = serde_json::from_str(&variables).unwrap_or(Value::Null);
            let request = GraphQLRequest::new(document.clone(), operation, variables).why(reason).by(crate::transport::WireIds::new(crate::transport::Author::Calls, request_id, crate::transport::WireIds::next_attempt()));
            crate::lock::assert_no_library_lock("Transport::request");
            let result = match kind {
                CallKind::Mutate => gate.mutate(Some(epoch), request).await,
                CallKind::Query => gate.query(Some(epoch), request).await,
            };
            back.reply(EpochStamp::Control, calls_input(call_id, &root, result));
        }));
        self.track(request_id, task.abort_handle());
    }

    fn track(&mut self, request_id: RequestId, handle: AbortHandle) {
        self.running.retain(|_, running| !running.is_finished());
        self.running.insert(request_id, handle);
    }

    fn forget(&mut self, request_id: RequestId) {
        self.wiring.calls_answers.forget(OutcomeId::from_raw(request_id));
        if let Some(task) = self.running.remove(&request_id) {
            crate::lock::effect(|| task.abort());
        }
    }

    fn mutate(&mut self, call: CallRequest, back: &Back<Calls>) {
        let Some(client) = self.session.clone() else { return self.query(call, back) };
        let CallRequest { call_id, request_id, epoch, operation, variables, document, root, .. } = call;
        let variables: Value = serde_json::from_str(&variables).unwrap_or(Value::Null);
        let mut body = crate::transport::encrypted::graphql_body(&GraphQLRequest::new(document, operation, variables), true);
        let Ok(_) = client.receipted(&mut body, || Ok::<_, std::convert::Infallible>(uuid::Uuid::new_v4().to_string()));
        let waiter = self.wiring.calls_answers.register_as(request_id, epoch);
        let back = back.clone();
        let task = crate::task::spawn_on(&self.executor, crate::runtime::counted(None, async move {
            let _watch = back.watch(call_id);
            if let crate::runtime::Outcome::Value(outcome) = waiter.wait().await { back.reply(EpochStamp::Control, answer_input(call_id, &root, outcome)); }
        }));
        self.track(request_id, task.abort_handle());
        self.wiring.to_session(mutate_input(request_id, epoch, client.graphql_path().to_string(), body.to_string()));
    }
}

pub(super) fn mutate_input(req_id: RequestId, epoch: crate::runtime::Epoch, path: String, body: String) -> SessionInput {
    SessionInput::Mutate { author: CALLS_AUTHOR, owner: Some(crate::owners::session::MutateOwner::Detached), req_id, epoch, path, body, purpose: 0 }
}

impl EffectRunner<Calls> for CallsRunner {
    fn run(&mut self, _stamp: EpochStamp, effect: CallsEffect, back: &Back<Calls>) {
        match effect {
            CallsEffect::Request { call_id, request_id, operation, variables, definition, epoch, reason } => {
                let crate::owners::calls::CallDefinition { kind, document, root } = definition;
                let call = CallRequest { call_id, request_id, epoch, operation, variables, document, root, kind, reason };
                match kind {
                    CallKind::Query => self.admit_or_query(call, back),
                    CallKind::Mutate => self.mutate(call, back),
                };
            }
            CallsEffect::Issue { call_id, request_id, operation, variables, definition, epoch, reason } => {
                let crate::owners::calls::CallDefinition { kind, document, root } = definition;
                self.query(CallRequest { call_id, request_id, epoch, operation, variables, document, root, kind, reason }, back);
            }
            CallsEffect::Cancel { request_id, kind } => match kind {
                CallKind::Query => {
                    if let Some(task) = self.running.remove(&request_id) {
                        crate::lock::effect(|| task.abort());
                    } else {
                        self.wiring.to_session(SessionInput::ForgetRead { request_id });
                    }
                }
                CallKind::Mutate => {
                    self.forget(request_id);
                    self.wiring.to_session(SessionInput::Cancel { req_id: request_id });
                }
            },
            CallsEffect::Release { request_id } => {
                self.running.remove(&request_id);
                self.wiring.to_session(SessionInput::Release { req_id: request_id });
            }
            CallsEffect::Reply { id, answer } => {
                self.wiring.outcomes.settle(OutcomeId::from_raw(id), LifeReply::Call(answer));
            }
            CallsEffect::SnapshotRequest { epoch } => self.wiring.to_network(NetworkInput::SnapshotRequest { owner: Peer::Calls, epoch }),
            CallsEffect::Drained(drained) => self.wiring.to_lifecycle(LifecycleInput::Drained(drained)),
        }
    }
}
