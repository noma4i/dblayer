//! P-DATA-125: an encrypted direct query waits until every earlier direct mutation pair of its target models leaves Session.

use super::*;
use std::collections::HashMap;

/// One query attempt and the pairs it saw at its admission: a mutation that arrives later is not among them.
pub(super) struct WaitingRead {
    call_id: u64,
    request_id: RequestId,
    blockers: Vec<RequestId>,
}

fn direct(author: Option<AuthorId>, owner: &Option<MutateOwner>) -> bool {
    matches!(author, None | Some(CALLS_AUTHOR)) && *owner == Some(MutateOwner::Detached)
}

fn kept(phase: &SessionPhase) -> Option<&PendingCall> {
    match phase {
        SessionPhase::Sealing { pending, .. } | SessionPhase::Persisting { pending, .. } | SessionPhase::Calling { pending, .. } | SessionPhase::Landing { pending, .. } | SessionPhase::PendingHeld { pending, .. } => Some(pending),
        SessionPhase::Blocked { pending, .. } => pending.as_ref(),
        _ => None,
    }
}

impl SessionState {
    pub fn with_returns(mut self, returns: Arc<HashMap<String, crate::schema::OperationSpec>>) -> Self {
        self.returns = returns;
        self
    }

    fn pairs(&self) -> impl Iterator<Item = &PendingCall> {
        [Some(&self.phase), self.held.as_ref()].into_iter().flatten().filter_map(kept)
            .chain([&self.restored_direct, &self.restored_detached, &self.restored_transfer].into_iter().flatten())
    }

    fn present(&self, request_id: RequestId) -> bool {
        self.pairs().any(|pending| pending.request_id == request_id)
            || self.queue.iter().any(|queued| matches!(queued, Queued::Mutate { req_id, .. } if *req_id == request_id))
            || matches!(self.phase, SessionPhase::AwaitingClose { answered } if answered == request_id)
    }

    fn lands_on(&self, body: &str, targets: &[crate::schema::ActionLanding]) -> bool {
        let Ok(body) = serde_json::from_str::<serde_json::Value>(body) else { return false };
        body["operationName"].as_str().and_then(|name| self.returns.get(name)).is_some_and(|written| written.lands.iter().any(|landing| targets.iter().any(|target| target.model == landing.model)))
    }

    pub(super) fn admit_read(&mut self, call_id: u64, request_id: RequestId, operation: &str) {
        let targets = self.returns.get(operation).map(|read| read.lands.as_slice()).unwrap_or_default();
        let pairs = self.pairs().filter(|pending| direct(pending.author, &pending.owner)).map(|pending| (pending.request_id, pending.body.as_str()));
        let queued = self.queue.iter().filter_map(|queued| match queued {
            Queued::Mutate { author, owner, req_id, body, .. } if direct(Some(*author), owner) => Some((*req_id, body.as_str())),
            _ => None,
        });
        let blockers = pairs.chain(queued).filter(|(_, body)| self.lands_on(body, targets)).map(|(id, _)| id).collect();
        self.reads.push(WaitingRead { call_id, request_id, blockers });
    }

    pub(super) fn forget_read(&mut self, request_id: RequestId) { self.reads.retain(|read| read.request_id != request_id); }

    /// Grants each waiting read whose pairs all left, once.
    pub(super) fn grant_reads(&mut self, fx: &mut Vec<SessionEffect>) {
        if self.reads.is_empty() { return; }
        for mut read in std::mem::take(&mut self.reads) {
            read.blockers.retain(|request_id| self.present(*request_id));
            if read.blockers.is_empty() { fx.push(SessionEffect::PrecedingWritesSettled { call_id: read.call_id, request_id: read.request_id }); }
            else { self.reads.push(read); }
        }
    }
}
