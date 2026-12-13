//! Owner `Windows`: a dictionary of `Window` machines by key.
//! A table row applies to the machine of the key an input names. Inputs that name a request (`Response`, `Failure`, `Dropped`, `RetryDue`,
//! `Committed`, `Rejected`) go to the machine that owns the request. `Online`, `EpochStarted`, `EpochEnded`, `Closing` apply to
//! every machine, `Stale` to the machines of its model named in `keys`. Request ids are unique in the owner. The retry timer is `Effect::Schedule`
//! of the owner (`after` = the backoff). Inputs for other owners (`Commit`, `WindowState`) are `Effect::Send` to the addresses of the state.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use statig::prelude::*;

use crate::owners::read::deliveries::{DeliveryInput, Deliveries, EndCause};
use crate::owners::store::{StoreBatch, StoreInput, StoreOp, StoreWriter};
use crate::runtime::RetryPolicy;
use crate::transport::RequestReason;
use crate::owners::contract::{BatchAuthor, Committed, Drained, EpochEnded, EpochStarted, ErrorClass, Online, RejectReason, Rejected, RequestError, RequestId, WindowPhase as Phase, WindowState};
use crate::runtime::{Address, Cause, Effect, EffectId, Effects, Epoch, Outbound, ScheduleId, StateOwner};

mod windows_types;
pub use windows_types::*;

mod windows_facts;
use windows_facts::*;

pub(crate) fn landed_tail(pages: u32, page: u32, replace_all: bool, preserve: bool) -> (u32, bool) {
    if replace_all { return (page, false); }
    if !preserve { return (if page == 1 { 1 } else { pages.saturating_add(1) }, false); }
    (pages.max(page), page < pages)
}

#[state_machine(initial = "WinState::idle()", state(name = "WinState"), after_dispatch = "Self::release_outcome")]
impl Facts {
    #[state]
    fn idle(&mut self, context: &mut Ctx<'_>, event: &Ev) -> Outcome<WinState> {
        self.env(event);
        match event {
            Ev::InterestPassive { id } => {
                self.add_interest(*id);
                self.announce();
                Handled
            }
            Ev::InterestPlus { id } => {
                self.add_interest(*id);
                let fresh = match self.sequence_fresh {
                    Some(open) => open && self.fresh,
                    None => self.is_fresh(context.now),
                };
                if fresh {
                    self.enter_fresh();
                    self.announce();
                    Handled
                } else {
                    self.begin(context, 1, (false, RequestReason::Load), true)
                }
            }
            Ev::Load { id, goal, force, .. } => self.idle_load(context, *id, *goal, *force),
            Ev::OfflineRefused { message } => {
                self.drop_fresh();
                self.outcome = LastLoad::Failed(crate::ffi::DbError::Offline { detail: message.clone() });
                self.announce();
                Handled
            }
            Ev::InterestMinus { id } => {
                self.drop_interest(id);
                Handled
            }
            Ev::Stale { cause } if self.covers(*cause) => Handled,
            Ev::Stale { cause } if self.watched() => self.begin(context, 1, (false, if matches!(cause, StaleCause::Change { .. }) { RequestReason::Event } else { RequestReason::Reconnect }), self.is_online()),
            Ev::Stale { .. } => {
                self.fresh = false;
                Handled
            }
            Ev::Foreground { .. } if !self.interest.is_empty() && self.is_online() => self.begin(context, 1, (false, RequestReason::Reconnect), true),
            Ev::SourceChanged { revision } => {
                self.push_fx(WindowEffect::DerivePreload { revision: *revision });
                Handled
            }
            Ev::Online { online: true, .. } if !self.is_fresh(context.now) && self.watched() => self.begin(context, 1, (false, RequestReason::Reconnect), true),
            Ev::Online { online: true, .. } if self.reconnected && self.interest.iter().any(|id| self.reload.contains(id)) => self.begin(context, 1, (false, RequestReason::Reconnect), true),
            Ev::EpochEnded { .. } | Ev::Closing => self.finish(None),
            _ => Handled,
        }
    }

    /// A load that leaves without its landing batch gives the reread mark back to the window: the next load takes it (P-WIN-34).
    #[action]
    fn return_mark(&mut self, load: &mut Load) {
        if std::mem::take(&mut load.marked) { self.reread_by_event.set(true); }
    }

    #[state(exit_action = "return_mark")]
    fn loading(&mut self, context: &mut Ctx<'_>, load: &mut Load, event: &Ev) -> Outcome<WinState> {
        self.answer_marked.set(true);
        self.env(event);
        let mine = |got: &RequestId, got_attempt: &u32| *got == load.step && *got_attempt == load.attempt && !load.retry;
        match event {
            Ev::Pinned { request: got, base_revision } if *got == load.request && load.pinning => {
                let base = i64::try_from(*base_revision).unwrap_or(i64::MAX);
                self.request_base.set(base);
                let covering = self.answer_base.get() == i64::MAX;
                self.answer_base.set(if covering { base } else { -1 });
                load.pinning = false;
                let effect = self.request_effect(load);
                self.push_fx(effect);
                if covering && self.change_due > base {
                    self.reread_due = true;
                    self.stale_marked.set(true);
                    if self.reads_node { self.reread_by_event.set(true); }
                }
                Handled
            }
            Ev::InterestPassive { id } => {
                self.add_interest(*id);
                self.announce();
                Handled
            }
            Ev::InterestPlus { id, .. } => {
                self.add_interest(*id);
                self.announce();
                Handled
            }
            Ev::Load { id, goal: Goal::First, force: true, .. } if load.page > 1 => {
                self.join_load(*id, Goal::First, load.page);
                let (request, attempt) = context.request();
                if !load.retry {
                    self.push_fx(WindowEffect::Cancel { request: load.step, attempt: load.attempt });
                }
                self.emit(Emit::CancelRetry { request: load.request });
                self.emit(Emit::Pin { epoch: self.epoch, request });
                let marked = load.marked;
                *load = self.issue(request, attempt, 1, true, RequestReason::Refresh);
                load.marked = marked;
                self.announce();
                Handled
            }
            Ev::Load { id, goal, force: wider, .. } => {
                self.join_load(*id, *goal, load.page);
                load.force |= *wider && *goal != Goal::Next;
                Handled
            }
            Ev::InterestMinus { id } => {
                self.drop_interest(id);
                if self.watched() {
                    return Handled;
                }
                self.drop_fresh();
                self.reread_due = false;
                self.answer_base.set(-1);
                self.push_fx(WindowEffect::Cancel { request: load.step, attempt: load.attempt });
                self.emit(Emit::CancelRetry { request: load.request });
                Transition(WinState::idle())
            }
            Ev::Response { request: got, attempt: got_attempt, page: answer } if mine(got, got_attempt) && load.chain.is_some() => self.media_response(context, load, answer),
            Ev::Response { request: got, attempt: got_attempt, page: answer } if mine(got, got_attempt) => {
                self.answered_at = context.now;
                let marked = std::mem::take(&mut load.marked);
                let source = Self::page_source(marked);
                self.page_count = landed_tail(self.page_count, load.page, self.replace_all, self.local_order || self.media).0;
                self.emit(Emit::Commit { landed_at: self.answered_at, request: load.request, page: answer.clone(), number: load.page, replace_all: self.replace_all, base_revision: self.request_base.get(), marker: None, keep_rows: false, source });
                Transition(WinState::landing(Landing { request: load.request, page: load.page, cursor: answer.cursor.clone(), rows: !answer.rows.is_empty(), models: answer.dependency_models.clone(), marked }))
            }
            Ev::Failure { request: got, attempt: got_attempt, error } if mine(got, got_attempt) => {
                if error.class == ErrorClass::InvalidCursor && !self.cursor_reset_used {
                    let (new_request, new_attempt) = context.request();
                    self.cursor_reset_used = true;
                    self.replace_all = true;
                    self.emit(Emit::Pin { epoch: self.epoch, request: new_request });
                    return Transition(WinState::loading(self.issue(new_request, new_attempt, 1, load.force, load.reason)));
                }
                let class = if error.class == ErrorClass::InvalidCursor { ErrorClass::Permanent } else { error.class };
                if may_retry(class, load.attempts + 1) {
                    load.attempts += 1;
                    load.retry = true;
                    self.emit(Emit::Retry { request: load.request, attempt: load.attempts, class });
                    return Handled;
                }
                self.fail(error.failure.clone())
            }
            Ev::RetryDue { request: got } if *got == load.request && load.retry && self.is_online() => {
                load.attempt = context.attempt();
                load.retry = false;
                load.reason = RequestReason::Retry;
                let effect = self.request_effect(load);
                self.push_fx(effect);
                Handled
            }
            Ev::Online { online: false, .. } => {
                if !load.retry {
                    self.push_fx(WindowEffect::Cancel { request: load.step, attempt: load.attempt });
                }
                self.emit(Emit::CancelRetry { request: load.request });
                Transition(WinState::waiting(load.force, load.page, load.reason, load.attempts))
            }
            Ev::Stale { cause } if self.covers(*cause) => {
                if self.reads_node && !load.pinning && matches!(cause, StaleCause::Change { .. }) { load.marked = true; }
                Handled
            }
            Ev::Stale { .. } => {
                self.reread_due = true;
                Handled
            }
            Ev::SourceChanged { revision } => {
                self.push_fx(WindowEffect::DerivePreload { revision: *revision });
                Handled
            }
            Ev::EpochEnded { .. } | Ev::Closing => {
                self.emit(Emit::CancelRetry { request: load.request });
                self.finish((!load.retry).then_some((load.step, load.attempt)))
            }
            _ => Handled,
        }
    }

    #[state]
    fn landing(&mut self, context: &mut Ctx<'_>, landing: &mut Landing, event: &Ev) -> Outcome<WinState> {
        self.answer_marked.set(landing.marked);
        self.env(event);
        match event {
            Ev::Committed { request: got, revision } if *got == landing.request => self.landed(context, landing.page, landing.cursor.clone(), landing.rows, &landing.models, *revision),
            Ev::Rejected { request: got, reason } if *got == landing.request => {
                let returns_mark = match reason {
                    RejectReason::Storage(_) | RejectReason::Invalid(_) => true,
                    RejectReason::NoSession | RejectReason::Closed => false,
                };
                if landing.marked && returns_mark {
                    self.reread_by_event.set(true);
                }
                match reason {
                    RejectReason::NoSession => {
                        self.end_cause = EndCause::SessionEnded;
                        self.finish(None)
                    }
                    RejectReason::Closed => {
                        self.end_cause = EndCause::Closed;
                        self.finish(None)
                    }
                    RejectReason::Storage(detail) => self.fail(crate::ffi::DbError::Storage { detail: detail.clone() }),
                    RejectReason::Invalid(detail) => self.fail(crate::ffi::DbError::Invalid { detail: detail.clone() }),
                }
            }
            Ev::InterestPassive { id } => {
                self.add_interest(*id);
                self.announce();
                Handled
            }
            Ev::InterestPlus { id, .. } => {
                self.add_interest(*id);
                self.announce();
                Handled
            }
            Ev::Load { id, goal, .. } => {
                self.join_load(*id, *goal, landing.page);
                Handled
            }
            Ev::InterestMinus { id } => {
                self.drop_interest(id);
                Handled
            }
            Ev::Stale { cause } if self.covers(*cause) => Handled,
            Ev::Stale { .. } => {
                self.reread_due = true;
                Handled
            }
            Ev::SourceChanged { revision } => {
                self.push_fx(WindowEffect::DerivePreload { revision: *revision });
                Handled
            }
            Ev::EpochEnded { .. } | Ev::Closing => self.finish(None),
            _ => Handled,
        }
    }

    #[state]
    fn waiting(&mut self, context: &mut Ctx<'_>, force: &mut bool, page: &mut u32, reason: &mut RequestReason, attempts: &mut u32, event: &Ev) -> Outcome<WinState> {
        self.answer_base.set(-1);
        self.env(event);
        match event {
            Ev::GapDue if self.gap_wait && !self.in_gap(context.now) => {
                self.gap_wait = false;
                if !self.watched() {
                    self.drop_fresh();
                    return Transition(WinState::idle());
                }
                if self.is_online() && !self.deferred() { self.leave_waiting(context, (*force, *reason), (*page, *attempts)) } else { Handled }
            }
            Ev::Online { online: true, .. } if self.deferred() => {
                Self::defer_cause(reason, RequestReason::Reconnect);
                Handled
            }
            Ev::Foreground { .. } if self.gap_wait => {
                Self::defer_cause(reason, RequestReason::Reconnect);
                Handled
            }
            Ev::Stale { cause } if self.gap_wait => {
                Self::defer_cause(reason, if matches!(cause, StaleCause::Change { .. }) { RequestReason::Event } else { RequestReason::Reconnect });
                Handled
            }
            Ev::Online { online: true, .. } => self.leave_waiting(context, (*force, RequestReason::Reconnect), (*page, *attempts)),
            Ev::PowerSaving { .. } if self.is_online() && !self.deferred() => self.leave_waiting(context, (*force, *reason), (*page, *attempts)),
            Ev::OfflineRefused { message } => {
                self.drop_fresh();
                self.outcome = LastLoad::Failed(crate::ffi::DbError::Offline { detail: message.clone() });
                self.announce();
                Handled
            }
            Ev::InterestPassive { id } => {
                self.add_interest(*id);
                self.announce();
                Handled
            }
            Ev::InterestPlus { id, .. } => {
                self.add_interest(*id);
                if self.is_online() && !self.deferred() {
                    return self.leave_waiting(context, (*force, *reason), (*page, *attempts));
                }
                self.announce();
                Handled
            }
            Ev::Load { id, goal, .. } if self.gap_wait && *goal != Goal::Next && self.in_gap(context.now) => {
                let answer = self.previous_answer();
                self.immediate(*id, answer)
            }
            Ev::Load { id, goal, force: wider, .. } => {
                self.join_load(*id, *goal, *page);
                if *wider && *goal != Goal::Next { *force = true; *reason = RequestReason::Refresh; }
                if self.is_online() && !self.deferred() {
                    return self.leave_waiting(context, (*force, *reason), (*page, *attempts));
                }
                Handled
            }
            Ev::InterestMinus { id } => {
                self.drop_interest(id);
                if self.watched() {
                    Handled
                } else {
                    self.gap_wait = false;
                    self.drop_fresh();
                    Transition(WinState::idle())
                }
            }
            Ev::SourceChanged { revision } => {
                self.push_fx(WindowEffect::DerivePreload { revision: *revision });
                Handled
            }
            Ev::EpochEnded { .. } | Ev::Closing => self.finish(None),
            _ => Handled,
        }
    }

    #[state]
    fn ended(&mut self, event: &Ev) -> Outcome<WinState> {
        if let Ev::InterestPlus { id, .. } | Ev::Load { id, .. } = event {
            self.answer(*id, WindowOutcome::Ended { cause: self.end_cause.clone() });
        }
        Handled
    }
}

mod windows_owner;
pub use windows_owner::*;
