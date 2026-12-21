use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use super::{ClockSample, HttpReply};
use crate::runtime::Clock;

/// What one origin told this process: its server time (the newest marked refusal wins) and its write receipts. Nothing is persisted.
#[derive(Default)]
pub(crate) struct OriginTime {
    sample: Mutex<Option<ClockSample>>,
    receipts: Mutex<Receipts>,
}

/// What one accepted config announces about write receipts.
#[derive(Clone)]
pub(crate) struct ReceiptTerms {
    pub(crate) epoch: String,
    /// The mutation root fields that never carry a receipt.
    pub(crate) excluded: Arc<[String]>,
}

#[derive(Default)]
struct Receipts {
    started: u64,
    published: u64,
    terms: Option<ReceiptTerms>,
}

impl OriginTime {
    /// The stamp of a config fetch, taken before its first attempt.
    pub(crate) fn fetch_started(&self) -> u64 {
        let mut held = crate::lock::acquire(&self.receipts);
        held.started += 1;
        held.started
    }

    /// The answer of an accepted config fetch: it replaces the capability unless a later started fetch already did.
    pub(crate) fn publish_receipts(&self, stamp: u64, terms: Option<ReceiptTerms>) {
        let mut held = crate::lock::acquire(&self.receipts);
        if stamp > held.published {
            held.published = stamp;
            held.terms = terms;
        }
    }

    /// The terms of write receipts while the origin announces them.
    pub(crate) fn receipt_terms(&self) -> Option<ReceiptTerms> {
        crate::lock::acquire(&self.receipts).terms.clone()
    }


    /// The marked sample of `reply`, if any, becomes this origin's sample unless a newer one is held.
    pub(crate) fn observe(&self, reply: &HttpReply, clock: &dyn Clock) -> Option<ClockSample> {
        let sample = reply.clock_correction(clock)?;
        let mut held = crate::lock::acquire(&self.sample);
        if held.is_none_or(|current| current.mark <= sample.mark) { *held = Some(sample); }
        Some(sample)
    }

    /// The `issuedAt` of a first send: the sampled server seconds, or the local clock when no usable sample exists.
    pub(crate) fn issued_at(&self, clock: &dyn Clock) -> i64 {
        let sample = *crate::lock::acquire(&self.sample);
        sample.and_then(|sample| sample.issued_at()).unwrap_or_else(|| clock.now().as_secs() as i64)
    }
}

/// The sample handles of one process or one `TestClock`, keyed by the validated origin without trailing slashes.
#[derive(Default)]
pub(crate) struct OriginTimes {
    origins: Mutex<HashMap<String, Arc<OriginTime>>>,
}

impl OriginTimes {
    pub(crate) fn shared() -> Arc<Self> {
        static SHARED: OnceLock<Arc<OriginTimes>> = OnceLock::new();
        SHARED.get_or_init(Arc::default).clone()
    }

    pub(crate) fn of(&self, audience: &str) -> Arc<OriginTime> {
        crate::lock::acquire(&self.origins).entry(audience.to_string()).or_default().clone()
    }
}
