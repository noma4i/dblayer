use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use super::bootstrap::AppRelease;
use super::{AppPlatform, ClockSample, HttpReply};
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

/// The release of an accepted config fetch, kept to ask for the config again.
#[derive(Clone)]
pub(crate) struct AcceptedRelease {
    pub(crate) platform: AppPlatform,
    pub(crate) version: String,
    pub(crate) build: Option<String>,
}

#[derive(Default)]
struct Receipts {
    started: u64,
    published: u64,
    terms: Option<ReceiptTerms>,
    release: Option<AcceptedRelease>,
}

impl OriginTime {
    /// The stamp of a config fetch, taken before its first attempt.
    pub(crate) fn fetch_started(&self) -> u64 {
        let mut held = crate::lock::acquire(&self.receipts);
        held.started += 1;
        held.started
    }

    /// The stamp and the release of a repeated config fetch; `None` before any accepted one.
    pub(crate) fn refresh_started(&self) -> Option<(u64, AcceptedRelease)> {
        let mut held = crate::lock::acquire(&self.receipts);
        let release = held.release.clone()?;
        held.started += 1;
        Some((held.started, release))
    }

    /// The answer of an accepted config fetch: it replaces the capability and the release unless a later started fetch already did.
    pub(crate) fn publish_receipts(&self, stamp: u64, release: &AppRelease<'_>, terms: Option<ReceiptTerms>) {
        let mut held = crate::lock::acquire(&self.receipts);
        if stamp > held.published {
            held.published = stamp;
            held.terms = terms;
            held.release = Some(AcceptedRelease { platform: release.platform, version: release.version.to_string(), build: release.build.map(str::to_string) });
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
