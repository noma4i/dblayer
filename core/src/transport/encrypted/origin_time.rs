use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use super::{ClockSample, HttpReply};
use crate::runtime::Clock;

/// The server time learned from one origin: the newest marked refusal wins, nothing is persisted.
#[derive(Default)]
pub(crate) struct OriginTime {
    sample: Mutex<Option<ClockSample>>,
}

impl OriginTime {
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
