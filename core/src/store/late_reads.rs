//! O03a: per model and epoch, the fields successful writes supplied while a standalone query was open; the landing of a query leaves those written after its start.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value};

use crate::lock::lock as held;
use crate::runtime::{Epoch, EpochStamp};

use super::Store;

/// `(model, id, fields)` of each answer row the writes of 1 batch supply.
pub(super) type Supplied = Vec<(String, String, Map<String, Value>)>;

#[derive(Default)]
struct OpenModel {
    /// The starts of the open queries that can write this model.
    starts: BTreeSet<u64>,
    /// Row -> field -> the ordinal and the value of its latest write.
    written: BTreeMap<String, BTreeMap<String, (u64, Value)>>,
}

#[derive(Default)]
struct State {
    epoch: Epoch,
    /// Orders the starts of queries and the commits of writes; a start is also the identity of its query.
    ordinal: u64,
    models: BTreeMap<String, OpenModel>,
}

#[derive(Default)]
pub(crate) struct LateReads(Mutex<State>);

struct Held {
    reads: Arc<LateReads>,
    start: u64,
    models: BTreeSet<String>,
}

impl Drop for Held {
    fn drop(&mut self) {
        let mut state = held(&self.reads.0);
        for model in &self.models {
            let Some(open) = state.models.get_mut(model) else { continue };
            let oldest = open.starts.first() == Some(&self.start);
            if !open.starts.remove(&self.start) || !oldest { continue; }
            let Some(next) = open.starts.first().copied() else {
                state.models.remove(model);
                continue;
            };
            open.written.retain(|_, fields| {
                fields.retain(|_, (ordinal, _)| *ordinal > next);
                !fields.is_empty()
            });
        }
    }
}

#[derive(Clone)]
pub struct LateRead(Arc<Held>);

impl PartialEq for LateRead {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}

impl Eq for LateRead {}

impl std::fmt::Debug for LateRead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(formatter, "LateRead({})", self.0.start) }
}

impl Store {
    /// Starts a standalone query of `epoch` that lands the models of `landed` and the rows nested in them.
    pub(crate) fn open_late_read<'a>(&self, epoch: Epoch, landed: impl Iterator<Item = &'a str>) -> LateRead {
        let mut pending: Vec<String> = landed.map(str::to_string).collect();
        let mut models = BTreeSet::new();
        while let Some(model) = pending.pop() {
            if let Ok(spec) = self.spec(&model) {
                if models.insert(model) { pending.extend(spec.associations.iter().map(|association| association.target.as_str().to_string())); }
            }
        }
        let reads = self.late_reads.clone();
        let mut state = held(&reads.0);
        if epoch > state.epoch {
            state.epoch = epoch;
            state.models.clear();
        }
        state.ordinal += 1;
        let start = state.ordinal;
        for model in &models { state.models.entry(model.clone()).or_default().starts.insert(start); }
        drop(state);
        LateRead(Arc::new(Held { reads, start, models }))
    }
}

impl LateReads {
    /// Called under the writer lock after the commit: a query that started during the commit is served.
    pub fn committed(&self, stamp: EpochStamp, supplied: Supplied, removed: &[(String, String)]) {
        let mut state = held(&self.0);
        for (model, id) in removed {
            if let Some(open) = state.models.get_mut(model) { open.written.remove(id); }
        }
        if matches!(stamp, EpochStamp::Epoch(epoch) if epoch != state.epoch) { return; }
        state.ordinal += 1;
        let ordinal = state.ordinal;
        for (model, id, fields) in supplied {
            let Some(open) = state.models.get_mut(&model) else { continue };
            open.written.entry(id).or_default().extend(fields.into_iter().map(|(field, value)| (field, (ordinal, value))));
        }
    }
}

impl LateRead {
    pub(super) fn written_since_start(&self, model: &str, id: &str) -> Vec<(String, Value)> {
        let state = held(&self.0.reads.0);
        let fields = state.models.get(model).and_then(|open| open.written.get(id));
        fields.into_iter().flatten().filter(|(_, (ordinal, _))| *ordinal > self.0.start).map(|(field, (_, value))| (field.clone(), value.clone())).collect()
    }
}
