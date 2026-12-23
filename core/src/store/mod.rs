use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock};

use rusqlite::Connection;

use crate::store::ddl::{layout, table_name, Layout};
use crate::identity::Generation;
use crate::runtime::{Clock, Counters};
use crate::schema::{ModelSpec, SearchPath};

pub(crate) mod cloud;
mod cloud_settings;
pub(crate) mod cloud_waiting;
pub mod ddl;
pub mod files;
pub mod nodes;
pub(crate) mod session_state;
pub mod query;
pub mod operation;
pub mod sync_state;
mod admission;
mod context;
mod file_read;
mod follow_cascade;
mod follow_pointer;
mod follow_removed;
mod lookup;
pub(crate) mod plan;
mod restore_read;
mod upload_rows;
mod prepare_rows;
mod prepare_import;
pub(crate) use prepare_import::import_saved_preparations;
pub(crate) use upload_rows::{transfer_key, TransferKey};
mod window_read;
mod db_error;
mod record;
pub(crate) mod replaced_log;
pub(crate) mod changed_log;
#[cfg(test)]
mod tests;
mod batch_plan;
pub use batch_plan::*;
mod apply;
mod batch_common;
mod batch_result;
mod batch_write;
mod upload_ops;
mod boot;
mod error;
mod file_ops;
mod file_write;
mod feed_write;
pub(crate) mod reread_owed;
mod touch_ancestors;
mod correlate;
mod intent_write;
pub(crate) mod merge;
mod overlay;
mod overlay_write;
mod open;
mod paged_order;
mod restore;
mod rollback;
pub(crate) use open::{is_unreadable, remove_database};
pub use open::DroppedRow;
mod readers;
mod references;
pub(crate) mod reads;
pub(crate) mod late_reads;
mod reset;
pub(crate) use reset::identity_of;
mod rows;
mod row_write;
mod response;
pub(crate) mod replace;
mod scopes;
mod search;
mod shape;
mod sequence_head;
mod stable;
pub(crate) mod swap;
mod tombstones;
mod windows;
pub(crate) mod window_write;
pub(crate) mod window_values;
mod write;

pub use admission::{admit_upsert, UpsertAdmission};
pub use context::{DroppedRecord, OpenReport};
pub(crate) use context::Context;
pub(crate) use cloud::status::CloudRecordDisposition;
pub use db_error::CoreError;
pub use record::{Record, Row};
pub(crate) use record::row_bytes;
pub(crate) use lookup::{ActiveTransfer, HeldVersion, ParsedQuery, ViewRead};
pub(crate) use plan::{Planned, LocalPlan, MutationCall};
pub(crate) use apply::save_pending;
pub use boot::BootReport;
pub use error::StoreError;
pub use rows::{EdgeRead, Reader, StoredRow};
pub(crate) use response::coalesce_rows;
#[cfg(test)]
pub use rows::ScopeRowsResult;
pub use tombstones::TombstoneRetention;
pub use windows::{family_prefix, window_key, PageInfo, SavedWindow, WindowFreshness, WindowRecord};
pub(crate) use windows::window_identity;

#[cfg(test)]
type CommitCallback = Box<dyn Fn(&crate::store::CommitResult) + Send + Sync>;

pub(crate) struct ModelInfo {
    pub table: String,
    pub layout: Layout,
    pub search: Vec<SearchPath>,
    pub spec: ModelSpec,
    /// The `(action key, rule)` pairs whose independent confirmation lands on this model.
    pub confirmations: Vec<(String, crate::schema::WriteConfirmation)>,
}

impl ModelInfo {
    pub(crate) fn new(spec: &ModelSpec) -> Self {
        Self { table: table_name(spec.key.as_str()), layout: layout(spec), search: spec.search_paths(), spec: spec.clone(), confirmations: Vec::new() }
    }
}

pub(crate) struct Inner {
    pub connection: readers::Slot,
    pub cloud_scope: Option<CloudAttachment>,
    pub models: Arc<BTreeMap<String, ModelInfo>>,
    pub clock: Arc<dyn Clock>,
    pub generation: Generation,
    pub ready: bool,
    pub poison: Arc<Mutex<Option<String>>>,
    pub counters: Counters,
}

pub(crate) struct CloudAttachment {
    scope: crate::owners::cloud::CloudScope,
    mode: CloudAttachmentMode,
}

#[derive(PartialEq, Eq)]
enum CloudAttachmentMode { Live, Offline, Erased }

impl CloudAttachment {
    fn capture_domain(&self) -> Option<&str> {
        (self.mode != CloudAttachmentMode::Erased).then_some(self.scope.domain.as_str())
    }
}

impl Inner {
    fn require_cloud_scope(&self, scope: &crate::owners::cloud::CloudScope) -> Result<(), StoreError> {
        if self.cloud_scope.as_ref().is_some_and(|attachment| attachment.mode == CloudAttachmentMode::Live && attachment.scope == *scope) { return Ok(()); }
        Err(StoreError::Invalid("stale cloud scope".into()))
    }

    pub(crate) fn now_ms(&self) -> i64 {
        i64::try_from(self.clock.now().as_millis()).unwrap_or(i64::MAX)
    }

    pub(crate) fn ensure_healthy(&self) -> Result<(), StoreError> {
        match &*self.poison.lock().unwrap_or_else(|error| error.into_inner()) {
            Some(reason) => Err(StoreError::Poisoned(reason.clone())),
            None => Ok(()),
        }
    }
}

pub(crate) enum StoreEvent<'a> {
    Committed(&'a crate::store::CommitResult),
    Reset { revision: i64, models: Option<Vec<String>> },
}

pub(crate) type StoreHook = Box<dyn Fn(StoreEvent<'_>) + Send + Sync>;
pub(crate) type CommitLog = Box<dyn Fn(&StoreEvent<'_>) + Send + Sync>;

/// Hands out places in the order of the commits, so the hook runs after the writer lock is released and still sees events in commit order.
#[derive(Default)]
struct AnnounceLine {
    issued: AtomicU64,
    next: Mutex<u64>,
    turn: Condvar,
}

impl AnnounceLine {
    fn ticket(&self) -> u64 {
        self.issued.fetch_add(1, Ordering::SeqCst)
    }

    fn run(&self, ticket: u64, announce: impl FnOnce()) {
        struct Done<'a>(&'a AnnounceLine);
        impl Drop for Done<'_> {
            fn drop(&mut self) {
                *self.0.next.lock().unwrap_or_else(|error| error.into_inner()) += 1;
                self.0.turn.notify_all();
            }
        }
        let mut next = crate::lock::acquire(&self.next);
        if *next != ticket {
            next = crate::blocking::blocking_unit(|| {
                let mut next = next;
                while *next != ticket {
                    next = self.turn.wait(next).unwrap_or_else(|error| error.into_inner());
                }
                next
            });
        }
        drop(next);
        let _done = Done(self);
        announce();
    }
}

/// A finished commit whose announcement has not run yet. Its place in the announcement order is reserved, so a caller that holds a guard can finish the commit, release the guard, and then call `publish`. Dropping it publishes too: later commits wait for this place in the order.
#[must_use]
pub(crate) struct Committed<'a> {
    result: CommitResult,
    turn: Option<(&'a Store, u64)>,
}

impl Committed<'_> {
    fn unannounced(result: CommitResult) -> Self {
        Self { result, turn: None }
    }

    pub(crate) fn result(&self) -> &CommitResult {
        &self.result
    }

    pub(crate) fn publish(mut self) -> CommitResult {
        self.announce();
        let tx_id = self.result.tx_id;
        std::mem::replace(&mut self.result, CommitResult::noop(tx_id))
    }

    fn announce(&mut self) {
        if let Some((store, ticket)) = self.turn.take() {
            store.line.run(ticket, || store.announce(StoreEvent::Committed(&self.result)));
        }
    }
}

impl Drop for Committed<'_> {
    fn drop(&mut self) {
        self.announce();
    }
}

#[cfg(test)]
pub(crate) const PANIC_VIEW_READ: u8 = 1;
#[cfg(test)]
pub(crate) const PANIC_WINDOW_READ: u8 = 2;

pub struct Store {
    inner: Mutex<Inner>,
    pub(crate) context: Context,
    models: RwLock<Arc<BTreeMap<String, ModelInfo>>>,
    poison: Arc<Mutex<Option<String>>>,
    readers: Option<readers::Readers>,
    overlays: overlay::Overlays,
    reads: Arc<reads::Reads>,
    pub(crate) late_reads: Arc<late_reads::LateReads>,
    hook: OnceLock<StoreHook>,
    commit_log: OnceLock<CommitLog>,
    /// Weak: the `Database` owns the sink of the platform and lets it go at close.
    decode_issues: OnceLock<std::sync::Weak<dyn crate::ffi::DecodeIssueSink>>,
    newest_operation: std::sync::atomic::AtomicI64,
    rows_read: std::sync::atomic::AtomicUsize,
    generation_now: std::sync::atomic::AtomicU64,
    committed_revision: Arc<std::sync::atomic::AtomicI64>,
    line: AnnounceLine,
    gate_values: Mutex<BTreeMap<(String, String), bool>>,
    #[cfg(test)]
    pub(crate) read_threads: Mutex<Vec<std::thread::ThreadId>>,
    #[cfg(test)]
    pub(crate) require_unlocked_responses: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pub(crate) panic_reads: std::sync::atomic::AtomicU8,
    #[cfg(test)]
    pub(crate) view_gate: Mutex<Option<Arc<crate::test_wait::Flag>>>,
    #[cfg(test)]
    pub(crate) answer_gate: Mutex<Option<Arc<(crate::test_wait::Flag, crate::test_wait::Flag)>>>,
    #[cfg(test)]
    pub(crate) snapshot_gate: Mutex<Option<Arc<(crate::test_wait::Flag, crate::test_wait::Flag)>>>,
    #[cfg(test)]
    pub(crate) after_network_check: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    pub(crate) after_commit: Mutex<Option<CommitCallback>>,
}

impl Store {
    pub(crate) fn from_connection(connection: Connection, clock: Arc<dyn Clock>) -> Self {
        let models = Arc::new(BTreeMap::new());
        let poison = Arc::new(Mutex::new(None));
        let inner = Inner {
            connection: readers::Slot::new(connection),
            cloud_scope: None,
            models: models.clone(),
            clock,
            generation: Generation::INITIAL,
            ready: false,
            poison: poison.clone(),
            counters: Counters::default(),
        };
        Self {
            inner: Mutex::new(inner),
            context: Context::empty(),
            models: RwLock::new(models),
            poison,
            readers: None,
            overlays: overlay::Overlays::new(0),
            reads: reads::Reads::new(),
            late_reads: Default::default(),
            hook: OnceLock::new(),
            commit_log: OnceLock::new(),
            decode_issues: OnceLock::new(),
            newest_operation: std::sync::atomic::AtomicI64::new(0),
            rows_read: std::sync::atomic::AtomicUsize::new(0),
            generation_now: std::sync::atomic::AtomicU64::new(Generation::INITIAL.value()),
            committed_revision: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            line: AnnounceLine::default(),
            gate_values: Mutex::new(BTreeMap::new()),
            #[cfg(test)]
            read_threads: Mutex::new(Vec::new()),
            #[cfg(test)]
            require_unlocked_responses: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            panic_reads: std::sync::atomic::AtomicU8::new(0),
            #[cfg(test)]
            view_gate: Mutex::new(None),
            #[cfg(test)]
            answer_gate: Mutex::new(None),
            #[cfg(test)]
            snapshot_gate: Mutex::new(None),
            #[cfg(test)]
            after_network_check: Mutex::new(None),
            #[cfg(test)]
            after_commit: Mutex::new(None),
        }
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Inner> {
        crate::lock::acquire(&self.inner)
    }

    pub(crate) fn cloud_domain(&self) -> Result<Option<String>, StoreError> {
        Ok(ddl::manifest_read(self.lock().connection.live()?, "cloud_domain")?)
    }

    pub(crate) fn cloud_application_key(&self, identity: u64) -> Result<Option<String>, StoreError> {
        let inner = self.lock();
        let session = session_state::session(inner.connection.live()?)?;
        let credential = ddl::manifest_read(inner.connection.live()?, "cloud_application_credential")?;
        let key = ddl::manifest_read(inner.connection.live()?, "cloud_application_key")?;
        Ok(session.filter(|session| identity_of(&session.credential_digest) == Some(identity) && credential.as_deref() == Some(session.credential_digest.as_str())).and(key))
    }

    #[cfg(test)]
    pub(crate) fn activate_cloud_scope(&self, scope: crate::owners::cloud::CloudScope) -> Result<(), StoreError> {
        self.activate_cloud_scope_with_binding(scope, None)
    }

    pub(crate) fn activate_cloud_scope_with_binding(&self, scope: crate::owners::cloud::CloudScope, binding: Option<&str>) -> Result<(), StoreError> {
        let mut inner = self.lock();
        if let Some(current) = &inner.cloud_scope {
            if !(current.mode == CloudAttachmentMode::Live && current.scope == scope) && scope.generation <= current.scope.generation {
                return Err(StoreError::Invalid("stale cloud scope".into()));
            }
        }
        let transaction = inner.connection.live()?.unchecked_transaction()?;
        if ddl::manifest_read(&transaction, "cloud_domain")?.is_some_and(|domain| domain != scope.domain) {
            return Err(StoreError::Invalid("cloud domain requires erase".into()));
        }
        cloud::enable(&transaction)?;
        if inner.cloud_scope.as_ref().is_none_or(|current| current.mode == CloudAttachmentMode::Offline && current.scope.generation == 0) {
            cloud_waiting::mark_all(&transaction, &scope.domain)?;
        }
        ddl::manifest_write(&transaction, "cloud_domain", &scope.domain)?;
        if let Some(binding) = binding {
            ddl::manifest_write(&transaction, "cloud_capture_binding", binding)?;
        } else {
            transaction.execute(include_str!("sql/boot/boot_delete_manifest.sql"), ["cloud_capture_binding"])?;
        }
        transaction.commit()?;
        inner.cloud_scope = Some(CloudAttachment { scope, mode: CloudAttachmentMode::Live });
        Ok(())
    }

    pub(crate) fn retire_cloud_scope(&self, scope: &crate::owners::cloud::CloudScope) {
        let mut inner = self.lock();
        if let Some(current) = &mut inner.cloud_scope {
            if current.scope == *scope && current.mode == CloudAttachmentMode::Live { current.mode = CloudAttachmentMode::Offline; }
        }
    }

    pub(crate) fn set_hook(&self, hook: StoreHook) -> Result<(), StoreError> {
        self.hook.set(hook).map_err(|_| StoreError::AlreadyAttached("the store hook"))
    }

    pub(crate) fn set_commit_log(&self, log: CommitLog) -> Result<(), StoreError> {
        self.commit_log.set(log).map_err(|_| StoreError::AlreadyAttached("the commit log"))
    }

    /// The first sink stays for the life of the store.
    pub(crate) fn set_decode_issues(&self, sink: std::sync::Weak<dyn crate::ffi::DecodeIssueSink>) {
        let _ = self.decode_issues.set(sink);
    }

    pub(crate) fn report_decode_issues(&self, issues: Vec<crate::schema::DecodeIssue>) {
        if issues.is_empty() { return; }
        let Some(sink) = self.decode_issues.get().and_then(std::sync::Weak::upgrade) else { return };
        for issue in issues {
            crate::lock::effect(|| sink.report(issue.model, issue.list, issue.index, issue.field, "server".into()));
        }
    }

    pub(crate) fn announce(&self, event: StoreEvent<'_>) {
        #[cfg(test)]
        if let (StoreEvent::Committed(result), Some(probe)) = (&event, self.after_commit.lock().unwrap_or_else(|error| error.into_inner()).as_ref()) {
            probe(result);
        }
        if let Some(hook) = self.hook.get() {
            hook(event);
        }
    }

    fn commit_announcement(&self, inner: MutexGuard<'_, Inner>, result: CommitResult) -> Committed<'_> {
        if let Some(revision) = result.revision { self.committed_revision.store(revision, std::sync::atomic::Ordering::Release); }
        if result.is_noop() {
            return Committed::unannounced(result);
        }
        if let Some(log) = self.commit_log.get() {
            log(&StoreEvent::Committed(&result));
        }
        let ticket = self.line.ticket();
        drop(inner);
        Committed { result, turn: Some((self, ticket)) }
    }

    /// The generation the boot opened the database with: the saved windows record it.
    pub(crate) fn adopt_generation(&self, generation: Generation) {
        self.lock().generation = generation;
        self.generation_now.store(generation.value(), std::sync::atomic::Ordering::SeqCst);
    }

    pub fn generation(&self) -> Generation {
        Generation::from_value(self.generation_now.load(std::sync::atomic::Ordering::SeqCst))
    }

    #[cfg(test)]
    pub fn is_ready(&self) -> bool {
        self.lock().ready
    }

    pub fn mark_ready(&self) {
        self.lock().ready = true;
    }

    #[cfg(test)]
    pub fn writer_is_free(&self) -> bool {
        self.inner.try_lock().is_ok()
    }

    pub fn counters(&self) -> Counters {
        Counters { rows_read: self.rows_read.load(Ordering::Relaxed), ..self.lock().counters.clone() }
    }

    #[cfg(test)]
    pub fn apply_failure(&self) -> Option<String> {
        self.poison.lock().unwrap_or_else(|error| error.into_inner()).clone()
    }

    fn needs_writer(models: &std::collections::BTreeMap<String, ModelInfo>, required: &[&str]) -> bool {
        if required.is_empty() {
            models.values().any(|model| model.spec.is_memory())
        } else {
            required.iter().any(|key| models.get(*key).is_some_and(|model| model.spec.is_memory()))
        }
    }

    pub(crate) fn reads(&self) -> &Arc<reads::Reads> { &self.reads }

    pub fn read<T>(&self, required: &[&str], run: impl FnOnce(&Reader<'_>) -> Result<T, StoreError>) -> Result<T, StoreError> {
        let _admitted = self.reads.admit().ok_or(StoreError::Refused)?;
        let models = self.models.read().unwrap_or_else(|error| error.into_inner());
        if let Some(readers) = self.readers.as_ref().filter(|_| !Self::needs_writer(&models, required)) {
            let connection = readers.lease();
            if let Some(reason) = &*self.poison.lock().unwrap_or_else(|error| error.into_inner()) {
                return Err(StoreError::Poisoned(reason.clone()));
            }
            loop {
                let transaction = connection.live()?.unchecked_transaction()?;
                let revision = rows::read_revision(&transaction)?;
                let Some(snapshot) = self.overlays.get(revision) else { transaction.rollback()?; continue };
                #[cfg(test)]
                self.read_threads.lock().unwrap_or_else(|error| error.into_inner()).push(std::thread::current().id());
                let result = run(&Reader::with_overlay(&transaction, &models, &snapshot))?;
                transaction.commit()?;
                return Ok(result);
            }
        }
        let inner = self.lock();
        inner.ensure_healthy()?;
        #[cfg(test)]
        self.read_threads.lock().unwrap_or_else(|error| error.into_inner()).push(std::thread::current().id());
        let revision = rows::read_revision(inner.connection.live()?)?;
        let snapshot = self.overlays.get(revision).ok_or_else(|| StoreError::Constraint("overlay revision is unavailable".into()))?;
        run(&Reader::with_overlay(inner.connection.live()?, &inner.models, &snapshot))
    }

    /// A read of the disk tables that are no model (operations, outcomes): a reader of the pool answers, the writer is never taken while the pool exists.
    pub(crate) fn read_disk<T>(&self, run: impl FnOnce(&rusqlite::Connection) -> Result<T, StoreError>) -> Result<T, StoreError> {
        let _admitted = self.reads.admit().ok_or(StoreError::Refused)?;
        if let Some(readers) = &self.readers {
            let connection = readers.lease();
            if let Some(reason) = &*self.poison.lock().unwrap_or_else(|error| error.into_inner()) {
                return Err(StoreError::Poisoned(reason.clone()));
            }
            return run(connection.live()?);
        }
        let inner = self.lock();
        inner.ensure_healthy()?;
        run(inner.connection.live()?)
    }

    pub fn revision_seq(&self) -> Result<i64, StoreError> {
        self.read(&[], |reader| reader.revision_seq())
    }

    pub(crate) fn published_revision(&self) -> Arc<std::sync::atomic::AtomicI64> { self.committed_revision.clone() }

    pub(crate) fn publish_revision(&self, revision: i64) { self.committed_revision.store(revision, std::sync::atomic::Ordering::Release); }
}

#[cfg(test)]
pub(crate) mod fixtures;
