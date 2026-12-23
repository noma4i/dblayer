use std::collections::HashMap;

use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use serde_json::Value;
use tokio::runtime::Runtime;
use crate::store::{OpenReport, Store};
use crate::identity::RowId;
use crate::runtime::{Clock, ManualClock, SystemClock};
use crate::schema::{ModelSpec, Specs};
use crate::transport::{self as core, EncryptedTransport, Exchange};
use crate::owners::write::upload::UploadOperations;
use super::open_slot::OpenLease;
use super::transport::ForeignTransport;
use super::receipt::WireOperationReceipt;
use super::wire::{WireModel, WireRow};
use super::{DbError, OnlineSink, Transport};
use crate::owners::life::LifeReply;


pub(super) fn executor_enter() -> Result<tokio::runtime::EnterGuard<'static>, DbError> { Ok(executor()?.enter()) }

pub(super) fn executor() -> Result<&'static Runtime, DbError> {
    static EXECUTOR: Starter = Starter::new();
    started(&EXECUTOR, || tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build())
}

pub(super) struct Starter {
    runtime: OnceLock<Runtime>,
    starting: Mutex<()>,
    #[cfg(test)]
    cold_entries: (Mutex<usize>, std::sync::Condvar),
}

impl Starter {
    pub(super) const fn new() -> Self {
        Self {
            runtime: OnceLock::new(),
            starting: Mutex::new(()),
            #[cfg(test)]
            cold_entries: (Mutex::new(0), std::sync::Condvar::new()),
        }
    }

    #[cfg(test)]
    pub(super) fn cold_entries_reach(&self, count: usize, within: std::time::Duration) -> bool {
        let (entries, reached) = &self.cold_entries;
        let guard = entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (guard, _) = reached.wait_timeout_while(guard, within, |entries| *entries < count).unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard >= count
    }
}

pub(super) fn started(slot: &Starter, build: impl FnOnce() -> std::io::Result<Runtime>) -> Result<&Runtime, DbError> {
    if let Some(runtime) = slot.runtime.get() {
        return Ok(runtime);
    }
    #[cfg(test)]
    {
        *slot.cold_entries.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
        slot.cold_entries.1.notify_all();
    }
    let _starting = slot.starting.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(runtime) = slot.runtime.get() {
        return Ok(runtime);
    }
    let runtime = build().map_err(|error| DbError::Runtime { detail: format!("the database executor did not start: {error}") })?;
    Ok(slot.runtime.get_or_init(|| runtime))
}

/// The task of the executor ended without an answer: a cancelled task is `Interrupted`, a task that panicked is `Runtime`.
pub(super) fn joined(error: tokio::task::JoinError) -> DbError {
    if error.is_cancelled() { DbError::Interrupted { detail: error.to_string(), discard_reason: None } } else { DbError::Runtime { detail: error.to_string() } }
}

#[cfg(test)]
thread_local! { pub(super) static CALLER: std::cell::Cell<Option<std::thread::ThreadId>> = const { std::cell::Cell::new(None) }; }

/// What a bridge call runs under: the barrier of the owners it counts in and the place of the call in the order of its database.
pub(super) struct Scope { life: Option<Arc<crate::owners::life::Life>>, place: Option<Arc<crate::runtime::Place>>, order: Option<Arc<crate::runtime::CallOrder>> }

impl Scope {
    /// A call that counts in no barrier and has no place.
    pub(super) fn root() -> Self { Self { life: None, place: None, order: None } }
    /// A wait of a call of the database: it counts in the barrier of the owners while it can run and takes no place in the order.
    pub(super) fn counted(life: Arc<crate::owners::life::Life>) -> Self { Self { life: Some(life), place: None, order: None } }
    /// A call that takes its own place in the order of the database at the moment of the call.
    pub(super) fn placed(life: Option<Arc<crate::owners::life::Life>>, order: &Arc<crate::runtime::CallOrder>) -> Self { Self { life, place: Some(order.take()), order: Some(order.clone()) } }
}

pub(super) async fn on_core<T: Send + 'static>(scope: Scope, work: impl std::future::Future<Output = T> + Send + 'static) -> Result<T, DbError> {
    let Scope { life, place, order } = scope;
    struct Passes(Arc<crate::runtime::Place>);
    impl Drop for Passes {
        fn drop(&mut self) { self.0.pass(); }
    }
    #[derive(Default)]
    struct Start { started: std::sync::atomic::AtomicBool, cancelled: std::sync::atomic::AtomicBool }
    struct Gone(Arc<crate::runtime::DropPlace>);
    impl Drop for Gone {
        fn drop(&mut self) { self.0.gone(); }
    }
    struct Cancel(tokio::task::AbortHandle, Arc<Start>, Arc<crate::runtime::DropPlace>, Option<Arc<crate::runtime::CallOrder>>);
    impl Drop for Cancel {
        fn drop(&mut self) {
            self.1.cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
            if self.1.started.load(std::sync::atomic::Ordering::SeqCst) {
                if let Some(order) = &self.3 { self.2.hold(order); }
                crate::lock::effect(|| self.0.abort());
            }
        }
    }
    #[cfg(test)]
    let caller = std::thread::current().id();
    let start = Arc::new(Start::default());
    let launch = life.map(|life| life.launch());
    let seen = start.clone();
    let dropped = Arc::new(crate::runtime::DropPlace::default());
    let gone = Gone(dropped.clone());
    let (answer, answered) = tokio::sync::oneshot::channel();
    let task = crate::task::spawn_on(executor()?.handle(), crate::runtime::counted(launch, async move {
        let _gone = gone;
        let mut work = Box::pin(work);
        seen.started.store(true, std::sync::atomic::Ordering::SeqCst);
        let _passes = place.clone().map(Passes);
        if let Some(place) = &place { place.turn().await; }
        let mut first = true;
        let output = std::future::poll_fn(|cx| {
            #[cfg(test)]
            CALLER.set(Some(caller));
            #[cfg(test)]
            let _caller = crate::runtime::OnExit::new(|| CALLER.set(None));
            let polled = crate::runtime::polling_place(place.as_ref(), || std::future::Future::poll(work.as_mut(), cx));
            let stop = std::mem::take(&mut first) && polled.is_pending() && seen.cancelled.load(std::sync::atomic::Ordering::SeqCst);
            if stop { std::task::Poll::Ready(None) } else { polled.map(Some) }
        }).await;
        drop(crate::lock::effect(|| answer.send(output)));
    }));
    let _cancel = Cancel(task.abort_handle(), start, dropped, order);
    match answered.await {
        Ok(output) => output.ok_or_else(|| DbError::Interrupted { detail: "the call was dropped".into(), discard_reason: None }),
        Err(_) => Err(task.await.err().map_or_else(|| DbError::Interrupted { detail: "the call ended without an answer".into(), discard_reason: None }, joined)),
    }
}

pub(super) async fn blocking<T: Send + 'static>(work: impl FnOnce() -> Result<T, DbError> + Send + 'static) -> Result<T, DbError> {
    #[cfg(test)]
    let work = {
        let caller = CALLER.get().unwrap_or_else(|| std::thread::current().id());
        move || {
            super::tests::offload_tests::note_blocking_thread(caller);
            work()
        }
    };
    crate::task::spawn_blocking_on(executor()?.handle(), None, work).await.map_err(joined)?
}

/// Starts the observer of the platform on a blocking thread of the executor: its start runs neither on the thread of the poll nor on a worker of the runtime.
pub(super) fn start_observer(observer: Arc<dyn super::PlatformObserver>, sink: Arc<super::OnlineSink>) -> Result<tokio::task::JoinHandle<()>, DbError> {
    Ok(crate::task::spawn_blocking_on(executor()?.handle(), None, move || crate::lock::effect(|| observer.start(sink))))
}

#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct Config { pub path: Option<String> }

#[derive(uniffi::Record)]
pub struct SubscriptionCensus { pub observed_queries: u64, pub subscriptions: u64, pub retained_observers: u64, pub refused_events: u64 }

#[derive(uniffi::Object)]
pub struct TestClock { clock: Arc<ManualClock>, times: Arc<crate::transport::OriginTimes> }

#[uniffi::export]
impl TestClock {
    #[uniffi::constructor]
    pub fn new(start_millis: u64) -> Arc<Self> { Arc::new(Self { clock: Arc::new(ManualClock::new(Duration::from_millis(start_millis))), times: Arc::default() }) }
    pub fn advance(&self, millis: u64) { self.clock.advance(Duration::from_millis(millis)) }
    pub fn armed(&self) -> u64 { self.clock.armed_total() }
    pub async fn await_armed(&self, after: u64) {
        let clock = self.clock.clone();
        drop(on_core(Scope::root(), async move { clock.wait_armed(after).await }).await);
    }
}

impl TestClock {
    pub(super) fn manual(&self) -> Arc<ManualClock> { self.clock.clone() }
    pub(super) fn times(&self) -> Arc<crate::transport::OriginTimes> { self.times.clone() }
}

#[derive(Clone, uniffi::Object)]
pub struct Database { pub(super) me: std::sync::Weak<Database>, pub(super) order: Arc<crate::runtime::CallOrder>, pub(super) place: Option<Arc<crate::runtime::Place>>, pub(super) lease: Arc<OnceLock<Arc<OpenLease>>>, pub(crate) life: Arc<crate::owners::life::Life>, pub(super) db: Arc<Store>, pub(super) remote: bool, pub(super) reads: crate::owners::read::ReadOperations, pub(super) returns: Arc<HashMap<String, crate::schema::OperationSpec>>, pub(super) uploads: Option<UploadOperations>, pub(super) preparer: Arc<OnceLock<Arc<dyn super::Preparer>>>, pub(super) partial_operations: Arc<std::sync::atomic::AtomicBool>, pub(super) jobs: Arc<super::upload_rounds::RoundJobsSlot>, pub(super) upload_config: crate::owners::write::upload::UploadConfig, pub(super) entities: Arc<super::entity_projection::EntityIndex>, wires: Arc<HashMap<String, Arc<WireModel>>>, decode_issues: Arc<arc_swap::ArcSwapOption<Arc<dyn super::DecodeIssueSink>>> }

pub(super) struct Wiring {
    pub transport: Option<Arc<dyn core::Upstream>>,
    pub encrypted: Option<Encrypted>,
    pub cable: Option<Arc<dyn core::CableLines>>,
    pub seal: Option<Arc<crate::owners::session_seal::SealConfig>>,
}

/// What the encrypted session needs besides the transport: the exchange, the secret and the transport that joins the owners.
pub(super) struct Encrypted {
    pub exchange: Arc<Exchange>,
    pub secret: Arc<crate::transport::encrypted::credential::Secret>,
    pub transport: Arc<EncryptedTransport>,
}

impl Database {
    #[cfg(test)]
    pub(crate) fn store_revision(&self) -> Result<i64, crate::store::StoreError> { self.db.revision_seq() }

    fn start(config: Config, models_json: String, (transport, endpoint): (Option<Arc<dyn Transport>>, Option<String>), (clock, preparer, decode_issues): (Arc<dyn Clock>, Option<Arc<dyn super::Preparer>>, Option<Arc<dyn super::DecodeIssueSink>>), cloud: Option<super::CloudConfig>) -> Result<Arc<Self>, DbError> {
        Self::start_prepared(config, models_json, (clock, preparer, decode_issues), cloud, |db, clock| {
            #[cfg(test)]
            if transport.is_some() { super::tests::signed_session_tests::signed_session(db); }
            let _ = db;
            Ok(Wiring { transport: transport.map(|transport| ForeignTransport::plain(transport, endpoint, clock.clone()).map(|plain| Arc::new(plain) as Arc<dyn core::Upstream>)).transpose()?, encrypted: None, cable: None, seal: None })
        })
    }

    #[cfg(test)]
    pub(super) fn start_with(
        config: Config,
        models_json: String,
        clock: Arc<dyn Clock>,
        wire: impl FnOnce(&Arc<Store>, &Arc<dyn Clock>) -> Result<Wiring, DbError>,
    ) -> Result<Arc<Self>, DbError> {
        Self::start_prepared(config, models_json, (clock, None, None), None, wire)
    }

    /// The saved prepare settings are imported before the owners restore the transfers.
    fn start_prepared(
        config: Config,
        models_json: String,
        (clock, preparer, decode_issues): (Arc<dyn Clock>, Option<Arc<dyn super::Preparer>>, Option<Arc<dyn super::DecodeIssueSink>>),
        cloud: Option<super::CloudConfig>,
        wire: impl FnOnce(&Arc<Store>, &Arc<dyn Clock>) -> Result<Wiring, DbError>,
    ) -> Result<Arc<Self>, DbError> {
        let Specs { models, operations } = Specs::parse(&models_json)?;
        let returns: Arc<HashMap<String, crate::schema::OperationSpec>> = Arc::new(operations.into_iter().map(|operation| (operation.name.clone(), operation)).collect());
        let uploads = upload_steps_of(&models)?;
        let keys: Vec<String> = models.iter().map(|model| model.key.to_string()).collect();
        let db = Arc::new(Store::open_models(config.path.as_deref().map(Path::new), models, clock.clone())?);
        // Installed before the owners start: they may decode at once.
        let decode_issues = decode_issues.map(Arc::new);
        if let Some(sink) = &decode_issues { db.set_decode_issues(Arc::downgrade(&**sink)); }
        if let Some(preparer) = &preparer { crate::store::import_saved_preparations(&db, preparer.as_ref())?; }
        let Wiring { transport, encrypted, cable, seal } = wire(&db, &clock)?;
        let reads = crate::owners::read::ReadOperations::default();
        let jobs: Arc<super::upload_rounds::RoundJobsSlot> = Arc::default();
        let preparer: Arc<OnceLock<Arc<dyn super::Preparer>>> = Arc::new(preparer.map_or_else(OnceLock::new, OnceLock::from));
        let upload_config = crate::owners::write::upload::UploadConfig::default();
        let life = Self::build_life(&db, transport.clone(), encrypted.as_ref(), cable, seal, reads.clone(), (uploads.clone(), jobs.clone(), preparer.clone()), &upload_config, (cloud, returns.clone()))?;
        let remote = transport.is_some();
        let wires = keys.into_iter().map(|key| db.spec(&key).map(|spec| (key, Arc::new(WireModel::of(spec)))).map_err(DbError::from)).collect::<Result<_, _>>()?;
        Ok(Arc::new_cyclic(|me| Self { me: me.clone(), order: Arc::default(), place: None, lease: Arc::new(OnceLock::new()), life, db, remote, reads, returns, uploads, preparer, partial_operations: Default::default(), jobs, upload_config, entities: Default::default(), wires: Arc::new(wires), decode_issues: Arc::new(arc_swap::ArcSwapOption::new(decode_issues)) }))
    }

    pub async fn open(config: Config, models_json: String, ports: super::OpenPorts) -> Result<Arc<Self>, DbError> {
        Self::open_at(config, models_json, ports, (Arc::new(SystemClock), crate::transport::OriginTimes::shared())).await
    }

    pub async fn open_with_clock(config: Config, models_json: String, ports: super::OpenPorts, clock: Arc<TestClock>) -> Result<Arc<Self>, DbError> {
        Self::open_at(config, models_json, ports, (clock.clock.clone(), clock.times())).await
    }

    async fn open_at(config: Config, models_json: String, ports: super::OpenPorts, (clock, times): (Arc<dyn Clock>, Arc<crate::transport::OriginTimes>)) -> Result<Arc<Self>, DbError> {
        let super::OpenPorts { transport, encrypted, credentials, http, endpoint, preparer, partial_operations, cloud, decode_issues, .. } = ports;
        let database = blocking(move || {
            let database = match encrypted {
                Some(encrypted) => {
                    let credentials = credentials.ok_or_else(|| DbError::Invalid { detail: "encrypted requires credentials".into() })?;
                    let http = http.ok_or_else(|| DbError::Invalid { detail: "encrypted requires http".into() })?;
                    let transport = transport.ok_or_else(|| DbError::Invalid { detail: "encrypted requires transport".into() })?;
                    let _entered = executor()?.enter();
                    Self::start_prepared(config, models_json, (clock, preparer.clone(), decode_issues), cloud, |db, clock| {
                        super::encrypted::wire(db, (clock, &times), encrypted, http, credentials, transport)
                    })?
                }
                None => {
                    if credentials.is_some() || http.is_some() {
                        return Err(DbError::Invalid { detail: "credentials and http require encrypted".into() });
                    }
                    Self::start(config, models_json, (transport, endpoint), (clock, preparer.clone(), decode_issues), cloud)?
                }
            };
            database.partial_operations.store(partial_operations, std::sync::atomic::Ordering::SeqCst);
            super::transport::follow_life(&database.life);
            Ok(database)
        }).await?;
        database.life.observe_cloud().await;
        Ok(database)
    }

    /// F1: the owners of direction A on the threads of the core, started from the booted `Store`. It returns after the first `Publish`.
    fn build_life(db: &Arc<Store>, transport: Option<Arc<dyn core::Upstream>>, encrypted: Option<&Encrypted>, cable: Option<Arc<dyn core::CableLines>>, seal: Option<Arc<crate::owners::session_seal::SealConfig>>, read_operations: crate::owners::read::ReadOperations, (uploads, jobs, preparer): (Option<UploadOperations>, Arc<super::upload_rounds::RoundJobsSlot>, Arc<OnceLock<Arc<dyn super::Preparer>>>), config: &crate::owners::write::upload::UploadConfig, (cloud, returns): (Option<super::CloudConfig>, Arc<HashMap<String, crate::schema::OperationSpec>>)) -> Result<Arc<crate::owners::life::Life>, DbError> {
        let executor = executor()?.handle().clone();
        let operations = operations_lookup(&read_operations);
        let transfer = uploads.filter(|_| encrypted.is_some()).map(|operations| crate::owners::write::transfer_executor::TransferPort {
            put_timeout: config.put_timeout,
            sizing: operations.sizing(&config),
            preparer,
            abort_root: operations.multipart.as_ref().and_then(|steps| operations.root_of(&steps.abort.name)).map(str::to_string),
            codec: Arc::new(crate::owners::write::upload_codec::UploadCodec::new(operations, operations_lookup(&read_operations), config.clone())),
            jobs,
            slots: 1,
        });
        let ports = crate::owners::life::Ports {
            cloud,
            db: db.clone(),
            transport,
            executor,
            operations,
            returns,
            secret: encrypted.map(|encrypted| encrypted.secret.clone()),
            exchange: encrypted.map(|encrypted| encrypted.exchange.clone()),
            seal,
            transfer,
            cable,
            read_operations: Some(read_operations),
        };
        let _entered = executor_enter()?;
        let life = Arc::new(crate::owners::life::Life::start(ports).map_err(|error| match error {
            crate::owners::life::LifeError::CorruptManifest(detail) => DbError::CorruptManifest { detail },
            other => DbError::Runtime { detail: format!("the owners did not start: {other:?}") },
        })?);
        if let Some(encrypted) = encrypted { encrypted.transport.attach(&life); }
        Ok(life)
    }

    pub(super) fn scope(&self) -> Scope { Scope { life: Some(self.life.clone()), place: self.place.clone(), order: Some(self.order.clone()) } }

    pub(super) fn not_closed(&self) -> Result<(), DbError> {
        if self.life.published().closed { Err(super::command::closed()) } else { Ok(()) }
    }

    pub(super) fn hold(&self, lease: Arc<OpenLease>) { let _ = self.lease.set(lease); }

    pub(super) fn wire(&self, model: &str) -> Result<&Arc<WireModel>, DbError> {
        self.wires.get(model).ok_or_else(|| DbError::Invalid { detail: format!("model {model} is not registered") })
    }
}

fn operations_lookup(reads: &crate::owners::read::ReadOperations) -> crate::owners::life::OperationLookup {
    let reads = reads.clone();
    Arc::new(move |name| reads.get(name).map(|operation| (operation.document.clone(), operation.root_path.clone())))
}

/// The edge fields of one row in a relation.
#[derive(Clone, Debug, PartialEq, uniffi::Record)]
pub struct EdgeRow {
    pub id: String,
    pub values: Vec<super::wire::CellEntry>,
}

pub(super) fn parse_json<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, DbError> {
    Ok(serde_json::from_str(text)?)
}

pub(super) fn id(value: &str) -> Result<RowId, DbError> {
    RowId::new(value).map_err(|error| DbError::Invalid { detail: error.to_string() })
}

#[uniffi::export]
impl Database {
    pub async fn peek_row(&self, epoch: u64, model: String, row_id: String) -> Result<Option<WireRow>, DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        this_db.admit_now(epoch)?;
        this_db.wire(&model)?;
        let row_id = id(&row_id)?;
        let found = this_db.read_in_epoch(epoch, move |this| this.read_wire_row(&model, &row_id)).await?;
        this_db.admit_now(epoch)?;
        Ok(found)
    }).await? }
    pub async fn edge_values(&self, epoch: u64, model: String, relation: Option<String>, params_json: String, row_ids: Vec<String>) -> Result<Vec<EdgeRow>, DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        this_db.account_call(epoch)?;
        let relation = super::loading::relation_named(&model, relation)?;
        this_db.read_in_epoch(epoch, move |database| {
            let params = parse_json(&params_json)?;
            Ok(database.db.edge_values(&model, &relation, &params, &row_ids)?.into_iter().map(|(id, values)| EdgeRow {
                id,
                values: values.iter().map(|(key, value)| super::wire::CellEntry { key: key.clone(), value: super::wire::free_cell(value) }).collect(),
            }).collect())
        }).await
    }).await? }
    /// The same database with the place of this call in the order of its database: the calls entered through the returned handle enter the owners in the order the places were taken. O(1), no waiting.
    pub fn in_order(&self) -> Arc<Database> {
        let place = self.order.take();
        Arc::new_cyclic(|me| Self { me: me.clone(), place: Some(place), ..self.clone() })
    }
    pub fn open_report(&self) -> Result<OpenReport, DbError> {
        self.not_closed()?;
        Ok(self.db.open_report().clone())
    }
    /// The epoch a call is admitted in: the epoch of the account scope the caller holds, else the epoch of the session now. `Closed` after the close.
    pub fn admit(&self, account_epoch: Option<u64>) -> Result<u64, DbError> {
        self.not_closed()?;
        Ok(account_epoch.unwrap_or_else(|| self.life.published().epoch))
    }
    pub async fn subscription_census(&self) -> Result<SubscriptionCensus, DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        this_db.not_closed()?;
        let (observed, subscriptions, retained, refused_events) = this_db.life.subscription_census().await.ok_or_else(foreign_reply)?;
        this_db.not_closed()?;
        Ok(SubscriptionCensus { observed_queries: observed as u64, subscriptions: subscriptions as u64, retained_observers: retained as u64, refused_events })
    }).await? }
    pub async fn file(&self, epoch: u64, model: String, row_id: String, field: String) -> Result<Option<super::wire::WireFile>, DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        let row_id = this_db.file_row(epoch, &model, &row_id, &field, false).await?;
        this_db.read_in_epoch(epoch, move |database| Ok(database.db.file(&model, &row_id, &field)?.map(Into::into))).await
    }).await? }
    pub async fn url(&self, epoch: u64, model: String, row_id: String, field: String) -> Result<Option<String>, DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        let row_id = this_db.file_row(epoch, &model, &row_id, &field, false).await?;
        this_db.read_in_epoch(epoch, move |database| Ok(database.db.url(&model, &row_id, &field)?.map(|path| path.to_string_lossy().into_owned()))).await
    }).await? }
    pub async fn register_operations(&self, defs_json: String) -> Result<(), DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move { this_db.declare(defs_json, true).await }).await? }

    /// The declaration of `open`: the operations the library sends by itself are checked only when the set holds an operation that is not an upload step, the app declares the rest later.
    pub(super) async fn declare(&self, defs_json: String, explicit: bool) -> Result<(), DbError> {
        self.not_closed()?;
        let defs: Vec<Value> = self.offload(move || parse_json(&defs_json)).await?;
        self.remote()?;
        let mut names = Vec::new();
        let mut declared = Vec::new();
        for def in defs {
            let text = |key: &str| def[key].as_str().map(str::to_string).ok_or_else(|| DbError::Invalid { detail: format!("operation needs {key}") });
            let (name, document) = (text("name")?, text("document")?);
            let mut operation = match def["rootPath"].as_str() {
                Some(root) => crate::owners::read::ReadOperation::new(&name, &document, root),
                None => crate::owners::read::ReadOperation::from_document(&name, &document).ok_or_else(|| DbError::Invalid { detail: format!("operation {name} has no root field") })?,
            };
            if let Some(size) = def.get("pageSize") {
                let size = size.as_u64().and_then(|size| u32::try_from(size).ok()).ok_or_else(|| DbError::Invalid { detail: format!("operation {name} has invalid pageSize") })?;
                operation = operation.paged(size);
            }
            if let Some(kind) = crate::owners::calls::CallKind::declared_by(&document) {
                names.push((name.clone(), kind));
            }
            declared.push(operation);
        }
        let registered: Vec<(String, String)> = self.db.specs().values().flat_map(|spec| spec.actions.iter().filter_map(|action| action.mutation.as_ref().filter(|mutation| names.iter().any(|(name, _)| name == *mutation)).map(|_| (spec.key.to_string(), action.name.clone())))).collect();
        crate::owners::read::preload_keys(&self.db, false).map_err(|error| DbError::Invalid { detail: format!("the preload of the schema is invalid: {error}") })?;
        let checked = !self.partial_operations.load(std::sync::atomic::Ordering::SeqCst) && (explicit || declared.iter().any(|operation| !self.uploads.as_ref().is_some_and(|uploads| uploads.is_step(&operation.name))));
        let missing: Vec<String> = crate::owners::read::own_operations(&self.db).into_iter().filter(|_| checked).filter(|name| !declared.iter().any(|operation| operation.name == *name)).collect();
        if !missing.is_empty() {
            return Err(DbError::Invalid { detail: format!("the operations the library sends by itself are not registered: {}", missing.join(", ")) });
        }
        self.reads.declare(declared);
        self.life.register_operations(names, registered, checked);
        Ok(())
    }

    /// Declared upload operations need their operations registered.
    pub(super) fn check_uploads(&self) -> Result<(), DbError> {
        let Some(uploads) = &self.uploads else { return Ok(()) };
        if self.reads.is_empty() {
            return Err(DbError::Invalid { detail: "uploads are declared but operations is empty: pass the upload GraphQLOperation definitions in operations to open".into() });
        }
        uploads.check(|name| self.reads.get(name).is_some()).map_err(|detail| DbError::Invalid { detail })
    }
    pub async fn call(&self, epoch: u64, operation: String, variables_json: String) -> Result<String, DbError> { let this_db = self.clone(); let (departure, admitted) = super::encrypted::Departure::shared(); super::encrypted::cancellable(departure, super::database::on_core(self.scope(), async move {
        this_db.account_call(epoch)?;
        let Some(declared) = this_db.returns.get(&operation).cloned() else {
            return Err(DbError::Invalid { detail: format!("operation {operation} is not declared in the specs") });
        };
        let query = !declared.lands.is_empty() && this_db.reads.get(&operation).and_then(|read| crate::owners::calls::CallKind::declared_by(&read.document)) == Some(crate::owners::calls::CallKind::Query);
        let read = query.then(|| this_db.db.open_late_read(epoch, declared.lands.iter().map(|landing| landing.model.as_str())));
        let root = this_db.run_departing(&admitted, epoch, operation, variables_json).await?;
        if !declared.lands.is_empty() {
            let (db, text, lands) = (this_db.db.clone(), root.clone(), declared.lands.clone());
            let rows = this_db.offload(move || crate::owners::write::answer::landed_rows(&db, &text, &lands).map_err(|detail| DbError::Invalid { detail })).await?;
            let waiter = this_db.life.local_write(epoch, String::new(), crate::owners::write::outbox::LocalWriteKind::Landing { rows, read }, String::new(), String::new());
            this_db.outbox_answer(waiter, "land the answer").await?;
        }
        if !declared.refetch.is_empty() {
            this_db.life.refetch(declared.refetch.iter().filter_map(|name| name.split_once('.')).map(|(model, relation)| (model.to_string(), relation.to_string())).collect());
        }
        this_db.offload(move || crate::value::call_result::normalize(&root, &declared.returns).map_err(|detail| DbError::Invalid { detail })).await
    })).await? }
    pub async fn retry(&self, epoch: u64, model: String, row_id: String, action: Option<String>, source: Option<super::upload_wire::WireUploadSource>) -> Result<WireOperationReceipt, DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        let (row_id, transfer) = this_db.operation_target(epoch, &model, &row_id, action.as_deref(), source.is_some()).await?;
        if source.is_some() || transfer {
            let Some(action) = action else { return Err(DbError::Invalid { detail: "a new source names the action of its upload".into() }) };
            return this_db.retry_transfer(epoch, model, row_id, action, source).await;
        }
        match this_db.retry_operation(epoch, model.clone(), row_id.clone(), action).await? {
            super::write::Retried::Receipt(receipt) => Ok(*receipt),
            super::write::Retried::Transfer(selected) => this_db.retry_transfer(epoch, model, row_id, selected, None).await,
        }
    }).await? }
    /// Allows 1 repeat of the unconfirmed write `seq` of the queue under its `key`: the receipt of the repeat once the consent is saved, its `confirmed` gives the final outcome.
    pub async fn send_again(&self, epoch: u64, seq: i64, key: String) -> Result<WireOperationReceipt, DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        this_db.account_call(epoch)?;
        let Some(op_id) = u64::try_from(seq).ok().filter(|op_id| *op_id > 0) else { return Err(DbError::Invalid { detail: "seq names an operation of the queue".into() }) };
        let crate::owners::write::outbox::OutboxAnswer::Consented { model, receipt } = this_db.outbox_answer(this_db.life.send_again(epoch, op_id, key), "send_again").await? else { return Err(super::database::foreign_reply()) };
        Ok(super::receipt::receipt_of(epoch, model, Some(seq), receipt.revision, None, Some(receipt), this_db.life.clone()))
    }).await? }
    pub async fn set_online(&self, online: bool) -> Result<(), DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        this_db.not_closed()?;
        match this_db.await_life(this_db.life.set_online(online, super::network_status::next_stamp())).await? {
            LifeReply::Online { closed: false } => Ok(()),
            _ => Err(super::command::closed()),
        }
    }).await? }

    pub fn online_sink(&self) -> Result<Arc<OnlineSink>, DbError> { self.not_closed()?; Ok(OnlineSink::of_life(&self.life)) }
    /// Closes the database: every lease ends, every holder closes, every database thread lets go of the file, then the process slot opens for the next database. Closing again returns the same result. The name differs from `close` because Kotlin objects already carry `close()` for their native handle.
    pub async fn close_database(&self) -> Result<(), DbError> { let this_db = self.clone(); on_core(self.scope(), async move {
        let waiter = this_db.life.close();
        let _closing = crate::runtime::hold_until_woken(this_db.life.launch());
        let outcome = crate::runtime::counted(Some(this_db.life.launch()), async move { waiter.wait().await }).await;
        crate::runtime::release_holds();
        let answered = match outcome {
            crate::runtime::Outcome::Value(_) | crate::runtime::Outcome::Closing => Ok(()),
            crate::runtime::Outcome::Internal | crate::runtime::Outcome::EpochEnded(_) => Err(DbError::Internal { detail: "the answer of the close was lost".into() }),
        };
        let (life, _closing) = (this_db.life.clone(), crate::runtime::hold_until_woken(this_db.life.launch()));
        let store = this_db.db.clone();
        let ended = blocking(move || { life.shutdown(); store.files().remove_scratch(); store.retire(); Ok(()) }).await;
        crate::runtime::release_holds();
        // The owners are stopped: the sink of the platform is let go here, under no lock.
        drop(this_db.decode_issues.swap(None));
        if let Some(lease) = this_db.lease.get() { lease.release(); }
        answered.and(ended)
    }).await? }
}

impl Database {
    #[cfg(test)]
    pub(crate) async fn run(&self, epoch: u64, operation: String, variables_json: String) -> Result<String, DbError> { self.run_departing(&Default::default(), epoch, operation, variables_json).await }
    async fn run_departing(&self, departure: &super::encrypted::Departure, epoch: u64, operation: String, variables_json: String) -> Result<String, DbError> {
        self.remote()?;
        let variables_json = self.offload(move || Ok(parse_json::<Value>(&variables_json)?.to_string())).await?;
        let waiter = self.life.run(epoch, operation, variables_json);
        match self.await_call(departure, waiter, crate::owners::life::Life::cancel_call).await? {
            LifeReply::Call(Ok(answer)) => Ok(answer),
            LifeReply::Call(Err(error)) => Err(call_failure(error)),
            _ => Err(foreign_reply()),
        }
    }
    /// Runs the blocking part of a call. The owners barrier counts the job until the call wakes.
    pub(super) async fn offload<T: Send + 'static>(&self, work: impl FnOnce() -> Result<T, DbError> + Send + 'static) -> Result<T, DbError> {
        let kept = crate::runtime::hold_until_woken(self.life.launch());
        let value = blocking(work).await;
        crate::runtime::release_holds();
        drop(kept);
        value
    }

    /// Waits for the answer of an owner. An answer other than a value ends the call with the end of its epoch.
    pub(super) async fn await_life(&self, waiter: crate::runtime::Waiter<LifeReply>) -> Result<LifeReply, DbError> {
        match waiter.wait().await {
            crate::runtime::Outcome::Value(LifeReply::Closed) | crate::runtime::Outcome::Closing => Err(super::command::closed()),
            crate::runtime::Outcome::EpochEnded(cause) => Err(super::cause_error(&super::EndCause::of(cause))),
            crate::runtime::Outcome::Internal => Err(DbError::Internal { detail: "the answer of the owner was lost".into() }),
            crate::runtime::Outcome::Value(reply) => Ok(reply),
        }
    }

    /// Server reads need a transport.
    pub(super) fn remote(&self) -> Result<(), DbError> {
        if self.remote { Ok(()) } else { Err(DbError::NoSession { detail: "transport is required for server operations".into() }) }
    }

    pub(super) fn parsed_query(&self, spec: &super::QuerySpec) -> Result<crate::store::ParsedQuery, DbError> {
        let relation = spec.relation.as_deref().map(|name| parse_json::<serde_json::Map<String, serde_json::Value>>(&spec.params_json).map(|params| (name, params))).transpose()?;
        Ok(self.db.select_query(spec.query()?, relation)?)
    }
}


/// The answer of an owner is not the one the call waits for.
pub(super) fn foreign_reply() -> DbError { DbError::Internal { detail: "the owner answered with a reply the call does not wait for".into() } }

/// The failure of `run` as the platform sees it.
fn call_failure(error: crate::owners::calls::CallError) -> DbError {
    use crate::owners::calls::CallError;
    match error {
        CallError::NoSession => DbError::NoSession { detail: "the database has no session".into() },
        CallError::Invalid => DbError::Invalid { detail: "the operation is not registered".into() },
        CallError::Offline => DbError::Offline { detail: "the operation needs the network".into() },
        CallError::Network | CallError::NotSent => DbError::Network { detail: "the request did not reach the server".into() },
        CallError::Graphql { messages, extensions } => DbError::Graphql { messages, extensions },
        CallError::Session { code, detail } => DbError::Session { code, detail },
        CallError::Http { status, detail } => DbError::Http { status, detail },
        CallError::Unauthorized => DbError::Unauthorized { detail: "the server refused the credential".into() },
        CallError::Dropped => DbError::Dropped { detail: "the request left and the answer did not come".into() },
        CallError::InvalidResponse => DbError::Invalid { detail: "the response has no root of the operation".into() },
        CallError::Interrupted => DbError::Interrupted { detail: "the call ended".into(), discard_reason: None },
        CallError::SessionEnded => super::cause_error(&super::EndCause::SessionEnded),
        CallError::Closed => super::cause_error(&super::EndCause::Closed),
        CallError::Storage => DbError::Storage { detail: "the database could not save its state".into() },
        CallError::Failed(error) => error,
    }
}

/// The upload steps the models declare: every model with them carries the same block (the generator copies the one block of the project).
fn upload_steps_of(models: &[ModelSpec]) -> Result<Option<UploadOperations>, DbError> {
    let mut found: Option<&UploadOperations> = None;
    for steps in models.iter().filter_map(|model| model.upload_steps.as_ref()) {
        match found {
            Some(first) if first != steps => return Err(DbError::Invalid { detail: "models declare different upload steps".into() }),
            _ => found = Some(steps),
        }
    }
    Ok(found.cloned())
}

impl Database {
    fn read_wire_row(&self, model: &str, row_id: &crate::identity::RowId) -> Result<Option<WireRow>, DbError> {
        let wire = self.wire(model)?;
        Ok(self.db.peek_row(model, row_id)?.map(|row| wire.row(&row)))
    }
}

#[cfg(test)]
impl Database {
    pub(crate) fn peek_row_now(&self, _epoch: u64, model: String, row_id: String) -> Result<Option<WireRow>, DbError> { self.read_wire_row(&model, &id(&row_id)?) }
}
