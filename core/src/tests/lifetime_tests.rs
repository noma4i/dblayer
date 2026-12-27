use super::reactive_end_tests::{after_wakes, open_notes, poll_with, Wakes};
use crate::ffi::{CloudApplication, CloudBackend, CloudConfig, CloudOutbound, CloudPort, CloudSendResult, CloudSignals, CloudWireScope};
use crate::ffi::{Config, Database, DbError, OnlineSink, OpenDatabase, OpenOptions, OpenPorts, PlatformObserver};
use crate::test_wait::within;
use std::{io::Read, path::Path, process::Stdio, task::Waker, time::Duration};
use std::sync::{atomic::{AtomicBool, AtomicUsize, Ordering}, mpsc, Arc, Mutex};
use tokio::{process::Command, sync::oneshot};

const ISOLATED_DIRECTORY: &str = "DBLAYER_ISOLATED_TEST_DIRECTORY";
const OUTPUT_LIMIT: u64 = 64 * 1024;

/// Holds its start until the test drops the gate, and reports the stop entries it got when the library lets it go.
struct HeldStart {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<mpsc::Receiver<()>>,
    expired: AtomicBool,
    stops: AtomicUsize,
    resource: Mutex<(bool, bool)>,
    last: Mutex<Option<oneshot::Sender<(usize, bool, bool, bool)>>>,
}

impl PlatformObserver for HeldStart {
    fn start(&self, _sink: Arc<OnlineSink>) {
        self.entered.lock().unwrap().take().expect("the observer started twice").send(()).unwrap();
        let gate = self.release.lock().unwrap().recv_timeout(Duration::from_secs(5));
        self.expired.store(gate == Err(mpsc::RecvTimeoutError::Timeout), Ordering::SeqCst);
        self.resource.lock().unwrap().0 = true;
    }

    fn stop(&self) {
        self.stops.fetch_add(1, Ordering::SeqCst);
        let mut resource = self.resource.lock().unwrap();
        if !resource.0 { resource.1 = true; }
        resource.0 = false;
    }
}
impl Drop for HeldStart {
    fn drop(&mut self) {
        if let Some(last) = self.last.lock().unwrap().take() {
            let resource = self.resource.lock().unwrap();
            let _ = last.send((self.stops.load(Ordering::SeqCst), self.expired.load(Ordering::SeqCst), resource.0, resource.1));
        }
    }
}

/// The database slot belongs to the process and this scenario cannot await its release, so it runs in a child process.
#[test]
fn abandoned_open_stops_its_started_observer_exactly_once() {
    let (_, name) = concat!(module_path!(), "::abandoned_open_stops_its_started_observer_exactly_once").split_once("::").unwrap();
    let selector = [name, "--exact", "--nocapture"];
    // An inherited variable alone is not enough: the scenario needs a process whose only selector is this test.
    let alone = std::env::args().skip(1).eq(selector);
    match std::env::var_os(ISOLATED_DIRECTORY).filter(|_| alone) {
        Some(directory) => tokio::runtime::Runtime::new().unwrap().block_on(within(abandon_a_started_open(Path::new(&directory)))),
        None => pass_in_own_process(selector),
    }
}

fn pass_in_own_process(selector: [&str; 3]) {
    // The parent owns the directory because a killed child runs no destructor. It drops after the child is reaped.
    let directory = tempfile::tempdir().unwrap();
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(supervise_child(selector, directory.path()));
}

async fn supervise_child(selector: [&str; 3], directory: &Path) {
    let name = selector[0];
    // Both deadlines are absolute and shared by every wait, so the whole run stays under the test watchdog.
    let started = tokio::time::Instant::now();
    let (exit_by, end_by) = (started + Duration::from_secs(12), started + Duration::from_secs(15));
    let left = |deadline: tokio::time::Instant| deadline.saturating_duration_since(tokio::time::Instant::now());

    let (mut reader, writer) = std::io::pipe().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(selector).env(ISOLATED_DIRECTORY, directory)
        .stdin(Stdio::null()).stdout(writer.try_clone().unwrap()).stderr(writer)
        .kill_on_drop(true)
        .spawn().unwrap();
    let (report, reported) = oneshot::channel();
    std::thread::spawn(move || {
        let mut output = Vec::new();
        // What exceeds the limit is drained and discarded, so the child never blocks on a full pipe.
        let read = (&mut reader).take(OUTPUT_LIMIT + 1).read_to_end(&mut output).and_then(|_| std::io::copy(&mut reader, &mut std::io::sink()));
        let _ = report.send(read.map(|_| output));
    });

    let exited = tokio::time::timeout(left(exit_by), child.wait()).await;
    let timed_out = exited.is_err();
    let status = match exited {
        Ok(status) => status.unwrap(),
        Err(_) => {
            // A refused kill is not the result: only the bounded reap below decides.
            let killed = child.start_kill();
            tokio::time::timeout(left(end_by), child.wait()).await
                .unwrap_or_else(|_| panic!("the isolated test {name} was not reaped within 15 s, kill: {killed:?}"))
                .unwrap()
        }
    };
    // The exit closes the pipe, so what a hung child printed still arrives.
    let output = tokio::time::timeout(left(end_by), reported).await
        .unwrap_or_else(|_| panic!("no end of output from the isolated test {name} within 15 s: {status}"))
        .unwrap().unwrap();
    let within_limit = output.len() as u64 <= OUTPUT_LIMIT;
    let output = String::from_utf8_lossy(&output);
    assert!(!timed_out, "the isolated test {name} did not exit in 12 s and was killed: {status}\n{output}");
    assert!(within_limit, "the isolated test {name} printed over {OUTPUT_LIMIT} bytes: {status}\n{output}");
    let passed = output.contains("running 1 test\n") && output.contains("test result: ok. 1 passed;");
    assert!(status.success() && passed, "the isolated test {name} did not run and pass: {status}\n{output}");
}

async fn abandon_a_started_open(directory: &Path) {
    let path = directory.join("abandoned.sqlite").to_str().unwrap().to_owned();
    let (entered, started) = oneshot::channel();
    let (release, gate) = mpsc::channel::<()>();
    let (last, let_go) = oneshot::channel();
    // The library gets the only reference: its drop means that no later stop can happen.
    let observer = Arc::new(HeldStart { entered: Mutex::new(Some(entered)), release: Mutex::new(gate), expired: AtomicBool::new(false), stops: AtomicUsize::new(0), resource: Mutex::new((false, false)), last: Mutex::new(Some(last)) });
    // Held through the final count: dropping the last opener must not stand in for the cleanup of an abandoned caller.
    let owner = OpenDatabase::new(); let opener = owner.clone();
    let attempt = tokio::spawn(async move {
        opener.open(Config { path: Some(path) }, r#"{"models":[]}"#.into(), OpenOptions::default(), OpenPorts::default(), Some(observer)).await
    });
    if tokio::time::timeout(Duration::from_secs(2), started).await.expect("inconclusive: the observer start was not entered").is_err() {
        panic!("the open ended before its observer started: {:?}", attempt.await.map(Result::err));
    }
    assert!(!attempt.is_finished(), "the open answered before its observer started");
    attempt.abort();
    match attempt.await {
        Err(error) if error.is_cancelled() => {}
        other => {
            if let Ok(Ok(database)) = other {
                database.close_database().await.unwrap();
            }
            panic!("inconclusive: the open ended before the caller was abandoned, as after an expired start gate");
        }
    }
    drop(release);
    let (stops, expired, resource_live, stopped_early) = tokio::time::timeout(Duration::from_secs(2), let_go).await.expect("failed release: the library kept the observer, so the stop count is unproven").unwrap();
    drop(owner);
    assert!(!expired, "inconclusive: the start gate expired before the test released it");
    assert_eq!(stops, 1, "stop entries of the started observer of an abandoned open");
    assert!(!stopped_early, "stop ran before the final resource was registered");
    assert!(!resource_live, "the final resource survived observer destruction");
}

/// Holds the account observation that an open waits for before it installs the platform observer.
struct HeldCloud {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    expired: Arc<AtomicBool>,
    entries: Arc<ObserverEntries>,
    gone: Mutex<Option<oneshot::Sender<()>>>,
}

struct ObserveGuard(Arc<ObserverEntries>);
impl Drop for ObserveGuard {
    fn drop(&mut self) { self.0.observing.store(false, Ordering::SeqCst); }
}

impl Drop for HeldCloud {
    fn drop(&mut self) {
        if let Some(gone) = self.gone.lock().unwrap().take() { let _ = gone.send(()); }
    }
}

#[async_trait::async_trait]
impl CloudPort for HeldCloud {
    async fn observe(&self, _signals: Arc<CloudSignals>) {
        self.entries.observing.store(true, Ordering::SeqCst);
        let _guard = ObserveGuard(self.entries.clone());
        self.entered.lock().unwrap().take().expect("the cloud observation started twice").send(()).unwrap();
        let release = self.release.lock().unwrap().take().expect("the cloud observation has one gate");
        // The test releases the gate. Cancellation before the final marker is a failure.
        if tokio::time::timeout(Duration::from_secs(5), release).await.is_err() {
            self.expired.store(true, Ordering::SeqCst);
        }
        // The final return point: nothing of this callback runs after it.
        self.entries.returned.store(true, Ordering::SeqCst);
    }
    async fn unobserve(&self) {
        if self.entries.observing.load(Ordering::SeqCst) { self.entries.unobserve_while_live.store(true, Ordering::SeqCst); }
        self.entries.unobserves.fetch_add(1, Ordering::SeqCst);
    }
    async fn start(&self, _scope: CloudWireScope, _progress: Option<Vec<u8>>, _signals: Arc<CloudSignals>) -> Result<(), DbError> { Ok(()) }
    async fn stop(&self, _generation: u64) {}
    async fn send(&self, _scope: CloudWireScope, _records: Vec<CloudOutbound>) -> Result<Vec<CloudSendResult>, DbError> { Ok(Vec::new()) }
}

#[derive(Default)]
struct ObserverEntries { starts: AtomicUsize, stops: AtomicUsize, returned: AtomicBool, start_saw_return: AtomicBool, observing: AtomicBool, unobserves: AtomicUsize, unobserve_while_live: AtomicBool }

impl ObserverEntries {
    fn counts(&self) -> (usize, usize) { (self.starts.load(Ordering::SeqCst), self.stops.load(Ordering::SeqCst)) }
}

/// Counts its entries and reports when the library lets it go: no later entry can happen after that.
struct CountedObserver { entries: Arc<ObserverEntries>, gone: Mutex<Option<oneshot::Sender<()>>> }

impl PlatformObserver for CountedObserver {
    fn start(&self, _sink: Arc<OnlineSink>) {
        self.entries.start_saw_return.store(self.entries.returned.load(Ordering::SeqCst), Ordering::SeqCst);
        self.entries.starts.fetch_add(1, Ordering::SeqCst);
    }
    fn stop(&self) { self.entries.stops.fetch_add(1, Ordering::SeqCst); }
}

impl Drop for CountedObserver {
    fn drop(&mut self) {
        if let Some(gone) = self.gone.lock().unwrap().take() {
            let _ = gone.send(());
        }
    }
}

struct HeldOpen {
    attempt: tokio::task::JoinHandle<Result<Arc<Database>, DbError>>,
    release: oneshot::Sender<()>,
    expired: Arc<AtomicBool>,
    entries: Arc<ObserverEntries>,
    gone: oneshot::Receiver<()>,
    cloud_gone: oneshot::Receiver<()>,
}

/// Opens through `owner` and returns once the open is held in the cloud observation.
async fn open_held_before_the_observer(owner: &Arc<OpenDatabase>, path: String) -> HeldOpen {
    let (entered, observing) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let expired = Arc::new(AtomicBool::new(false));
    let entries = Arc::new(ObserverEntries::default());
    let (cloud_drop, cloud_gone) = oneshot::channel();
    let cloud = CloudConfig {
        backend: CloudBackend::CloudKit,
        application: CloudApplication::Standalone { namespace: "lifetime".into() },
        port: Arc::new(HeldCloud { entered: Mutex::new(Some(entered)), release: Mutex::new(Some(gate)), expired: expired.clone(), entries: entries.clone(), gone: Mutex::new(Some(cloud_drop)) }),
        initially_enabled: true,
    };
    let (let_go, gone) = oneshot::channel();
    // The library gets the only reference to the observer.
    let observer = Arc::new(CountedObserver { entries: entries.clone(), gone: Mutex::new(Some(let_go)) });
    let opener = owner.clone();
    let attempt = tokio::spawn(async move {
        opener.open(Config { path: Some(path) }, r#"{"models":[]}"#.into(), OpenOptions::default(), OpenPorts { cloud: Some(cloud), ..OpenPorts::default() }, Some(observer)).await
    });
    if tokio::time::timeout(Duration::from_secs(2), observing).await.expect("inconclusive: the cloud observation was not entered").is_err() {
        let ended = tokio::time::timeout(Duration::from_secs(2), attempt).await.expect("the open neither observed the cloud nor answered");
        panic!("the open ended before its cloud observation started: {:?}", ended.map(Result::err));
    }
    assert!(!attempt.is_finished(), "the open answered while its cloud observation was held");
    assert_eq!(entries.counts(), (0, 0), "setup: the observer was entered before the held callback returned");
    assert_eq!(entries.unobserves.load(Ordering::SeqCst), 0, "setup: cloud unobserved while observe is held");
    HeldOpen { attempt, release, expired, entries, gone, cloud_gone }
}

#[test]
fn open_cancelled_during_cloud_observation_starts_no_observer() {
    let (_, name) = concat!(module_path!(), "::open_cancelled_during_cloud_observation_starts_no_observer").split_once("::").unwrap();
    let selector = [name, "--exact", "--nocapture"];
    let alone = std::env::args().skip(1).eq(selector);
    match std::env::var_os(ISOLATED_DIRECTORY).filter(|_| alone) {
        Some(directory) => tokio::runtime::Runtime::new().unwrap().block_on(within(abandon_an_open_before_its_observer(Path::new(&directory)))),
        None => pass_in_own_process(selector),
    }
}

async fn abandon_an_open_before_its_observer(directory: &Path) {
    let path = |name: &str| directory.join(name).to_str().unwrap().to_owned();
    // Held through both counts: dropping the last opener must not stand in for the cleanup of an abandoned caller.
    let owner = OpenDatabase::new();

    // Control: the same ports and the same order with a caller that stays.
    let control = open_held_before_the_observer(&owner, path("control.sqlite")).await;
    control.release.send(()).expect("control: the held callback returned before its release");
    let database = tokio::time::timeout(Duration::from_secs(2), control.attempt).await.expect("control: the released open did not answer").unwrap().expect("control: the open failed");
    assert!(!control.expired.load(Ordering::SeqCst), "inconclusive: control: the held callback expired before its release");
    assert_eq!(control.entries.counts(), (1, 0), "control: observer entries after a successful open");
    assert!(control.entries.start_saw_return.load(Ordering::SeqCst), "control: the observer started before the held callback reached its return point");
    tokio::time::timeout(Duration::from_secs(2), database.close_database()).await.expect("control: close did not finish").unwrap();
    assert_eq!(control.entries.counts(), (1, 1), "control: observer entries at the return of close");
    assert_eq!(control.entries.unobserves.load(Ordering::SeqCst), 1, "control: cloud unobserve at close");
    assert!(!control.entries.unobserve_while_live.load(Ordering::SeqCst), "control: unobserve entered while observe was live");
    drop(database);

    let abandoned = open_held_before_the_observer(&owner, path("abandoned.sqlite")).await;
    abandoned.attempt.abort();
    match tokio::time::timeout(Duration::from_secs(2), abandoned.attempt).await.expect("the abandoned open did not end") {
        Err(error) if error.is_cancelled() => {}
        other => panic!("inconclusive: the open ended before the caller was abandoned: {:?}", other.map(Result::err)),
    }
    // A cancelled callback cannot reach its final return marker.
    let _ = abandoned.release.send(());
    tokio::time::timeout(Duration::from_secs(3), abandoned.gone).await.expect("the library kept the observer, so the entry counts are not final").unwrap();
    tokio::time::timeout(Duration::from_secs(3), abandoned.cloud_gone).await.expect("the library kept the cloud port, so the unobserve count is not final").unwrap();
    assert!(abandoned.entries.returned.load(Ordering::SeqCst), "abandoned: cloud observation did not reach its final return point");
    assert!(!abandoned.expired.load(Ordering::SeqCst), "inconclusive: the held callback expired before its release");
    assert_eq!(abandoned.entries.counts(), (0, 0), "observer (starts, stops) of an open abandoned before the observer was installed");
    assert_eq!(abandoned.entries.unobserves.load(Ordering::SeqCst), 1, "abandoned: cloud unobserve count");
    assert!(!abandoned.entries.unobserve_while_live.load(Ordering::SeqCst), "abandoned: unobserve entered while observe was live");
    drop(owner);
}

#[tokio::test(flavor = "multi_thread")]
async fn close_through_a_later_ordered_handle_does_not_wait_for_an_earlier_unused_one() {
    within(async {
        let second = std::time::Duration::from_secs(1);
        let notes = open_notes().await;
        let epoch = notes.database.session_epoch();

        let unused = notes.database.in_order();
        let waiter = notes.database.in_order();
        let mut pending = Box::pin(waiter.update(epoch, "Note".into(), notes.id.clone(), r#"{"text":"edited"}"#.into(), "{}".into()));
        let wakes = Arc::new(Wakes::default());
        let first_poll = poll_with(pending.as_mut(), &Waker::from(wakes.clone()));
        assert!(first_poll.is_pending(), "setup: the later ordered update completed while the first position was held: {first_poll:?}");

        let closer = notes.database.in_order();
        let mut close = Box::pin(closer.close_database());
        match tokio::time::timeout(second, &mut close).await {
            Ok(answer) => answer.expect("close through the later ordered handle failed"),
            Err(_) => {
                drop(unused);
                let released = tokio::time::timeout(second, close).await;
                panic!("close through the later ordered handle stayed pending for 1 s while the earlier unused handle was retained; the same pending close after dropping it (a timeout here is inconclusive): {released:?}");
            }
        }

        let woken = after_wakes(pending, wakes, first_poll).await;
        assert!(matches!(woken, Ok(Err(DbError::Closed { .. }))), "the pending later ordered update must wake as Closed while the first position is held; Err means only that no wake arrived within 1 s: {woken:?}");
        let read = notes.database.read_row(epoch, "Note".into(), notes.id.clone());
        let refused = tokio::time::timeout(second, read).await.expect("the new read on the old handle did not complete");
        assert!(matches!(refused, Err(DbError::Closed { .. })), "the old handle admitted a new read after the close: {refused:?}");
        drop(unused);
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn independent_openers_cannot_bypass_process_ownership() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let open = |owner: std::sync::Arc<OpenDatabase>, name: &str| {
            let path = Some(directory.path().join(name).to_str().unwrap().to_owned());
            async move {
                owner.open(Config { path }, r#"{"models":[]}"#.into(), OpenOptions::default(), OpenPorts::default(), None).await
            }
        };
        let start = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let launch = |name: &'static str| {
            let owner = OpenDatabase::new();
            let ready = start.clone();
            let attempt = open(owner.clone(), name);
            tokio::spawn(async move {
                tokio::time::timeout(std::time::Duration::from_secs(2), ready.wait()).await.expect("second opener never reached the barrier");
                (owner, name, attempt.await)
            })
        };
        let (a, b) = tokio::join!(launch("first.sqlite"), launch("second.sqlite"));
        let (winner, original, other, lost) = match (a.unwrap(), b.unwrap()) {
            ((winner, _, Ok(db)), (other, lost, Err(DbError::Invalid { .. }))) |
            ((other, lost, Err(DbError::Invalid { .. })), (winner, _, Ok(db))) => (winner, db, other, lost),
            ((_, _, Ok(left)), (_, _, Ok(right))) => {
                left.close_database().await.unwrap();
                right.close_database().await.unwrap();
                panic!("two independent openers acquired the process slot");
            }
            ((_, _, left), (_, _, right)) => panic!("unexpected open results: {:?}, {:?}", left.err(), right.err()),
        };
        assert!(winner.opened().is_ok());
        assert!(matches!(other.opened(), Err(DbError::NotOpen { .. })));
        assert!(!directory.path().join(lost).exists(), "the refused open created its database file");
        let third = OpenDatabase::new();
        let refused = async |name: &'static str| {
            match open(third.clone(), name).await {
                Err(DbError::Invalid { .. }) => {}
                Err(error) => panic!("unexpected refusal of a third opener: {error:?}"),
                Ok(intruder) => {
                    intruder.close_database().await.unwrap();
                    panic!("a third opener acquired the held process slot at {name}");
                }
            }
            assert!(matches!(third.opened(), Err(DbError::NotOpen { .. })));
            assert!(!directory.path().join(name).exists(), "the refused open created {name}");
        };
        refused("while-winner.sqlite").await;
        winner.opened().unwrap().session_status().unwrap();
        original.close_database().await.unwrap();
        let next = open(other.clone(), lost).await.expect("the losing opener cannot reuse its path after release");
        original.close_database().await.unwrap();
        refused("while-successor.sqlite").await;
        other.opened().unwrap().session_status().unwrap();
        next.session_status().unwrap();
        next.close_database().await.unwrap();
    }).await;
}
