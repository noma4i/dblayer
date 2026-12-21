use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};

use super::crash_image_call_tests::copy_image;
use super::crash_image_support::{advancing, advancing_by, over_images, wal_length, Capture};
use super::rig_tests::bound;
use super::upload_stand::{clip, plain};
use super::upload_tests::Puts;
use crate::ffi::tests::encrypted_tests::ThroughServer;
use crate::ffi::tests::sealed_errors_tests::moment_spec;
use crate::ffi::tests::session_guards_tests::{WatchedHeld, SOCIAL_BODY};
use crate::ffi::{Config, CredentialStore, Database, DbError, EncryptedConfig, EncryptedReply, FakeHttp, OpenPorts, TestClock};
use crate::transport::encrypted::tests::fake_server_tests::FakeServer;
use crate::transport::encrypted::tests::vectors_tests::{origin, pin, public_key_der_b64};
use crate::transport::NetworkPurpose;

const MUTATIONS: [(&str, &str); 7] = [("CreateBlob", "createBlob"), ("MakeMoment", "makeMoment"), ("InitMultipart", "initMultipart"), ("PresignParts", "presignParts"), ("CompleteMultipart", "completeMultipart"), ("AbortMultipart", "abortMultipart"), ("Ping", "ping")];
const READ: &str = "query Pong { ping { id } }";

fn mutation(name: &str, root: &str) -> String { format!("mutation {name} {{ {root} {{ id }} }}") }

/// The server double of the stand: one sequence for every request of the session, the documents the app declared, and the answers the upload steps need.
fn server(clock: &TestClock) -> Arc<FakeServer> {
    let server = FakeServer::new(clock.manual());
    for (name, root) in MUTATIONS { server.register(&mutation(name, root)); }
    server.register(READ);
    server.reply_with(json!({
        "createBlob": {"url": "https://upload", "signedId": "sid", "blobId": "bid"},
        "initMultipart": {"multipartUpload": {"key": "blob-key", "uploadId": "multi"}},
        "presignParts": {"parts": [{"partNumber": 1, "url": "https://p1"}]},
        "completeMultipart": {"signedId": "multi-sid", "blobId": "bid"},
        "abortMultipart": {"ok": true},
        "makeMoment": {"id": "42", "text": "clip"},
        "ping": {"id": "p"},
    }));
    server
}

struct Wire {
    path: String,
    body: String,
    log_length: u64,
}

/// The HTTP the client talks through: it records every request with the length of the log of the live database at that moment, and refuses a logout when the scenario says so.
struct Recording {
    server: Arc<FakeServer>,
    live: Option<PathBuf>,
    wires: Mutex<Vec<Wire>>,
    refuse_logout: bool,
}

#[async_trait]
impl FakeHttp for Recording {
    async fn post(&self, path: String, body: String, purpose: NetworkPurpose) -> Result<EncryptedReply, DbError> {
        let log_length = self.live.as_deref().map_or(0, wal_length);
        self.wires.lock().unwrap().push(Wire { path: path.clone(), body: body.clone(), log_length });
        if self.refuse_logout && path.ends_with("logout") { self.server.refuse_next("BLOCKED", true); }
        FakeHttp::post(&ThroughServer(self.server.clone()), path, body, purpose).await
    }
}

async fn open_file(path: &Path, http: Arc<dyn crate::ffi::EncryptedHttp>, credentials: Arc<WatchedHeld>, clock: Arc<TestClock>) -> Arc<Database> {
    let ports = OpenPorts { partial_operations: true, transport: Some(Arc::new(Puts::default())), encrypted: Some(EncryptedConfig { origin: origin().into(), server_key: public_key_der_b64().into(), pin: pin().into(), ..crate::transport::encrypted::tests::protocol_tests::config() }), credentials: Some(credentials), http: Some(http), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
    let config = Config { path: Some(path.to_string_lossy().into_owned()) };
    Database::open_with_clock(config, crate::ffi::specs(serde_json::to_string(&vec![moment_spec()]).unwrap()), ports, clock).await.unwrap()
}

async fn open(path: &Path, http: Arc<dyn crate::ffi::EncryptedHttp>, credentials: Arc<WatchedHeld>, clock: Arc<TestClock>) -> Arc<Database> {
    let restored = credentials.inner.value().is_some();
    let database = open_file(path, http, credentials, clock).await;
    let mut declared: Vec<Value> = MUTATIONS.iter().map(|(name, root)| json!({"name": name, "document": mutation(name, root), "rootPath": root})).collect();
    declared.push(json!({"name": "Pong", "document": READ, "rootPath": "read"}));
    database.register_operations(Value::Array(declared).to_string()).await.unwrap();
    database.set_online(true).await.unwrap();
    if !restored { bound(database.session_call("social".into(), SOCIAL_BODY.into())).await.unwrap(); }
    database
}

async fn quiet(database: &Database, clock: &TestClock) {
    advancing(clock, async {
        bound(crate::ffi::settled(database)).await.unwrap();
    }).await
}

#[derive(Clone, Copy, Debug)]
enum Exchange {
    SessionCall,
    Call,
    Read,
    Create,
    Upload,
    TwoMutations,
    LogoutRefused,
    CallAnswerLost,
    CallsInARow,
    CallBesideMutation,
    CallCancelled,
    CallExpired,
}

struct Live {
    database: Arc<Database>,
    server: Arc<FakeServer>,
    clock: Arc<TestClock>,
    directory: PathBuf,
}

async fn call(database: Arc<Database>, epoch: u64, operation: &str) -> Result<String, DbError> { database.run(epoch, operation.into(), "{}".into()).await }

async fn mutate(database: &Database, text: &str) {
    let epoch = database.session_epoch();
    let receipt = bound(database.send(plain("Moment", &json!({"text": text}).to_string(), epoch))).await.unwrap();
    bound(database.confirmed(receipt, false)).await.unwrap();
}

async fn drive(exchange: Exchange, live: &Live) {
    let (database, clock, server) = (&live.database, &live.clock, &live.server);
    let epoch = database.session_epoch();
    match exchange {
        Exchange::SessionCall => { bound(database.session_call("social".into(), SOCIAL_BODY.into())).await.unwrap(); }
        Exchange::Call => { bound(call(database.clone(), epoch, "Ping")).await.unwrap(); }
        Exchange::Read => { bound(call(database.clone(), epoch, "Pong")).await.unwrap(); }
        Exchange::Create => mutate(database, "a").await,
        Exchange::Upload => {
            let source = live.directory.join("clip.mp4");
            std::fs::write(&source, b"abc").unwrap();
            let receipt = bound(database.send(clip("Moment", r#"{"text":"clip"}"#, "upload", &source, epoch))).await.unwrap();
            bound(database.confirmed(receipt, false)).await.unwrap();
        }
        Exchange::TwoMutations => {
            let first = bound(database.send(plain("Moment", r#"{"text":"a"}"#, epoch))).await.unwrap();
            let second = bound(database.send(plain("Moment", r#"{"text":"b"}"#, epoch))).await.unwrap();
            bound(database.confirmed(first, false)).await.unwrap();
            bound(database.confirmed(second, false)).await.unwrap();
        }
        Exchange::LogoutRefused => { let _ = bound(database.session_call("logout".into(), "{}".into())).await; }
        Exchange::CallAnswerLost => {
            server.lose_next_answer();
            let _ = advancing_by(clock, 1_000, bound(call(database.clone(), epoch, "Ping"))).await;
            quiet(database, clock).await;
        }
        Exchange::CallsInARow => {
            server.lose_next_answer();
            for operation in ["Ping", "Ping", "Ping"] { let _ = advancing_by(clock, 1_000, bound(call(database.clone(), epoch, operation))).await; }
            quiet(database, clock).await;
        }
        Exchange::CallBesideMutation => {
            server.lose_next_answer();
            let _ = advancing_by(clock, 1_000, bound(call(database.clone(), epoch, "Ping"))).await;
            advancing_by(clock, 1_000, mutate(database, "a")).await;
            quiet(database, clock).await;
        }
        Exchange::CallCancelled => {
            server.lose_next_answer();
            let armed = clock.armed();
            let task = tokio::spawn(call(database.clone(), epoch, "Ping"));
            bound(clock.await_armed(armed + 1)).await;
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            quiet(database, clock).await;
        }
        Exchange::CallExpired => {
            server.lose_next_answer();
            let mut armed = clock.armed();
            let mut task = tokio::spawn(call(database.clone(), epoch, "Ping"));
            let outcome = loop {
                tokio::select! {
                    result = &mut task => break result.unwrap(),
                    () = clock.await_armed(armed) => { armed = clock.armed(); server.lose_next_answer(); clock.advance(10_000); }
                }
            };
            assert!(outcome.is_err(), "the call ends with an error at its deadline");
            quiet(database, clock).await;
        }
    }
}

/// The server as it stands for the image: the requests the live client sent up to its commit, replayed on a fresh double. A request sent after the commit is in too when `accepted`: the client died before it wrote the answer.
async fn replay(wires: &[Wire], cuts: &[usize], kept: usize, image: usize, accepted: bool, clock: &TestClock, refuse_logout: bool) -> Arc<FakeServer> {
    let server = server(clock);
    let http = Recording { server: server.clone(), live: None, wires: Mutex::default(), refuse_logout };
    for (index, wire) in wires.iter().enumerate() {
        if index < kept || cuts[index] < image || (accepted && cuts[index] == image) {
            let _ = FakeHttp::post(&http, wire.path.clone(), wire.body.clone(), NetworkPurpose::Standard).await;
        }
    }
    server
}

/// What a live exchange leaves for its crash images: the log, every request on the wire and the first `kept` of them sent before the capture began.
struct Recorded {
    database: Arc<Database>,
    server: Arc<FakeServer>,
    clock: Arc<TestClock>,
    credentials: Arc<WatchedHeld>,
    capture: Capture,
    files: PathBuf,
    wires: Vec<Wire>,
    kept: usize,
    _directory: tempfile::TempDir,
}

/// Drives the exchange on a live database whose log starts empty; `prepare` runs right before the exchange.
async fn record(exchange: Exchange, prepare: impl FnOnce(&Database)) -> Recorded {
    let clock = TestClock::new(1_000_000);
    let server = server(&clock);
    let directory = tempfile::tempdir().unwrap();
    let live_file = directory.path().join("live.sqlite");
    let refuse_logout = matches!(exchange, Exchange::LogoutRefused);
    let recording = Arc::new(Recording { server: server.clone(), live: Some(live_file.clone()), wires: Mutex::default(), refuse_logout });
    let credentials = Arc::new(WatchedHeld::default());
    let database = open(&live_file, recording.clone(), credentials.clone(), clock.clone()).await;
    quiet(&database, &clock).await;
    super::crash_image_support::checkpoint_live(&database, &live_file).await;
    let kept = recording.wires.lock().unwrap().len();
    let base = Capture::begin(&live_file);
    prepare(&database);
    let live = Live { database: database.clone(), server: server.clone(), clock: clock.clone(), directory: directory.path().to_path_buf() };
    drive(exchange, &live).await;
    quiet(&database, &clock).await;
    let (capture, files) = base.end(&live_file);
    let wires = std::mem::take(&mut *recording.wires.lock().unwrap());
    Recorded { database, server, clock, credentials, capture, files, wires, kept, _directory: directory }
}

/// The client on an image settles against the server, takes a new mutation and ends on the sequence the server holds; the server saw 1 request id for each sequence and executed each once.
async fn converges(copy: &Path, server: &FakeServer, http: Arc<dyn crate::ffi::EncryptedHttp>, credentials: Arc<WatchedHeld>, clock: Arc<TestClock>, refuse_logout: bool, at: &str) {
    let database = open(copy, http, credentials, clock.clone()).await;
    quiet(&database, &clock).await;
    let epoch = database.session_epoch();
    let receipt = bound(database.send(plain("Moment", r#"{"text":"next"}"#, epoch))).await.unwrap();
    advancing(&clock, bound(database.confirmed(receipt, false))).await.unwrap_or_else(|error| panic!("{at}: the new mutation: {error:?}"));
    quiet(&database, &clock).await;
    bound(database.close_database()).await.unwrap();

    let seen = server.seen();
    let mut pairs: BTreeMap<i64, BTreeSet<String>> = BTreeMap::new();
    for request in &seen {
        if let Some(sequence) = request["sequence"].as_i64() { pairs.entry(sequence).or_default().insert(request["requestId"].as_str().unwrap().to_string()); }
    }
    for (sequence, ids) in &pairs { assert_eq!(ids.len(), 1, "{at}: sequence {sequence} went with {ids:?}"); }
    let held: i64 = rusqlite::Connection::open(copy).unwrap().query_row("SELECT sequence FROM encrypted_session", [], |row| row.get(0)).unwrap();
    assert_eq!(pairs.keys().max().copied().unwrap_or(0), held, "{at}: the server and the saved session agree on the sequence");
    let refused = usize::from(refuse_logout && seen.iter().any(|request| request["path"].as_str().is_some_and(|path| path.ends_with("logout"))));
    assert_eq!(server.executed().len() + refused, pairs.len(), "{at}: every sequence executed once");
}

/// A process killed at any commit of the exchange leaves a file that, opened against the server that outlives the client (the state at that commit, and the state after it accepted the request the client sent next), settles, takes a new mutation without `SEQUENCE_CONFLICT`, spends no sequence under a new request id, ends on the sequence the server holds, and has every request executed once.
async fn at_every_commit(exchange: Exchange) {
    let refuse_logout = matches!(exchange, Exchange::LogoutRefused);
    let Recorded { database, credentials, capture, files, wires, kept, _directory, .. } = record(exchange, |_| {}).await;
    let secret = credentials.inner.value().unwrap();
    let wires = Arc::new(wires);
    let cuts: Arc<Vec<usize>> = Arc::new(wires.iter().map(|wire| capture.cut_at(wire.log_length)).collect());
    assert!(wires.len() > kept, "{exchange:?}: the scenario sent a request: {} of {kept}", wires.len());

    over_images(&capture, &files, |index, image| {
        let (secret, wires, cuts) = (secret.clone(), wires.clone(), cuts.clone());
        async move {
            let directory = tempfile::tempdir().unwrap();
            for accepted in [false, true] {
                let copy = directory.path().join(format!("copy-{accepted}.sqlite"));
                copy_image(&image, &copy);
                let clock = TestClock::new(1_060_000);
                let server = replay(&wires, &cuts, kept, index, accepted, &clock, refuse_logout).await;
                let http = Arc::new(Recording { server: server.clone(), live: None, wires: Mutex::default(), refuse_logout });
                let credentials = Arc::new(WatchedHeld::default());
                CredentialStore::set(credentials.as_ref(), secret.clone()).unwrap();
                converges(&copy, &server, http, credentials, clock, refuse_logout, &format!("{exchange:?} cut {index} accepted={accepted}")).await;
            }
        }
    }).await;
    database.close_now();
}

/// Notes on the writer connection every pair saved from now on, with whether its commit reaches the disk: `synchronous` FULL, on Apple with `fullfsync`. TEMP objects write nothing to the log of the database.
fn trace_pairs(database: &Database) {
    let flushed = if cfg!(target_vendor = "apple") { " AND (SELECT fullfsync FROM pragma_fullfsync) = 1" } else { "" };
    let trace = format!("CREATE TEMP TABLE traced_pair (request_id TEXT NOT NULL, durable INTEGER NOT NULL);
        CREATE TEMP TRIGGER trace_pair AFTER INSERT ON main.encrypted_pending BEGIN INSERT INTO traced_pair VALUES (NEW.request_id, (SELECT synchronous FROM pragma_synchronous) >= 2{flushed}); END;");
    database.db.lock().connection.execute_batch(&trace).unwrap();
}

/// The traced pairs in the order of their saves: the request id and whether its commit was durable.
fn traced_pairs(database: &Database) -> Vec<(String, bool)> {
    let writer = database.db.lock();
    let mut statement = writer.connection.prepare("SELECT request_id, durable FROM traced_pair ORDER BY rowid").unwrap();
    let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    rows.map(Result::unwrap).collect()
}

/// Requirement (`specs/machines/store.md`, Power loss): the commit that saves a pending pair is synchronized before its first send. Observable: after a power cut that loses the unsynchronized tail of the log, the client on the server that accepted both mutations takes a new one and spends no sequence twice.
#[tokio::test(flavor = "multi_thread")]
async fn power_loss_after_two_mutations() {
    let recorded = record(Exchange::TwoMutations, trace_pairs).await;
    let traced = traced_pairs(&recorded.database);
    bound(recorded.database.close_database()).await.unwrap();
    let Recorded { server, clock, credentials, capture, files, wires, kept, .. } = recorded;
    assert!(wires.len() >= kept + 2, "both mutations went to the server: {} of {kept}", wires.len());
    assert!(traced.len() >= 2, "the trace saw the saved pairs: {traced:?}");
    let seen = server.seen();
    assert_eq!(seen.len(), wires.len(), "the server saw every wire");
    let durable = |index: &usize| traced.iter().any(|(id, durable)| *durable && seen[*index]["requestId"] == id.as_str());
    let cut = (0..wires.len()).rev().find(durable).map_or(0, |index| capture.cut_at(wires[index].log_length));

    let image = capture.image(cut, &files);
    let http = Arc::new(ThroughServer(server.clone()));
    converges(&image, &server, http, credentials, clock, false, &format!("power loss at cut {cut}, {traced:?}")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_a_session_call_opens_on_the_living_server() { at_every_commit(Exchange::SessionCall).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_an_interactive_call_opens_on_the_living_server() { at_every_commit(Exchange::Call).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_a_read_opens_on_the_living_server() { at_every_commit(Exchange::Read).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_a_queued_mutation_opens_on_the_living_server() { at_every_commit(Exchange::Create).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_an_upload_opens_on_the_living_server() { at_every_commit(Exchange::Upload).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_two_mutations_in_a_row_opens_on_the_living_server() { at_every_commit(Exchange::TwoMutations).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_a_refused_logout_opens_on_the_living_server() { at_every_commit(Exchange::LogoutRefused).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_an_interactive_call_with_a_lost_answer_opens_on_the_living_server() { at_every_commit(Exchange::CallAnswerLost).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_interactive_calls_in_a_row_opens_on_the_living_server() { at_every_commit(Exchange::CallsInARow).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_an_interactive_call_beside_a_mutation_opens_on_the_living_server() { at_every_commit(Exchange::CallBesideMutation).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_a_cancelled_interactive_call_opens_on_the_living_server() { at_every_commit(Exchange::CallCancelled).await; }
#[tokio::test(flavor = "multi_thread")]
async fn an_image_after_an_expired_interactive_call_opens_on_the_living_server() { at_every_commit(Exchange::CallExpired).await; }

/// Requirement: an interactive call and a queued mutation started together both end, at either order of the inputs, and the server executes the request of each once. Observable: the outcome of the call, the confirmation of the mutation, the executed requests of the server.
#[test]
fn an_interactive_call_beside_a_queued_mutation_both_end() {
    crate::test_wait::in_own_process(module_path!(), "an_interactive_call_beside_a_queued_mutation_both_end", &["call_first", "mutation_first"], |order| {
        tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap().block_on(async {
            let clock = TestClock::new(1_000_000);
            let server = server(&clock);
            let directory = tempfile::tempdir().unwrap();
            let live_file = directory.path().join("live.sqlite");
            let recording = Arc::new(Recording { server: server.clone(), live: None, wires: Mutex::default(), refuse_logout: false });
            let database = open(&live_file, recording, Arc::new(WatchedHeld::default()), clock.clone()).await;
            quiet(&database, &clock).await;
            let before = server.executed().len();
            let epoch = database.session_epoch();
            server.lose_next_answer();
            let start_call = || tokio::spawn(call(database.clone(), epoch, "Ping"));
            let start_mutation = || { let database = database.clone(); tokio::spawn(async move { mutate(&database, "a").await }) };
            let (called, mutated) = if order == "call_first" { let called = start_call(); (called, start_mutation()) } else { let mutated = start_mutation(); (start_call(), mutated) };
            advancing_by(&clock, 1_000, async {
                bound(mutated).await.unwrap();
                bound(called).await.unwrap().unwrap();
            }).await;
            quiet(&database, &clock).await;
            assert_eq!(server.executed().len() - before, 2, "{order}: the request of the call and the request of the mutation executed once each");
            database.close_now();
        });
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_credential_reopens_signed_out() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.sqlite");
    let clock = TestClock::new(1_000_000);
    let server = server(&clock);
    let credentials = Arc::new(WatchedHeld::default());
    let http = Arc::new(ThroughServer(server.clone()));
    let database = open(&path, http.clone(), credentials.clone(), clock.clone()).await;
    quiet(&database, &clock).await;
    assert_eq!(database.session_status().unwrap().phase, crate::ffi::SessionStanding::Active);
    bound(database.close_database()).await.unwrap();
    CredentialStore::clear(&*credentials).unwrap();
    let requests = server.seen().len();
    for _ in 0..2 {
        let reopened = bound(open_file(&path, http.clone(), credentials.clone(), clock.clone())).await;
        assert_eq!(reopened.session_status().unwrap().phase, crate::ffi::SessionStanding::None);
        assert!(CredentialStore::get(&*credentials).unwrap().is_none());
        assert_eq!(server.seen().len(), requests);
        bound(reopened.close_database()).await.unwrap();
    }
}

struct SecondAttempt {
    server: Arc<FakeServer>,
    fault: &'static str,
    calls: Mutex<Vec<(u64, Option<u64>)>>,
}

#[async_trait]
impl crate::ffi::EncryptedHttp for SecondAttempt {
    fn app_headers(&self) -> std::collections::HashMap<String, String> { Default::default() }
    fn rotate_connections(&self) {}
    async fn send(&self, request: crate::transport::HttpRequest) -> crate::transport::RawOutcome {
        use crate::transport::{RawFailure, RawOutcome};
        if request.operation == "Ping" {
            let mut calls = self.calls.lock().unwrap();
            calls.push((request.request_id, request.sequence));
            if calls.len() == 2 {
                match self.fault {
                    "panic" => { drop(calls); panic!("interrupted executor"); }
                    "unauthorized" => self.server.refuse_next("UNAUTHENTICATED", false),
                    "handshake" | "trust" => return RawOutcome::Failed { failure: RawFailure {
                        domain: "NSURLErrorDomain".into(), code: Some(if self.fault == "trust" { -1202 } else { -1200 }), message: self.fault.into(),
                    } },
                    "bad request" => return RawOutcome::response(400, ""),
                    "too large" => return RawOutcome::response(413, ""),
                    _ => unreachable!(),
                }
            }
        }
        crate::ffi::EncryptedHttp::send(&ThroughServer(self.server.clone()), request).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_refusal_cannot_settle_an_earlier_lost_answer() {
    for fault in ["handshake", "bad request", "too large", "unauthorized", "trust"] {
        let clock = TestClock::new(1_000_000);
        let server = server(&clock);
        let dir = tempfile::tempdir().unwrap();
        let http = Arc::new(SecondAttempt { server: server.clone(), fault, calls: Mutex::default() });
        let database = open(&dir.path().join("live.sqlite"), http.clone(), Arc::new(WatchedHeld::default()), clock.clone()).await;
        quiet(&database, &clock).await;
        let executed = server.executed().len();
        server.lose_next_answer();
        for _ in 0..2 {
            let answer = advancing_by(&clock, 5_000, bound(call(database.clone(), database.session_epoch(), "Ping"))).await;
            assert!(answer.is_ok(), "{fault}: {answer:?}");
        }
        let calls = http.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 4, "{fault}");
        let (id, sequence) = calls[0];
        assert_eq!(&calls[..3], &[(id, sequence); 3], "{fault}");
        assert_ne!(calls[3].0, id, "{fault}");
        assert_eq!(calls[3].1, Some(sequence.unwrap() + 1), "{fault}");
        assert_eq!(server.executed().len() - executed, 2, "{fault}");
        database.close_now();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_executor_panic_on_replay_preserves_the_accepted_pair() {
    let clock = TestClock::new(1_000_000);
    let server = server(&clock);
    let dir = tempfile::tempdir().unwrap();
    let image = dir.path().join("live.sqlite");
    let secret = Arc::new(WatchedHeld::default());
    let http = Arc::new(SecondAttempt { server: server.clone(), fault: "panic", calls: Mutex::default() });
    let database = open(&image, http.clone(), secret.clone(), clock.clone()).await;
    quiet(&database, &clock).await;
    let executed = server.executed().len();
    server.lose_next_answer();
    let answer = advancing_by(&clock, 5_000, bound(call(database.clone(), database.session_epoch(), "Ping"))).await;
    assert!(answer.is_err());
    assert_eq!(server.executed().len() - executed, 1);
    database.close_now();
    drop(database);
    let held: i64 = rusqlite::Connection::open(&image).unwrap().query_row("SELECT COUNT(*) FROM encrypted_pending", [], |row| row.get(0)).unwrap();
    assert_eq!(held, 1, "the lost answer is unresolved after the executor panic");
    let reopened = open(&image, http.clone(), secret, clock.clone()).await;
    quiet(&reopened, &clock).await;
    advancing_by(&clock, 5_000, bound(call(reopened.clone(), reopened.session_epoch(), "Ping"))).await.unwrap();
    let calls = http.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 4);
    assert_eq!(&calls[..3], &[calls[0]; 3]);
    assert_ne!(calls[3].0, calls[0].0);
    assert_eq!(calls[3].1, Some(calls[0].1.unwrap() + 1));
    assert_eq!(server.executed().len() - executed, 2);
    reopened.close_now();
}
