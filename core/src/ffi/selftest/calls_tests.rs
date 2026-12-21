use std::sync::Arc;

use serde_json::json;
use tokio::task::JoinHandle;

use super::rig_tests::{bound, Fault, Gate, Rig, BOUND};
use super::rig_held::Held;
use crate::ffi::tests::lifecycle_tests::Rows;
use crate::ffi::{Database, DbError};

#[derive(Clone, Copy, Debug)]
enum Call {
    Run,
    RefreshList,
    RefreshProfile,
    LoadAll,
    Node,
    SignIn,
}

const CALLS: [Call; 6] = [Call::Run, Call::RefreshList, Call::RefreshProfile, Call::LoadAll, Call::Node, Call::SignIn];

impl Call {
    fn operation(self) -> &'static str {
        match self {
            Call::Run | Call::RefreshProfile => "MyProfile",
            Call::RefreshList | Call::LoadAll => "Users",
            Call::Node => "UserNode",
            Call::SignIn => "login_link",
        }
    }

    fn start(self, database: Arc<Database>) -> JoinHandle<Result<(), DbError>> {
        tokio::spawn(async move {
            match self {
                Call::Run => database.run(database.session_epoch(), "MyProfile".into(), "{}".into()).await.map(|_| ()),
                Call::RefreshList => database.refresh(database.session_epoch(), "User".into(), Some("all".into()), "{}".into()).await,
                Call::RefreshProfile => database.refresh(database.session_epoch(), "User".into(), Some("profile".into()), "{}".into()).await,
                Call::LoadAll => database.load_all(database.session_epoch(), "User".into(), Some("all".into()), "{}".into(), true).await,
                Call::Node => database.node(database.session_epoch(), "User".into(), "node".into(), "user".into(), true).await.map(|_| ()),
                Call::SignIn => database.session_call("login_link".into(), json!({"account":"B"}).to_string()).await.map(|_| ()),
            }
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Transition {
    SessionReset,
    Close,
}

const TRANSITIONS: [Transition; 2] = [Transition::SessionReset, Transition::Close];

impl Transition {
    async fn apply(self, database: &Database) {
        match self {
            Transition::SessionReset => database.session_reset().await.unwrap(),
            Transition::Close => database.close_now(),
        }
    }
}

#[derive(Clone, Copy)]
enum ClockReply { Marked, Unmarked, AfterReset, LearnAtBootstrap }

struct ClockHttp {
    world: Arc<super::rig_tests::World>,
    operation: &'static str,
    reply: ClockReply,
    held: Arc<Gate>,
    server_time: std::sync::atomic::AtomicU64,
    receipts: std::sync::atomic::AtomicBool,
    excluding: std::sync::atomic::AtomicBool,
    sent: std::sync::Mutex<Vec<(crate::transport::HttpRequest, serde_json::Value)>>,
}

#[async_trait::async_trait]
impl crate::ffi::EncryptedHttp for ClockHttp {
    fn app_headers(&self) -> std::collections::HashMap<String, String> { Default::default() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: crate::transport::HttpRequest) -> crate::transport::RawOutcome {
        if matches!(self.reply, ClockReply::LearnAtBootstrap) {
            let envelope = crate::transport::encrypted::tests::fake_server_tests::decrypt_request(&request.body).unwrap();
            self.sent.lock().unwrap().push((request.clone(), envelope.clone()));
            if request.author == crate::transport::Author::Bootstrap {
                let seconds = envelope["issuedAt"].as_u64().unwrap();
                let server_time = self.server_time.load(std::sync::atomic::Ordering::SeqCst);
                if seconds < server_time {
                    return crate::transport::RawOutcome::Response { status: 400, etag: None, body: String::new(), server_time: Some(server_time.to_string()) };
                }
                use crate::transport::encrypted::tests::bootstrap_tests::{reply_for_plain, reply_with};
                let answer = if self.receipts.load(std::sync::atomic::Ordering::SeqCst) {
                    let excluding = self.excluding.load(std::sync::atomic::Ordering::SeqCst);
                    reply_with(&envelope, move |response| {
                        response["body"]["writeReceipts"] = json!(1);
                        response["body"]["epoch"] = json!("server-a");
                        if excluding { response["body"]["writeReceiptExclusions"] = json!(["unregisterDevice"]); }
                    })
                } else {
                    reply_for_plain(&envelope)
                };
                return crate::transport::RawOutcome::response(answer.status, answer.body);
            }
        }
        if request.operation == self.operation {
            let envelope = crate::transport::encrypted::tests::fake_server_tests::decrypt_request(&request.body).unwrap();
            let first = {
                let mut sent = self.sent.lock().unwrap();
                sent.push((request.clone(), envelope));
                sent.len() == 1
            };
            if first {
                if matches!(self.reply, ClockReply::AfterReset) { self.held.pass().await; }
                let server_time = (!matches!(self.reply, ClockReply::Unmarked)).then(|| "1800000000".to_string());
                return crate::transport::RawOutcome::Response { status: 400, etag: None, body: String::new(), server_time };
            }
        }
        crate::ffi::EncryptedHttp::send(self.world.as_ref(), request).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_time_is_reused_by_encrypted_calls_at_the_same_origin() {
    use super::rig_models::{plain_models, plain_operations};
    use super::rig_tests::{Switchable, World};
    use crate::ffi::{Config, EncryptedSessionOperation, FetchPorts, OnlineSink, OpenDatabase, OpenOptions, OpenPorts, PlatformObserver, TestClock};
    struct Online;
    impl PlatformObserver for Online {
        fn start(&self, sink: Arc<OnlineSink>) { sink.set_online(true); }
        fn stop(&self) {}
    }
    let world = World::new("server", "A", true);
    let http = Arc::new(ClockHttp { world: world.clone(), operation: "Unused", reply: ClockReply::LearnAtBootstrap, held: Gate::new(), server_time: 1_800_000_000.into(), receipts: Default::default(), excluding: Default::default(), sent: Default::default() });
    let mut config = crate::transport::encrypted::tests::protocol_tests::config();
    config.endpoints.session_operations.insert("login_link".into(), EncryptedSessionOperation { path: "/api/auth/login_link".into(), class: crate::transport::EncryptedOperationClass::Authenticated });
    let clock = TestClock::new(1_000_000);
    let fetch = |config, clock| crate::ffi::fetch_server_config_with_clock(config, crate::transport::AppPlatform::Ios, "3.8.0".into(), None, FetchPorts { http: http.clone(), retries: None, observers: Some(Arc::new(Online)) }, clock);
    bound(fetch(config.clone(), clock.clone())).await.unwrap();
    let ports = OpenPorts { partial_operations: true, transport: Some(Switchable::new(Some(world.clone()), false)), encrypted: Some(config.clone()), credentials: Some(Arc::new(crate::ffi::tests::session_guards_tests::WatchedHeld::default())), http: Some(http.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
    let opener = OpenDatabase::new();
    let database = bound(opener.open_with_clock(Config { path: None }, crate::ffi::specs(plain_models()), ports, clock.clone(), OpenOptions::default(), None)).await.unwrap();
    bound(database.register_operations(plain_operations())).await.unwrap();
    bound(database.set_online(true)).await.unwrap();
    bound(database.session_call("login_link".into(), json!({"account": "A"}).to_string())).await.unwrap();
    for operation in ["MyProfile", "UnregisterDevice"] {
        bound(database.run(database.session_epoch(), operation.into(), "{}".into())).await.unwrap();
    }
    bound(database.close_database()).await.unwrap();
    bound(fetch(config.clone(), clock.clone())).await.unwrap();
    bound(fetch(config.clone(), TestClock::new(1_000_000))).await.unwrap();
    let other = crate::transport::EncryptedConfig { origin: "https://separate-origin.example.test".into(), ..config.clone() };
    bound(fetch(other, clock.clone())).await.unwrap();
    http.server_time.store(1_800_001_000, std::sync::atomic::Ordering::SeqCst);
    bound(fetch(config.clone(), clock.clone())).await.unwrap();
    bound(fetch(config, clock)).await.unwrap();
    let sent = http.sent.lock().unwrap();
    let bootstrap: Vec<_> = sent.iter().filter(|(request, _)| request.author == crate::transport::Author::Bootstrap).map(|(_, envelope)| envelope["issuedAt"].as_u64().unwrap()).collect();
    assert_eq!(bootstrap.len(), 10);
    assert_eq!([bootstrap[0], bootstrap[3], bootstrap[5]], [1000; 3]);
    assert!(bootstrap[7] < 1_800_001_000);
    assert!(bootstrap[8..].iter().all(|&seconds| seconds >= 1_800_001_000));
    assert!(bootstrap.into_iter().enumerate().filter(|(index, _)| ![0, 3, 5].contains(index)).all(|(_, seconds)| seconds >= 1_800_000_000));
    for operation in ["MyProfile", "UnregisterDevice"] {
        let requests: Vec<_> = sent.iter().filter(|(request, _)| request.operation == operation).collect();
        assert_eq!(requests.len(), 1, "{operation}");
        assert!(requests[0].1["issuedAt"].as_u64().unwrap() >= 1_800_000_000, "{operation}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn receipt_bootstrap_selects_new_writes() {
    use super::rig_models::{plain_models, plain_operations};
    use super::rig_tests::{Switchable, World};
    use crate::ffi::{Config, EncryptedSessionOperation, FetchPorts, OnlineSink, OpenDatabase, OpenOptions, OpenPorts, PlatformObserver, TestClock};
    struct Online;
    impl PlatformObserver for Online {
        fn start(&self, sink: Arc<OnlineSink>) { sink.set_online(true); }
        fn stop(&self) {}
    }
    let world = World::new("server", "A", true);
    let http = Arc::new(ClockHttp { world: world.clone(), operation: "Unused", reply: ClockReply::LearnAtBootstrap, held: Gate::new(), server_time: 1_800_000_000.into(), receipts: true.into(), excluding: Default::default(), sent: Default::default() });
    let mut config = crate::transport::encrypted::tests::protocol_tests::config();
    config.endpoints.session_operations.insert("login_link".into(), EncryptedSessionOperation { path: "/api/auth/login_link".into(), class: crate::transport::EncryptedOperationClass::Authenticated });
    let clock = TestClock::new(1_000_000);
    let fetch = |config, clock| crate::ffi::fetch_server_config_with_clock(config, crate::transport::AppPlatform::Ios, "3.8.0".into(), None, FetchPorts { http: http.clone(), retries: None, observers: Some(Arc::new(Online)) }, clock);
    bound(fetch(config.clone(), clock.clone())).await.unwrap();
    let ports = OpenPorts { partial_operations: true, transport: Some(Switchable::new(Some(world.clone()), false)), encrypted: Some(config.clone()), credentials: Some(Arc::new(crate::ffi::tests::session_guards_tests::WatchedHeld::default())), http: Some(http.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
    let opener = OpenDatabase::new();
    let database = bound(opener.open_with_clock(Config { path: None }, crate::ffi::specs(plain_models()), ports, clock.clone(), OpenOptions::default(), None)).await.unwrap();
    let mut operations: Vec<serde_json::Value> = serde_json::from_str(&plain_operations()).unwrap();
    operations.push(json!({"name":"UnregisterAliased","document":"mutation UnregisterAliased { removed: unregisterDevice { ok } }"}));
    world.answer_with("UnregisterAliased", json!({"data":{"removed":{"ok":true}}}));
    bound(database.register_operations(json!(operations).to_string())).await.unwrap();
    bound(database.set_online(true)).await.unwrap();
    bound(database.session_call("login_link".into(), json!({"account": "A"}).to_string())).await.unwrap();
    for operation in ["MyProfile", "UnregisterDevice"] {
        bound(database.run(database.session_epoch(), operation.into(), "{}".into())).await.unwrap();
    }
    let envelopes = |operation: &str| -> Vec<serde_json::Value> {
        let selected = |envelope: &serde_json::Value| if operation == "login_link" { envelope["path"] == "/api/auth/login_link" } else { envelope["body"]["operationName"] == operation };
        http.sent.lock().unwrap().iter().filter(|(_, envelope)| selected(envelope)).map(|(_, envelope)| envelope.clone()).collect()
    };
    let fields = |envelope: &serde_json::Value| { let mut keys: Vec<String> = envelope.as_object().unwrap().keys().cloned().collect(); keys.sort(); keys };
    let expected = ["audience", "body", "credential", "issuedAt", "kid", "method", "path", "requestId", "responseKey", "sequence"];
    for operation in ["login_link", "MyProfile", "UnregisterDevice"] {
        let sent = envelopes(operation);
        assert_eq!(sent.len(), 1, "{operation}");
        assert_eq!(fields(&sent[0]), expected, "{operation}");
    }
    for operation in ["login_link", "MyProfile"] {
        assert!(envelopes(operation)[0]["body"].get("receipt").is_none(), "{operation}");
    }
    let body = envelopes("UnregisterDevice")[0]["body"].clone();
    let receipt = &body["receipt"];
    let id = receipt["id"].as_str().unwrap_or_else(|| panic!("the first eligible mutation carries no receipt: {body}"));
    assert_eq!(uuid::Uuid::parse_str(id).map(|uuid| uuid.get_version_num()), Ok(4), "{id}");
    assert_eq!(receipt, &json!({"id": id, "epoch": "server-a", "repeat": false}));
    http.receipts.store(false, std::sync::atomic::Ordering::SeqCst);
    bound(fetch(config.clone(), clock.clone())).await.unwrap();
    bound(database.run(database.session_epoch(), "UnregisterDevice".into(), "{}".into())).await.unwrap();
    let sent = envelopes("UnregisterDevice");
    assert_eq!(sent.len(), 2);
    assert!(sent[1]["body"].get("receipt").is_none(), "{}", sent[1]["body"]);
    http.receipts.store(true, std::sync::atomic::Ordering::SeqCst);
    http.excluding.store(true, std::sync::atomic::Ordering::SeqCst);
    bound(fetch(config, clock)).await.unwrap();
    let mut answers = Vec::new();
    for operation in ["UnregisterDevice", "UnregisterAliased"] {
        answers.push(bound(database.run(database.session_epoch(), operation.into(), "{}".into())).await);
    }
    let excluded = [envelopes("UnregisterDevice")[2]["body"].clone(), envelopes("UnregisterAliased")[0]["body"].clone()];
    let receipted: Vec<_> = excluded.iter().filter(|body| body.get("receipt").is_some()).collect();
    assert!(receipted.is_empty(), "an excluded root carries a receipt: {receipted:?}");
    for answer in answers { answer.unwrap(); }
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn encrypted_clock_resend_keeps_identity_and_obeys_the_original_admission() {
    use super::rig_models::{plain_models, plain_operations};
    use super::rig_tests::{Switchable, World};
    use crate::ffi::{Config, EncryptedSessionOperation, OpenDatabase, OpenOptions, OpenPorts, TestClock};
    for operation in ["UnregisterDevice", "MyProfile"] {
        for reply in [ClockReply::Marked, ClockReply::Unmarked, ClockReply::AfterReset] {
            let world = World::new("server", "A", true);
            let http = Arc::new(ClockHttp { world: world.clone(), operation, reply, held: Gate::new(), server_time: 1_800_000_000.into(), receipts: Default::default(), excluding: Default::default(), sent: Default::default() });
            let mut encrypted = crate::transport::encrypted::tests::protocol_tests::config();
            encrypted.endpoints.session_operations.insert("login_link".into(), EncryptedSessionOperation { path: "/api/auth/login_link".into(), class: crate::transport::EncryptedOperationClass::Authenticated });
            let opener = OpenDatabase::new();
            let ports = OpenPorts { partial_operations: true, transport: Some(Switchable::new(Some(world.clone()), false)), encrypted: Some(encrypted), credentials: Some(Arc::new(crate::ffi::tests::session_guards_tests::WatchedHeld::default())), http: Some(http.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
            let database = bound(opener.open_with_clock(Config { path: None }, crate::ffi::specs(plain_models()), ports, TestClock::new(1_000_000), OpenOptions::default(), None)).await.unwrap();
            bound(database.register_operations(plain_operations())).await.unwrap();
            bound(database.set_online(true)).await.unwrap();
            bound(database.session_call("login_link".into(), json!({"account": "A"}).to_string())).await.unwrap();
            let call_db = database.clone();
            let call = tokio::spawn(async move { call_db.run(call_db.session_epoch(), operation.into(), "{}".into()).await });
            if matches!(reply, ClockReply::AfterReset) {
                http.held.entered().await;
                bound(database.session_reset()).await.unwrap();
                http.held.release();
            }
            let result = bound(call).await.unwrap();
            if matches!(reply, ClockReply::Marked) { assert!(result.is_ok(), "{operation}: {result:?}"); }
            else { assert!(result.is_err(), "{operation} must fail without a corrected send"); }
            let sent = std::mem::take(&mut *http.sent.lock().unwrap());
            if let ClockReply::Marked = reply {
                assert_eq!(sent.len(), 2, "{operation}");
                let [(first, before), (second, after)] = sent.as_slice() else { unreachable!() };
                assert_eq!(first.request_id, second.request_id);
                assert_ne!(first.attempt, second.attempt);
                let mut expected = before.clone();
                assert_ne!(expected["issuedAt"], 1_800_000_000);
                assert!(after["issuedAt"].as_u64().is_some_and(|value| (1_800_000_000..=1_800_000_000 + BOUND).contains(&value)));
                expected["issuedAt"] = after["issuedAt"].clone();
                assert_eq!(&expected, after);
                assert_eq!(after["sequence"].is_number(), operation == "UnregisterDevice");
                assert_eq!(world.count(operation), 1);
            } else { assert_eq!(sent.len(), 1, "{operation}"); }
            bound(database.close_database()).await.unwrap();
        }
    }
}

/// C10, G-02, G-09: every explicit call is in flight at the server when reset, sessionReset or close arrives. The call ends within the bound, the late answer (success or sealed refusal) writes nothing into held handles, and the next request of the same key reads the next account.
async fn every_explicit_call_survives_every_transition_with_a_late_answer(refusal: bool) {
    let runs: Vec<_> = CALLS.into_iter().flat_map(|call| TRANSITIONS.into_iter().map(move |transition| tokio::spawn(late_answer_case(call, transition, refusal)))).collect();
    for run in runs {
        run.await.expect("a case did not panic");
    }
}

async fn late_answer_case(call: Call, transition: Transition, refusal: bool) {
    let case = format!("{call:?} x {transition:?} x refusal={refusal}");
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let held = Held::open(&rig.database);
    held.shows(&rig, "A").await;
    held.lists_show(&rig, "A").await;
    rig.settle().await;
    rig.clock.advance(1_000);
    let gate = if refusal { rig.world.hold_then(call.operation(), Fault::Refuse { code: "UNAUTHENTICATED", confirmed: false }) } else { rig.world.hold_next(call.operation()) };
    gate.as_account("late");
    let mut running = call.start(rig.database.clone());
    let arrival_gate = gate.clone();
    let arrival = tokio::spawn(async move { crate::test_wait::within_secs(BOUND, arrival_gate.entered()).await });
    tokio::select! {
        result = arrival => if result.is_err() {
            let outcome = if running.is_finished() { Some((&mut running).await) } else { None };
            panic!("{case}: the request never reached the transport; call: {outcome:?}; requests: {:?}", rig.world.log());
        },
        result = &mut running => panic!("{case}: the call ended before reaching the transport: {result:?}; requests: {:?}", rig.world.log()),
    }
    rig.world.set_account("B");

    transition.apply(&rig.database).await;

    if matches!(transition, Transition::Close) {
        gate.release();
        let result = bound(running).await.unwrap();
        let ended = matches!(result, Err(DbError::Closed { .. }));
        assert!(ended, "{case}: the call ended the close with {result:?}");
        return;
    }
    rig.login_ios("B").await;
    let result = bound(rig.database.refresh(rig.database.session_epoch(), "User".into(), Some("all".into()), "{}".into())).await;
    assert!(result.is_ok(), "{case}: the next read of the same key failed with {result:?}");
    gate.release();
    let late = bound(running).await.unwrap();
    rig.settle().await;
    held.follow(&rig.database);
    held.shows(&rig, "B").await;
    assert!(held.never_showed("late"), "{case}: the late answer ({late:?}) reached a held handle");
    rig.clock.advance(1_000);
    bound(rig.database.refresh(rig.database.session_epoch(), "User".into(), Some("all".into()), "{}".into())).await.unwrap_or_else(|error| panic!("{case}: the read after the late answer failed with {error:?}"));
    held.lists_show(&rig, "B").await;
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn every_explicit_call_survives_every_transition_with_a_late_answer_that_succeeds() {
    every_explicit_call_survives_every_transition_with_a_late_answer(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_explicit_call_survives_every_transition_with_a_late_sealed_refusal() {
    every_explicit_call_survives_every_transition_with_a_late_answer(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn interrupted_session_answer_without_restored_call_returns_none() {
    let rig = Rig::encrypted().await;
    assert_eq!(bound(rig.database.interrupted_session_answer()).await.unwrap(), None);
    rig.database.close_database().await.unwrap();
}

/// C11, I24: a call that the server never answers ends when the database closes, without the answer, and a second close returns.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_is_never_answered_ends_when_the_database_closes() {
    for call in CALLS {
        let rig = Rig::encrypted().await;
        rig.login_ios("A").await;
        rig.settle().await;
        let gate = rig.world.hold_next(call.operation());
        let running = call.start(rig.database.clone());
        gate.entered().await;

        rig.database.close_now();

        let result = bound(running).await.unwrap();
        let ended = matches!(result, Err(DbError::Closed { .. }));
        assert!(ended, "{call:?}: the call ended the close with {result:?}");
        rig.database.close_now();
    }
}

/// C11: a held list, a window and an initial-load wait end at close with nothing delivered after it.
#[tokio::test(flavor = "multi_thread")]
async fn close_ends_every_pending_stream_wait_of_a_held_handle() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let held = Held::open(&rig.database);
    held.shows(&rig, "A").await;
    held.lists_show(&rig, "A").await;
    rig.clock.advance(1_000);
    let gate = rig.world.hold_next("Users");
    let _late = { let database = rig.database.clone(); let epoch = database.session_epoch(); rig.spawn(async move { database.refresh(epoch, "User".into(), Some("all".into()), "{}".into()).await }) };
    gate.entered().await;
    let pending = rig.database.watch_query(r#"{"model":"User","relation":"all","params":{}}"#, Arc::new(Rows::default()));
    let waits = [tokio::spawn(async move { pending.wait_for_initial_load().await })];
    rig.database.close_now();

    for wait in waits {
        let ended = bound(wait).await.unwrap();
        assert!(matches!(ended, Err(DbError::Closed { .. })), "D-279: a wait for the initial load ends the close with Closed: {ended:?}");
    }
    crate::test_wait::settled(&rig, "the held list ended", || !held.rows.ended().is_empty()).await;
    assert!(held.rows.ended().iter().all(|end| *end == crate::ffi::EndCause::Closed) && held.rows.ended().len() == 1, "the held list ends once at the close: {:?}", held.rows.ended());
    rig.database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn call_prop_mutation_against_end_any_order_public() {
    let mut cases = Vec::new();
    for end in ["reset", "close", "revoked", "logout"] {
        for phase in ["before", "in_flight", "answered"] {
            cases.push(tokio::spawn(async move {
                let rig = Rig::encrypted().await;
                rig.login_ios("A").await;
                let epoch = rig.database.session_epoch();
                let gate = (phase == "in_flight").then(|| rig.world.hold_next("UnregisterDevice"));
                let call = if let Some(gate) = &gate {
                    let db = rig.database.clone();
                    let call = rig.spawn(async move { db.run(epoch, "UnregisterDevice".into(), "{}".into()).await });
                    gate.entered().await;
                    Some(call)
                } else {
                    if phase == "answered" {
                        assert!(bound(rig.database.run(epoch, "UnregisterDevice".into(), "{}".into())).await.is_ok());
                    }
                    None
                };
                if end == "logout" && phase == "in_flight" {
                    let logout_gate = rig.world.hold_next("logout");
                    let before = rig.database.life.waiting_calls();
                    let db = rig.database.clone();
                    let logout = rig.spawn(async move { db.session_call("logout".into(), "{}".into()).await });
                    crate::test_wait::settled(&rig, "logout waits behind the mutation", || rig.database.life.waiting_calls() > before).await;
                    assert_eq!(rig.world.log().iter().filter(|entry| entry.operation == "logout").count(), 0);
                    gate.unwrap().release();
                    let answer = bound(call.unwrap()).await.unwrap();
                    assert!(answer.is_ok(), "P-BND-11: mutation answer before logout: {answer:?}");
                    logout_gate.entered().await;
                    logout_gate.release();
                    let result = bound(logout).await.unwrap();
                    assert!(result.is_ok(), "logout after mutation answer: {result:?}");
                    rig.settle().await;
                    assert_eq!(rig.world.count("UnregisterDevice"), 1);
                    assert_eq!(rig.world.log().iter().filter(|entry| entry.operation == "logout").count(), 1);
                    rig.database.close_now();
                    return;
                }
                match end {
                    "reset" => bound(rig.database.session_reset()).await.unwrap(),
                    "close" => rig.database.close_now(),
                    "logout" => { bound(rig.database.session_call("logout".into(), "{}".into())).await.unwrap(); }
                    _ => {
                        rig.world.fail_next("MyProfile", Fault::Refuse { code: "SESSION_ENDED", confirmed: false });
                        let _ = bound(rig.database.run(epoch, "MyProfile".into(), "{}".into())).await;
                    }
                }
                let sent = rig.world.log().iter().filter(|entry| entry.operation == "UnregisterDevice").count();
                if let Some(gate) = gate { gate.release(); }
                let outcome = if let Some(call) = call {
                    Some(bound(call).await.unwrap())
                } else if phase == "before" {
                    Some(bound(rig.database.run(epoch, "UnregisterDevice".into(), "{}".into())).await)
                } else { None };
                if let Some(outcome) = outcome {
                    assert!(if end == "close" { matches!(outcome, Err(DbError::Closed { .. })) } else { matches!(outcome, Err(DbError::NoSession { .. })) }, "{end} {phase}: {outcome:?}");
                }
                assert_eq!(sent, usize::from(phase != "before"), "{end} {phase}");
                if end != "close" { rig.settle().await; }
                assert_eq!(rig.world.log().iter().filter(|entry| entry.operation == "UnregisterDevice").count(), sent, "request after {end} {phase}");
                rig.database.close_now();
            }));
        }
    }
    cases.push(tokio::spawn(async move {
        let rig = Rig::encrypted().await;
        rig.login_ios("A").await;
        let epoch = rig.database.session_epoch();
        let gate = rig.world.hold_next("logout");
        let db = rig.database.clone();
        let logout = rig.spawn(async move { db.session_call("logout".into(), "{}".into()).await });
        gate.entered().await;
        let before = rig.database.life.waiting_calls();
        let db = rig.database.clone();
        let call = rig.spawn(async move { db.run(epoch, "UnregisterDevice".into(), "{}".into()).await });
        crate::test_wait::settled(&rig, "mutation waits behind logout", || rig.database.life.waiting_calls() > before).await;
        assert_eq!(rig.world.count("UnregisterDevice"), 0);
        gate.release();
        assert!(bound(logout).await.unwrap().is_ok());
        let answer = bound(call).await.unwrap();
        assert!(matches!(answer, Err(DbError::NoSession { .. })), "calls.md:68: logout before mutation answer: {answer:?}");
        rig.settle().await;
        assert_eq!(rig.world.count("UnregisterDevice"), 0);
        rig.database.close_now();
    }));
    cases.push(tokio::spawn(async move {
        let rig = Rig::encrypted().await;
        rig.login_ios("A").await;
        let held = Held::open(&rig.database);
        held.shows(&rig, "A").await;
        rig.world.answer_with("UnregisterDevice", json!({"data":{"unregisterDevice":{"__typename":"User","id":"user","name":"late"}}}));
        let gate = rig.world.hold_next("UnregisterDevice");
        let db = rig.database.clone();
        let epoch = db.session_epoch();
        let call = rig.spawn(async move { db.run(epoch, "UnregisterDevice".into(), "{}".into()).await });
        gate.entered().await;
        bound(rig.database.session_reset()).await.unwrap();
        rig.login_ios("B").await;
        gate.release();
        assert!(matches!(bound(call).await.unwrap(), Err(DbError::NoSession { .. })));
        held.follow(&rig.database);
        held.shows(&rig, "B").await;
        rig.settle().await;
        assert!(held.never_showed("late"));
        assert_eq!(rig.world.count("UnregisterDevice"), 1);
        rig.database.close_now();
    }));
    for action in ["cancel", "deadline", "offline"] {
        cases.push(tokio::spawn(async move {
            let rig = Rig::encrypted().await;
            rig.login_ios("A").await;
            let epoch = rig.database.session_epoch();
            let gate = Gate::new();
            rig.world.fail_next("UnregisterDevice", Fault::HoldCommitted(gate.clone()));
            let db = rig.database.clone();
            let call = rig.spawn(async move { db.run(epoch, "UnregisterDevice".into(), "{}".into()).await });
            gate.entered().await;
            let requests = || rig.world.log().into_iter().filter(|entry| entry.operation == "UnregisterDevice").collect::<Vec<_>>();
            let original = requests().pop().unwrap();
            assert!(original.request_id.is_some() && original.sequence.is_some());
            match action {
                "cancel" => { call.abort(); assert!(bound(call).await.unwrap_err().is_cancelled()); }
                "deadline" => { rig.clock.advance(30_000); assert!(matches!(bound(call).await.unwrap(), Err(DbError::Dropped { .. })), "D-335 (1): the pair exists, the outcome is unknown"); }
                _ => { rig.database.set_online(false).await.unwrap(); bound(rig.database.session_reset()).await.unwrap(); assert!(matches!(bound(call).await.unwrap(), Err(DbError::NoSession { .. }))); }
            }
            if action != "offline" { bound(rig.database.session_reset()).await.unwrap(); }
            let at_reset = requests();
            gate.release();
            rig.settle().await;
            assert_eq!(requests(), at_reset, "request after session reset during {action}");
            assert!(at_reset.iter().all(|request| request == &original), "changed request during {action}");
            assert_eq!(rig.world.count("UnregisterDevice"), 1, "mutation executions during {action}");
            rig.database.close_now();
        }));
    }
    for case in cases { case.await.unwrap(); }
}
