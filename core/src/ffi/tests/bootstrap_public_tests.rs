use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::{DbError, EncryptedReply, FakeHttp, OnlineSink, PlatformObserver, RetryProgress, TestClock};
use crate::test_wait::{recv_within, within};
use crate::transport::encrypted::tests::vectors_tests::{origin, pin, public_key_der_b64};
use crate::transport::{AppPlatform, EncryptedConfig, RetrySnapshot};

struct Platform {
    sink: Mutex<Option<Arc<OnlineSink>>>,
    started: Mutex<std::sync::mpsc::Sender<()>>,
    stops: AtomicUsize,
    stopped: tokio::sync::Notify,
    at_start: Vec<bool>,
}

impl PlatformObserver for Platform {
    fn start(&self, sink: Arc<OnlineSink>) {
        *self.sink.lock().unwrap() = Some(sink.clone());
        for online in &self.at_start { sink.set_online(*online); }
        self.started.lock().unwrap().send(()).unwrap();
    }
    fn stop(&self) { self.stops.fetch_add(1, Ordering::SeqCst); self.stopped.notify_waiters(); }
}

impl Platform {
    fn offline() -> (Arc<Self>, std::sync::mpsc::Receiver<()>) { Self::reporting(&[]) }
    fn reporting(at_start: &[bool]) -> (Arc<Self>, std::sync::mpsc::Receiver<()>) {
        let (started, heard) = std::sync::mpsc::channel();
        (Arc::new(Self { sink: Mutex::default(), started: Mutex::new(started), stops: AtomicUsize::new(0), stopped: tokio::sync::Notify::new(), at_start: at_start.to_vec() }), heard)
    }
    fn go_online(&self) {
        let sink = self.sink.lock().unwrap().clone().unwrap();
        sink.set_online(true);
    }
}

struct Statuses {
    statuses: Mutex<VecDeque<u16>>,
    requests: AtomicUsize,
    online: AtomicBool,
}

#[async_trait]
impl FakeHttp for Statuses {
    async fn post(&self, _: String, _: String, _: crate::transport::NetworkPurpose) -> Result<EncryptedReply, DbError> {
        assert!(self.online.load(Ordering::SeqCst), "the fetch sent a request while the platform was offline");
        self.requests.fetch_add(1, Ordering::SeqCst);
        Ok(EncryptedReply { status: self.statuses.lock().unwrap().pop_front().expect("a scripted status"), body: String::new() })
    }
}

fn statuses(list: &[u16]) -> Arc<Statuses> {
    Arc::new(Statuses { statuses: Mutex::new(list.iter().copied().collect()), requests: AtomicUsize::new(0), online: AtomicBool::new(false) })
}

fn config() -> EncryptedConfig {
    EncryptedConfig { origin: origin().into(), pin: pin().into(), server_key: public_key_der_b64().into(), ..crate::transport::encrypted::tests::protocol_tests::config() }
}

type Fetched = tokio::task::JoinHandle<Result<super::ServerConfig, DbError>>;

fn fetch(http: &Arc<Statuses>, clock: &Arc<TestClock>, retries: Option<Arc<RetryProgress>>, platform: Arc<Platform>) -> Fetched {
    let (http, clock) = (http.clone(), clock.clone());
    tokio::spawn(async move { super::fetch_server_config_with_clock(config(), AppPlatform::Ios, "1.2".into(), None, super::FetchPorts { http, retries, observers: Some(platform) }, clock).await })
}

#[tokio::test(flavor = "multi_thread")]
async fn life_bootstrap_waits_online() {
    let (platform, started) = Platform::offline();
    let http = statuses(&[400]);
    let clock = TestClock::new(1_800_000_000_000);
    let call = fetch(&http, &clock, None, platform.clone());
    recv_within(&started);
    assert_eq!((http.requests.load(Ordering::SeqCst), clock.armed()), (0, 0));
    http.online.store(true, Ordering::SeqCst);
    platform.go_online();
    let result = within(call).await.unwrap();
    assert!(matches!(result, Err(DbError::Http { status: 400, .. })), "{result:?}");
    assert_eq!((http.requests.load(Ordering::SeqCst), clock.armed(), platform.stops.load(Ordering::SeqCst)), (1, 0, 1), "an online wait arms no timer");
}

#[tokio::test(flavor = "multi_thread")]
async fn life_bootstrap_retry() {
    let (platform, started) = Platform::offline();
    let http = statuses(&[503, 429, 400]);
    http.online.store(true, Ordering::SeqCst);
    let clock = TestClock::new(1_800_000_000_000);
    let retries = RetryProgress::new();
    let call = fetch(&http, &clock, Some(retries.clone()), platform.clone());
    recv_within(&started);
    platform.go_online();
    within(clock.await_armed(0)).await;
    assert_eq!((http.requests.load(Ordering::SeqCst), clock.armed()), (1, 1));
    assert_eq!(retries.current().waiting.first().map(|attempt| (attempt.attempt, attempt.kind, attempt.owner)), Some((1, crate::runtime::RetryPolicy::Bootstrap, crate::transport::RetryOwner::Bootstrap)));
    clock.advance(1_000);
    within(clock.await_armed(1)).await;
    assert_eq!((http.requests.load(Ordering::SeqCst), clock.armed()), (2, 2));
    assert_eq!(retries.current().waiting.first().map(|attempt| (attempt.attempt, attempt.kind, attempt.owner)), Some((2, crate::runtime::RetryPolicy::Bootstrap, crate::transport::RetryOwner::Bootstrap)));
    clock.advance(2_000);
    let result = within(call).await.unwrap();
    assert!(matches!(result, Err(DbError::Http { status: 400, .. })), "{result:?}");
    assert_eq!((http.requests.load(Ordering::SeqCst), clock.armed()), (3, 2));
    assert_eq!(retries.current(), RetrySnapshot::default());
}

#[tokio::test(flavor = "multi_thread")]
async fn life_bootstrap_cancel() {
    let (platform, started) = Platform::offline();
    let http = statuses(&[503]);
    http.online.store(true, Ordering::SeqCst);
    let clock = TestClock::new(1_800_000_000_000);
    let retries = RetryProgress::new();
    let subscription = retries.subscribe();
    let call = fetch(&http, &clock, Some(retries.clone()), platform.clone());
    recv_within(&started);
    platform.go_online();
    within(clock.await_armed(0)).await;
    let waiting = within(subscription.next()).await.unwrap().waiting;
    assert_eq!((waiting.len(), waiting[0].owner), (1, crate::transport::RetryOwner::Bootstrap));
    call.abort();
    assert!(within(call).await.unwrap_err().is_cancelled());
    let last = within(subscription.next()).await.unwrap();
    assert!(last.waiting.is_empty());
    crate::test_wait::signalled(&platform.stopped, "the platform observers stopped with the cancelled call", || platform.stops.load(Ordering::SeqCst) == 1).await;
    subscription.cancel();
    assert_eq!(http.requests.load(Ordering::SeqCst), 1);
}

struct Answering { requests: AtomicUsize, clock: Arc<TestClock> }

#[async_trait]
impl FakeHttp for Answering {
    async fn post(&self, _: String, body: String, _: crate::transport::NetworkPurpose) -> Result<EncryptedReply, DbError> {
        assert_eq!(self.requests.fetch_add(1, Ordering::SeqCst), 0, "the fetch sent a second request");
        assert_eq!(self.clock.armed(), 0, "a timer was armed before the first answer");
        let reply = crate::transport::encrypted::tests::bootstrap_tests::good_reply(&body);
        Ok(EncryptedReply { status: reply.status, body: reply.body })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn life_prop_bootstrap_start_orders() {
    let mut configs = Vec::new();
    for (order, at_start, after_call) in [("online before the call", &[true][..], false), ("online after the call", &[][..], true), ("flap before the first request", &[true, false][..], true)] {
        let (platform, started) = Platform::reporting(at_start);
        let clock = TestClock::new(1_800_000_000_000);
        let http = Arc::new(Answering { requests: AtomicUsize::new(0), clock: clock.clone() });
        let call = tokio::spawn({
            let (http, clock, platform) = (http.clone(), clock.clone(), platform.clone());
            async move { super::fetch_server_config_with_clock(crate::transport::encrypted::tests::bootstrap_tests::configuration(), AppPlatform::Ios, "1.2".into(), None, super::FetchPorts { http, retries: None, observers: Some(platform) }, clock).await }
        });
        recv_within(&started);
        if after_call { platform.go_online(); }
        let config = within(call).await.unwrap().unwrap_or_else(|error| panic!("{order}: {error:?}"));
        assert_eq!((http.requests.load(Ordering::SeqCst), clock.armed()), (1, 0), "{order}");
        configs.push(config);
    }
    assert!(configs.iter().all(|config| *config == configs[0]), "the result differs across orders");
}

struct FailedHandshake(AtomicUsize);

#[async_trait]
impl crate::ffi::EncryptedHttp for FailedHandshake {
    fn app_headers(&self) -> std::collections::HashMap<String, String> { Default::default() }
    fn rotate_connections(&self) {}
    async fn send(&self, _: crate::transport::HttpRequest) -> crate::transport::RawOutcome {
        use crate::transport::{RawFailure, RawOutcome};
        match self.0.fetch_add(1, Ordering::SeqCst) {
            0 => RawOutcome::Failed { failure: RawFailure { domain: "NSURLErrorDomain".into(), code: Some(-1200), message: "handshake".into() } },
            1 => RawOutcome::response(400, ""),
            _ => panic!("unexpected bootstrap attempt"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_retries_an_interrupted_handshake() {
    let (platform, _started) = Platform::reporting(&[true]);
    let http = Arc::new(FailedHandshake(AtomicUsize::new(0)));
    let clock = TestClock::new(1_800_000_000_000);
    let ports = super::FetchPorts { http: http.clone(), retries: None, observers: Some(platform) };
    let mut call = Box::pin(super::fetch_server_config_with_clock(config(), AppPlatform::Ios, "1.2".into(), None, ports, clock.clone()));
    within(async {
        tokio::select! {
            answer = &mut call => panic!("ended before retry: {answer:?}"),
            _ = clock.await_armed(0) => clock.advance(1_000),
        }
    }).await;
    assert!(matches!(within(call).await, Err(DbError::Http { status: 400, .. })));
    assert_eq!(http.0.load(Ordering::SeqCst), 2);
}
