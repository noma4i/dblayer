use crate::ffi::tape::StreamDelivery;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;

use super::rig_tests::{bound};
use super::rig_models::plain_models;
use crate::ffi::tests::encrypted_tests::ThroughServer;
use crate::ffi::tests::session_guards_tests::{Rig, SOCIAL_BODY};
use crate::ffi::{ByteProgress, Config, Database, DbError, PutReply, ReadRequest, FakeTransport, TransportRequest};
use crate::transport::encrypted::cable::tests::peer_tests::{CablePeer, PeerEvent};

pub(super) struct Peer {
    pub(super) cable: CablePeer,
}

impl Peer {
    pub(super) fn new(config: crate::transport::EncryptedConfig, subscribed: mpsc::UnboundedSender<String>, closed: mpsc::UnboundedSender<String>) -> Self {
        Self { cable: CablePeer::observed(config, move |event| { let _ = match event { PeerEvent::Subscribed(token) => subscribed.send(token), PeerEvent::Closed(token) => closed.send(token) }; }) }
    }
}

#[async_trait]
impl FakeTransport for Peer {
    fn cable(&self) -> Option<&CablePeer> { Some(&self.cable) }
    async fn query(&self, _: TransportRequest) -> Result<String, DbError> { unreachable!() }
    async fn mutate(&self, _: TransportRequest) -> Result<String, DbError> { unreachable!() }
    async fn put(&self, _: String, _: std::collections::HashMap<String, String>, _: crate::transport::PutFile, _: crate::transport::TransferIdentity, _: Arc<ByteProgress>) -> Result<PutReply, DbError> { unreachable!() }
}

struct Rows;
impl crate::ffi::tape::Reader for Rows { fn delivered(&self, _: StreamDelivery) {} }

#[tokio::test(flavor = "multi_thread")]
async fn a_live_reader_reopens_after_the_peer_close_deadline() {
    let clock = crate::ffi::TestClock::new(1_000_000);
    let rig = Rig { server: crate::transport::encrypted::tests::fake_server_tests::FakeServer::new(clock.manual()), credentials: Arc::default() };
    let config = crate::transport::encrypted::tests::protocol_tests::config();
    let (subscribed, mut subscriptions) = mpsc::unbounded_channel();
    let (closed, mut closes) = mpsc::unbounded_channel();
    let peer = Arc::new(Peer::new(config.clone(), subscribed, closed));
    let ports = crate::ffi::OpenPorts { partial_operations: true, transport: Some(peer.clone()), encrypted: Some(config), credentials: Some(rig.credentials.clone()), http: Some(Arc::new(ThroughServer(rig.server.clone()))), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
    let database = Database::open_with_clock(Config { path: None }, crate::ffi::specs(plain_models()), ports, clock.clone()).await.unwrap();
    database.register_operations(r#"[{"name":"Notices","document":"subscription Notices { notices { id } }","rootPath":"notices"}]"#.into()).await.unwrap();
    database.set_online(true).await.unwrap();
    bound(database.session_call("social".into(), SOCIAL_BODY.into())).await.unwrap();
    let subscribe = || database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Notice".into() });

    let first = subscribe();
    let old = crate::test_wait::within(subscriptions.recv()).await.unwrap();
    assert!(matches!(bound(first.pull_next()).await, Some(crate::ffi::ReadValue::Ready)));
    drop(first);
    assert_eq!(crate::test_wait::within(closes.recv()).await.as_deref(), Some(old.as_str()));

    let reopened = subscribe();
    crate::test_wait::settled(&database, "the closing peer is silent before the deadline", || peer.cable.connects() == 1).await;
    clock.advance(crate::owners::read::CLOSE_DRAIN.as_millis() as u64);
    let current = crate::test_wait::within(subscriptions.recv()).await.unwrap();
    assert_ne!(current, old);
    assert!(matches!(bound(reopened.pull_next()).await, Some(crate::ffi::ReadValue::Ready)));
    assert!(peer.cable.event(&current, serde_json::json!({"data":{"notices":{"id":"reopened"}}})));
    assert!(matches!(bound(reopened.pull_next()).await, Some(crate::ffi::ReadValue::Event { id, .. }) if id == "reopened"));
    drop(reopened);
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn feed_keeps_the_same_socket_during_inbound_updates() {
    let clock = crate::ffi::TestClock::new(1_000_000);
    let rig = Rig { server: crate::transport::encrypted::tests::fake_server_tests::FakeServer::new(clock.manual()), credentials: Arc::default() };
    let config = crate::transport::encrypted::tests::protocol_tests::config();
    let (subscribed, mut subscriptions) = mpsc::unbounded_channel();
    let (closed, _) = mpsc::unbounded_channel();
    let mut peer = Peer::new(config.clone(), subscribed, closed);
    let contract = Arc::new(std::sync::Mutex::new(crate::server_contract::CableContract { answer_ping: true, ..Default::default() }));
    peer.cable = peer.cable.with_contract(contract.clone());
    let peer = Arc::new(peer);
    let ports = crate::ffi::OpenPorts { partial_operations: true, transport: Some(peer.clone()), encrypted: Some(config), credentials: Some(rig.credentials.clone()), http: Some(Arc::new(ThroughServer(rig.server.clone()))), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() };
    let database = Database::open_with_clock(Config { path: None }, crate::ffi::specs(plain_models()), ports, clock.clone()).await.unwrap();
    database.register_operations(r#"[{"name":"Notices","document":"subscription Notices { notices { id } }","rootPath":"notices"}]"#.into()).await.unwrap();
    database.set_online(true).await.unwrap();
    bound(database.session_call("social".into(), SOCIAL_BODY.into())).await.unwrap();
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Notice".into() });
    let token = crate::test_wait::within(subscriptions.recv()).await.unwrap();
    assert!(matches!(bound(stream.pull_next()).await, Some(crate::ffi::ReadValue::Ready)));

    for pulse in 1..=8 {
        clock.advance(10_000);
        let id = format!("notice-{pulse}");
        assert!(peer.cable.event(&token, serde_json::json!({"data":{"notices":{"id":id}}})));
        assert!(matches!(bound(stream.pull_next()).await, Some(crate::ffi::ReadValue::Event { id: delivered, .. }) if delivered == id));
        if pulse % 3 == 0 {
            crate::test_wait::settled(&database, "the peer received a ping during incoming updates", || {
                contract.lock().unwrap().frames.iter().filter(|frame| frame["t"] == "ping").count() >= pulse / 3
            }).await;
        }
    }
    assert_eq!(peer.cable.connects(), 1);
    drop(stream);
    database.close_now();
}

#[tokio::test(flavor = "multi_thread")]
async fn feed_prop_census_from_owners() {
    let rig = Rig::new();
    let config = crate::transport::encrypted::tests::protocol_tests::config();
    let (subscribed, mut subscriptions) = mpsc::unbounded_channel();
    let (closed, mut closes) = mpsc::unbounded_channel();
    let peer = Arc::new(Peer::new(config.clone(), subscribed, closed));
    let database = Database::open(Config { path: None }, crate::ffi::specs(plain_models()), crate::ffi::OpenPorts { partial_operations: true, transport: Some(peer), encrypted: Some(config), credentials: Some(rig.credentials.clone()), http: Some(Arc::new(ThroughServer(rig.server.clone()))), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }).await.unwrap();
    database.register_operations(r#"[{"name":"Notices","document":"subscription Notices { notices { id } }","rootPath":"notices"}]"#.into()).await.unwrap();
    database.set_online(true).await.unwrap();
    bound(database.session_call("social".into(), SOCIAL_BODY.into())).await.unwrap();
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Notice".into() });
    let token = crate::test_wait::within(subscriptions.recv()).await.unwrap();
    let active = bound(database.subscription_census()).await.unwrap();
    assert_eq!(active.subscriptions, 1);
    drop(stream);
    assert_eq!(crate::test_wait::within(closes.recv()).await.as_deref(), Some(token.as_str()));
    let life = database.life_handle();
    crate::test_wait::within(tokio::task::spawn_blocking(move || life.barrier())).await.unwrap();
    let released = bound(database.subscription_census()).await.unwrap();
    assert_eq!((released.observed_queries, released.subscriptions, released.retained_observers), (0, 0, 0));
    bound(database.close_database()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_encrypted_cable_cannot_deliver_into_the_next_account() {
    let rig = Rig::new();
    let config = crate::transport::encrypted::tests::protocol_tests::config();
    let (subscribed, mut subscriptions) = mpsc::unbounded_channel();
    let (closed, mut closes) = mpsc::unbounded_channel();
    let peer = Arc::new(Peer::new(config.clone(), subscribed, closed));
    let database = Database::open(Config { path: None }, crate::ffi::specs(plain_models()), crate::ffi::OpenPorts { partial_operations: true, transport: Some(peer.clone()), encrypted: Some(config), credentials: Some(rig.credentials.clone()), http: Some(Arc::new(ThroughServer(rig.server.clone()))), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }).await.unwrap();
    database.register_operations(r#"[{"name":"Notices","document":"subscription Notices { notices { id } }","rootPath":"notices"}]"#.into()).await.unwrap();
    database.set_online(true).await.unwrap();
    bound(database.session_call("social".into(), SOCIAL_BODY.into())).await.unwrap();
    let query = r#"{"model":"Notice","relation":"recent","params":{}}"#;
    let first = database.subscribe_reading(database.session_epoch(), ReadRequest::List { query: crate::ffi::QuerySpec::json(query) }, Arc::new(Rows));
    let old = crate::test_wait::within(subscriptions.recv()).await.unwrap();
    bound(database.session_reset()).await.unwrap();
    assert_eq!(crate::test_wait::within(closes.recv()).await.as_deref(), Some(old.as_str()));
    bound(database.session_call("social".into(), SOCIAL_BODY.into())).await.unwrap();
    let second = database.subscribe_reading(database.session_epoch(), ReadRequest::List { query: crate::ffi::QuerySpec::json(query) }, Arc::new(Rows));
    let current = crate::test_wait::within(subscriptions.recv()).await.unwrap();
    assert_ne!(current, old);
    peer.cable.event(&old, serde_json::json!({"data":{"notices":{"id":"old"}}}));
    assert!(bound(database.read_query(database.session_epoch(), crate::ffi::QuerySpec::json(query))).await.unwrap().is_empty());
    database.cancel_stream(first);
    database.cancel_stream(second);
    database.close_now();
}

/// net_background_closes_the_cable (D-444): the move to the background closes the open cable, the idle minute sends nothing, the return opens it again.
#[tokio::test(flavor = "multi_thread")]
async fn net_background_closes_the_cable() {
    let clock = crate::ffi::TestClock::new(1_000_000);
    let rig = Rig { server: crate::transport::encrypted::tests::fake_server_tests::FakeServer::new(clock.manual()), credentials: Arc::default() };
    let config = crate::transport::encrypted::tests::protocol_tests::config();
    let (subscribed, mut subscriptions) = mpsc::unbounded_channel();
    let (closed, mut closes) = mpsc::unbounded_channel();
    let peer = Arc::new(Peer::new(config.clone(), subscribed, closed));
    let database = Database::open_with_clock(Config { path: None }, crate::ffi::specs(plain_models()), crate::ffi::OpenPorts { partial_operations: true, transport: Some(peer.clone()), encrypted: Some(config), credentials: Some(rig.credentials.clone()), http: Some(Arc::new(ThroughServer(rig.server.clone()))), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }, clock.clone()).await.unwrap();
    database.register_operations(r#"[{"name":"Notices","document":"subscription Notices { notices { id } }","rootPath":"notices"}]"#.into()).await.unwrap();
    database.set_online(true).await.unwrap();
    bound(database.session_call("social".into(), SOCIAL_BODY.into())).await.unwrap();
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Notice".into() });
    let token = crate::test_wait::within(subscriptions.recv()).await.unwrap();

    let sink = crate::ffi::OnlineSink::of_life(&database.life);
    let registration = sink.register_foreground();
    sink.enter_background(registration);
    assert_eq!(crate::test_wait::within(closes.recv()).await.as_deref(), Some(token.as_str()));
    let sent = peer.cable.received();
    clock.advance(60_000);
    let life = database.life_handle();
    crate::test_wait::within(tokio::task::spawn_blocking(move || life.barrier())).await.unwrap();
    assert_eq!((peer.cable.received() - sent, peer.cable.connects()), (0, 1), "a minute in the background sends no frame and opens no cable");

    sink.enter_foreground(registration);
    crate::test_wait::within(subscriptions.recv()).await.unwrap();
    assert_eq!(peer.cable.connects(), 2);
    drop(stream);
    database.close_now();
}
