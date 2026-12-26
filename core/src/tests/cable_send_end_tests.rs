//! A refused native send that overlaps the peer close of the same socket: the public close carries the peer code and
//! reason. The peer close is queued after the socket decided to return false. Whether the client took that answer or
//! acted on it before the peer close is not proven, so a client that handles send and receive apart can pass. Only the
//! first public close is read: a later second close of the socket is not excluded.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde_json::{json, Value};

use super::cable_peer::{CableTransport, Entry};
use super::numbered_peer::Peer;
use super::reactive_end_tests::bounded;
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{ByteProgress, CableEvents, CableOutcome, Config, EncryptedConfig, EncryptedEndpoints, EncryptedOperationClass, EncryptedSessionOperation, HttpRequest, OpenDatabase, OpenOptions, OpenPorts, OperationDefinition, PlatformSocket, PutFile, PutTarget, RawOutcome, ReadClaim, ReadRequest, ReadValue, TestClock, Transport};
use crate::schema::{FieldSpec, ModelSpec};
use crate::test_wait::within;
use crate::transport::TransferIdentity;
use crate::value::ScalarKind;

const EVENTS: &str = "subscription TagEvents { tagChanged { __typename id } }";
const CODE: u16 = 1012;
const REASON: &str = "SERVER_RESTARTING";

/// The first socket of the signed peer. It refuses the first sealed client frame without giving it to the peer. Its
/// `close` is only journaled, so the peer does not answer it: the one peer close of this socket is the test's.
struct Refusing { inner: Arc<dyn PlatformSocket>, peer: CableTransport, armed: AtomicBool }

#[async_trait::async_trait]
impl PlatformSocket for Refusing {
    async fn send(&self, text: String) -> bool {
        let command: Value = serde_json::from_str(&text).unwrap();
        let data: Value = command["data"].as_str().map_or(Value::Null, |data| serde_json::from_str(data).unwrap());
        if data["action"] == "frame" && self.armed.swap(false, Ordering::SeqCst) {
            self.peer.note(Entry::Rejected(0));
            return false;
        }
        self.inner.send(text).await
    }
    fn close(&self, code: u16, _: String) { self.peer.note(Entry::Closed(0, code)); }
    fn cancel(&self) { self.inner.cancel(); }
}

#[derive(Clone)]
struct Platform { peer: CableTransport, unopened: Arc<AtomicBool> }

#[async_trait::async_trait]
impl Transport for Platform {
    fn app_headers(&self) -> HashMap<String, String> { self.peer.app_headers() }
    fn rotate_connections(&self) {}
    async fn send(&self, request: HttpRequest) -> RawOutcome { self.peer.send(request).await }
    async fn open_cable(&self, url: String, headers: HashMap<String, String>, timeout: u64, events: Arc<dyn CableEvents>) -> CableOutcome {
        let first = self.unopened.swap(false, Ordering::SeqCst);
        match self.peer.open_cable(url, headers, timeout, events).await {
            CableOutcome::Open { connection } if first => CableOutcome::Open { connection: Arc::new(Refusing { inner: connection, peer: self.peer.clone(), armed: AtomicBool::new(true) }) },
            outcome => outcome,
        }
    }
    async fn put(&self, target: PutTarget, file: PutFile, identity: TransferIdentity, progress: Arc<ByteProgress>) -> RawOutcome { self.peer.put(target, file, identity, progress).await }
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_send_does_not_hide_the_overlapping_peer_close() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let http = Arc::new(SignedPeer::new(peer));
        let cable = CableTransport::new(http, pin.clone());
        let platform = Platform { peer: cable.clone(), unopened: Arc::new(AtomicBool::new(true)) };
        let session = EncryptedSessionOperation { path: "/sign-in".into(), class: EncryptedOperationClass::Login };
        let endpoints = EncryptedEndpoints { graphql: "/graphql".into(), cable: "/cable".into(), logout: "/logout".into(), bootstrap: "/bootstrap".into(), session_operations: [("signIn".into(), session)].into() };
        let encrypted = EncryptedConfig { origin: "https://peer.test".into(), server_key, pin, endpoints, protocol_label: "test".into(), cable_purpose: "test".into(), cable_channel: "test".into() };
        let ports = OpenPorts { encrypted: Some(encrypted), credentials: Some(Arc::new(Vault::default())), executor: Some(Arc::new(platform)), ..Default::default() };
        let mut model = ModelSpec::new("Tag", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
        model.listens = vec![serde_json::from_value(json!({"subscription":"TagEvents"})).unwrap()];
        let options = OpenOptions { operations: vec![OperationDefinition { name: "TagEvents".into(), document: EVENTS.into() }] };
        let directory = tempfile::tempdir().unwrap();
        let config = Config { path: Some(directory.path().join("send-end.sqlite").to_str().unwrap().to_owned()) };
        let database = OpenDatabase::new().open_with_clock(config, json!({"models":[model],"operations":[]}).to_string(), ports, TestClock::new(1_000), options, None).await.expect("database open refused");
        database.set_online(true).await.unwrap();
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let closes = database.cable_closes();
        let ReadClaim::Claimed { reader } = closes.claim_reader().await else { panic!("setup: the close claim was refused") };
        let ready = bounded("close registration", closes.pull(reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the close reader is not ready: {ready:?}");
        let channel = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
        let ReadClaim::Claimed { .. } = channel.claim_reader().await else { panic!("setup: the channel claim was refused") };

        cable.entry_after(0, |entry| *entry == Entry::Rejected(0)).await.expect("setup: no sealed frame was refused");
        cable.push_ended(0, CODE, REASON);
        let reported = bounded("close of the refused socket", closes.pull(reader)).await;
        let ended = cable.entry_after(0, |entry| *entry == Entry::PeerEnded(0)).await;
        // Recorded before the shutdown, which closes sockets on its own.
        let journal = cable.journal();
        database.close_database().await.unwrap();

        // The order of the run and every public field, also for a passing run.
        let record = format!("first public close {reported:?}; journal before shutdown {:?}; after shutdown {:?}", journal.entries, cable.journal().entries);
        eprintln!("V786 {record}");
        assert!(!journal.dropped, "setup: the journal dropped evidence");
        let event = match reported {
            Ok(Some(ReadValue::CableClose { event, .. })) => event,
            other => panic!("the refused socket was not reported: {other:?}; {record}"),
        };
        assert_eq!((event.code, event.reason.as_deref()), (Some(CODE), Some(REASON)), "code and reason of the first public close; {record}");
        assert!(ended.is_some(), "setup: the peer close was not delivered; {record}");
        let before_end: Vec<_> = journal.entries.iter().take_while(|entry| **entry != Entry::PeerEnded(0)).collect();
        assert!(!before_end.contains(&&Entry::Cancelled(0)), "the socket was cancelled before the peer closed it; {record}");
    }).await;
}
