//! A refused binary frame: the first close call of that platform socket carries 1003, before the database is closed.
//! Later close calls are allowed. The journal counts calls of the platform socket, not frames on the wire.
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::json;

use super::cable_peer::{CableTransport, Entry, Journal};
use super::numbered_peer::Peer;
use super::reactive_end_tests::bounded;
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{ByteProgress, CableEvents, CableOutcome, Config, Database, EncryptedConfig, EncryptedEndpoints, EncryptedOperationClass, EncryptedSessionOperation, HttpRequest, OpenDatabase, OpenOptions, OpenPorts, OperationDefinition, PutFile, PutTarget, RawOutcome, ReadClaim, ReadRequest, ReadStream, ReadValue, TestClock, Transport};
use crate::schema::{FieldSpec, ModelSpec};
use crate::test_wait::within;
use crate::transport::TransferIdentity;
use crate::value::ScalarKind;

const EVENTS: &str = "subscription TagEvents { tagChanged { __typename id } }";

/// Where the binary frame meets the first socket.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Order { BeforeHandover, Established }

/// The signed cable peer as the platform. It can report a binary frame on the first socket before the connection
/// is handed over. The delivery of the peer starts afterwards, so the callbacks of that socket stay serial.
#[derive(Clone)]
struct Platform { peer: CableTransport, refuse_next_open: Arc<AtomicBool> }

#[async_trait::async_trait]
impl Transport for Platform {
    fn app_headers(&self) -> HashMap<String, String> { self.peer.app_headers() }
    fn rotate_connections(&self) {}
    async fn send(&self, request: HttpRequest) -> RawOutcome { self.peer.send(request).await }
    async fn open_cable(&self, url: String, headers: HashMap<String, String>, timeout: u64, events: Arc<dyn CableEvents>) -> CableOutcome {
        if self.refuse_next_open.swap(false, Ordering::SeqCst) { self.peer.report_binary(0, &*events); }
        self.peer.open_cable(url, headers, timeout, events).await
    }
    async fn put(&self, target: PutTarget, file: PutFile, identity: TransferIdentity, progress: Arc<ByteProgress>) -> RawOutcome { self.peer.put(target, file, identity, progress).await }
}

struct Stand { platform: Platform, database: Arc<Database>, closes: Arc<ReadStream>, closes_reader: u64, _channel: Arc<ReadStream>, _directory: tempfile::TempDir }

/// A signed database with a registered reader of the closes and one events reader that opens the cable.
async fn open_stand((peer, server_key, pin): (Peer, String, String), order: Order) -> Stand {
    let http = Arc::new(SignedPeer::new(peer));
    let platform = Platform { peer: CableTransport::new(http, pin.clone()), refuse_next_open: Arc::new(AtomicBool::new(order == Order::BeforeHandover)) };
    let session = EncryptedSessionOperation { path: "/sign-in".into(), class: EncryptedOperationClass::Login };
    let endpoints = EncryptedEndpoints { graphql: "/graphql".into(), cable: "/cable".into(), logout: "/logout".into(), bootstrap: "/bootstrap".into(), session_operations: [("signIn".into(), session)].into() };
    let encrypted = EncryptedConfig { origin: "https://peer.test".into(), server_key, pin, endpoints, protocol_label: "test".into(), cable_purpose: "test".into(), cable_channel: "test".into() };
    let ports = OpenPorts { encrypted: Some(encrypted), credentials: Some(Arc::new(Vault::default())), executor: Some(Arc::new(platform.clone())), ..Default::default() };
    let mut model = ModelSpec::new("Tag", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    model.listens = vec![serde_json::from_value(json!({"subscription":"TagEvents"})).unwrap()];
    let options = OpenOptions { operations: vec![OperationDefinition { name: "TagEvents".into(), document: EVENTS.into() }] };
    let directory = tempfile::tempdir().unwrap();
    let config = Config { path: Some(directory.path().join("rejection.sqlite").to_str().unwrap().to_owned()) };
    let database = OpenDatabase::new().open_with_clock(config, json!({"models":[model],"operations":[]}).to_string(), ports, TestClock::new(1_000), options, None).await.expect("database open refused");
    database.set_online(true).await.unwrap();
    database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
    let closes = database.cable_closes();
    let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the close claim was refused") };
    let ready = bounded("close registration", closes.pull(closes_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the close reader is not ready: {ready:?}");
    let channel = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
    let ReadClaim::Claimed { .. } = channel.claim_reader().await else { panic!("setup: the channel claim was refused") };
    Stand { platform, database, closes, closes_reader, _channel: channel, _directory: directory }
}

/// The acts of all sockets without the sent frames.
fn lifecycle(journal: &Journal) -> Vec<Entry> {
    assert!(!journal.dropped, "the journal dropped evidence: {:?}", journal.entries);
    journal.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).cloned().collect()
}

/// The binary callback and the ends of the first socket, at most the first two, seen before the database is closed,
/// and the record of the whole run.
async fn refuse(keys: (Peer, String, String), order: Order) -> (Vec<Entry>, String) {
    let stand = open_stand(keys, order).await;
    let peer = &stand.platform.peer;
    if order == Order::Established {
        let (socket, _) = peer.sent(|frame| frame["t"] == "subscribe").await.expect("setup: no subscribe");
        assert_eq!(socket, 0, "setup: the first socket");
        peer.push_binary(socket);
    }
    // Position, connection, code, reason, failure, initiator and `intended` of the reported terminal.
    let reported = match bounded("close of the refused socket", stand.closes.pull(stand.closes_reader)).await {
        Ok(Some(ReadValue::CableClose { position, event })) => format!("position {position}: {event:?}"),
        other => panic!("{order:?}: the refused socket was not reported: {other:?}"),
    };
    // Only a wait: the outcome is read from the journal below.
    peer.entry_after(0, |entry| matches!(entry, Entry::Closed(0, _) | Entry::Cancelled(0))).await;
    let before = lifecycle(&peer.journal());
    let first = before.iter().filter(|entry| matches!(entry, Entry::Binary(0) | Entry::Closed(0, _) | Entry::Cancelled(0))).take(2).cloned().collect();
    stand.database.close_database().await.unwrap();
    let after = lifecycle(&peer.journal());
    let record = format!("{order:?}\n  reported {reported}\n  before shutdown {before:?}\n  after shutdown {after:?}");
    (first, record)
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_binary_frame_first_closes_its_socket_with_1003() {
    let keys = [Peer::new(), Peer::new()];
    within(async {
        let mut firsts = Vec::new();
        let mut records = Vec::new();
        for (keys, order) in keys.into_iter().zip([Order::BeforeHandover, Order::Established]) {
            let (first, record) = refuse(keys, order).await;
            firsts.push((order, first));
            records.push(record);
        }
        let expected = vec![Entry::Binary(0), Entry::Closed(0, 1003)];
        assert_eq!(firsts, [(Order::BeforeHandover, expected.clone()), (Order::Established, expected)], "the binary callback and then the first end of the refused socket\n{}", records.join("\n"));
    }).await;
}
