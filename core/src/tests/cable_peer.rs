//! Server side of the protected cable for the signed peer. It acknowledges each subscription unless a test withholds one, and journals what each socket did.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aes_gcm::{aead::{Aead, KeyInit, Payload}, Aes256Gcm, Nonce};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hkdf::Hkdf;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use x25519_dalek::{PublicKey, StaticSecret};

use super::signed_nodes_peer::SignedPeer;
use crate::ffi::{ByteProgress, CableEvents, CableOutcome, HttpRequest, PlatformSocket, PutFile, PutTarget, RawFailure, RawOutcome, Transport};
use crate::transport::TransferIdentity;

const CHALLENGE: [u8; 32] = [9; 32];
const PRIVATE_KEY: [u8; 32] = [7; 32];
/// The bound of the journal, of the sockets and of the server frames queued for one socket.
const JOURNAL_LIMIT: usize = 64;
const SOCKET_LIMIT: usize = 4;
const WIRE_LIMIT: usize = 16;
/// The whole life of one delivery. Not shorter than the test work bound, and below the process deadline.
const DELIVERY_LIFETIME: Duration = Duration::from_secs(8);

fn decoded(text: &str) -> Vec<u8> { URL_SAFE_NO_PAD.decode(text).unwrap() }

/// One act of a socket, named by the order of its open. `Sent` holds the decrypted client frame, `Closed` the code of the
/// client. `Held` is a frame whose native send a test keeps pending. Without a release that send ends in one of two ways:
/// `Abandoned`, the client dropped it, or `Refused`, it returned false after `cancel`.
/// `Binary` and `PeerEnded` are acts of the server side: that callback is about to run.
/// `Rejected` is a send that a wrapper, or this peer behind `refuse_next_hello`, answers with false without a `cancel`.
/// It is journaled before the return, so it does not show that the client took the answer. `Channel` and `Hello` are the
/// raw channel subscribe and hello of the client, journaled only behind `record_handshake`. Behind `refuse_next_hello`,
/// `Rejected` is that hello, journaled behind the return of the close callback, and no `Hello` stands for it.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Entry { Opened(usize), Sent(usize, Value), Held(usize, Value), Abandoned(usize), Refused(usize), Closed(usize, u16), Cancelled(usize), Binary(usize), Rejected(usize), PeerEnded(usize), Channel(usize), Hello(usize) }

/// What a test asks of the raw handshake: its record, and a peer close at the next channel subscribe or pending hello.
#[derive(Default)]
struct Handshake { recorded: AtomicBool, end: Mutex<Option<(u16, &'static str)>>, refused_hello: Mutex<Option<(u16, &'static str)>> }

/// The subscribe whose native send a test keeps pending, by its document, and the release of that send.
type HeldSend = Arc<Mutex<Option<(String, oneshot::Receiver<()>)>>>;

/// Lives as long as a held send: a drop before the return is the client giving that send up.
struct Pending { journal: Arc<watch::Sender<Journal>>, ordinal: usize, returned: bool }

impl Drop for Pending {
    fn drop(&mut self) { if !self.returned { record(&self.journal, Entry::Abandoned(self.ordinal)); } }
}


/// The acts in their order. `dropped`: a bound was reached, so the journal is no full evidence.
#[derive(Clone, Default)]
pub(super) struct Journal { pub entries: Vec<Entry>, pub dropped: bool }

fn record(journal: &watch::Sender<Journal>, entry: Entry) {
    journal.send_modify(|journal| if journal.entries.len() < JOURNAL_LIMIT { journal.entries.push(entry) } else { journal.dropped = true });
}

/// What the server side of one socket hands to the client, in order.
enum Wire { Challenge(Value), Confirm(Value), Key([u8; 32]), Frame(Value), Binary(usize), Hold(oneshot::Receiver<()>), Reached(oneshot::Sender<()>), Ended(u16), Terminal(usize, u16, &'static str), TerminalThen(usize, u16, &'static str, oneshot::Sender<()>), Cancel }

fn queue(journal: &watch::Sender<Journal>, wire: &mpsc::Sender<Wire>, item: Wire) {
    // A closed queue is an ended socket, a full one lost evidence.
    if matches!(wire.try_send(item), Err(mpsc::error::TrySendError::Full(_))) { journal.send_modify(|journal| journal.dropped = true); }
}

/// Journals the call and then makes it, so every close made inside it comes later in the journal.
fn binary(journal: &watch::Sender<Journal>, socket: usize, events: &dyn CableEvents) {
    record(journal, Entry::Binary(socket));
    events.binary(vec![0]);
}

/// The one caller of the client events of a socket. It numbers and seals the frames, so no lock is held over a callback.
async fn deliver(mut wire: mpsc::Receiver<Wire>, events: Arc<dyn CableEvents>, journal: Arc<watch::Sender<Journal>>) {
    let (mut identifier, mut key, mut next) = (Value::Null, [0_u8; 32], 0_u64);
    let deadline = tokio::time::Instant::now() + DELIVERY_LIFETIME;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let item = match tokio::time::timeout(left, wire.recv()).await {
            Ok(Some(item)) if !left.is_zero() => item,
            Ok(None) => break,
            // Expiry leaves no full evidence and reports no terminal to the client.
            _ => { journal.send_modify(|journal| journal.dropped = true); break; }
        };
        match item {
            Wire::Challenge(challenge) => events.frame(challenge.to_string()),
            Wire::Confirm(confirmed) => {
                identifier = confirmed;
                events.frame(json!({"identifier":identifier,"type":"confirm_subscription"}).to_string());
            }
            Wire::Key(derived) => key = derived,
            Wire::Frame(mut body) => {
                body["n"] = json!(next);
                let mut iv = [0_u8; 12]; // One IV for each number of the direction.
                iv[..8].copy_from_slice(&next.to_le_bytes());
                next += 1;
                let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"dir","enc":"A256GCM"}"#);
                let cipher = Aes256Gcm::new_from_slice(&key).unwrap();
                let sealed = cipher.encrypt(Nonce::from_slice(&iv), Payload { msg: body.to_string().as_bytes(), aad: header.as_bytes() }).unwrap();
                let (text, tag) = sealed.split_at(sealed.len() - 16);
                let token = [header, String::new(), URL_SAFE_NO_PAD.encode(iv), URL_SAFE_NO_PAD.encode(text), URL_SAFE_NO_PAD.encode(tag)].join(".");
                events.frame(json!({"identifier":identifier,"message":{"frame":token}}).to_string());
            }
            Wire::Binary(socket) => binary(&journal, socket, &*events),
            // What is queued behind stays on the wire, in order, until the release.
            // A dropped sender is no release: the order its holder wanted is lost.
            Wire::Hold(released) => if !matches!(tokio::time::timeout(deadline.saturating_duration_since(tokio::time::Instant::now()), released).await, Ok(Ok(()))) {
                journal.send_modify(|journal| journal.dropped = true);
                break;
            },
            // Nobody waiting is no loss of evidence.
            Wire::Reached(reached) => { let _ = reached.send(()); }
            // The end of the socket ends this task and lets the client events go.
            Wire::Ended(code) => { events.ended(Some(code), None, None); break; }
            Wire::Terminal(socket, code, reason) => {
                record(&journal, Entry::PeerEnded(socket));
                events.ended(Some(code), Some(reason.into()), None);
                break;
            }
            Wire::TerminalThen(socket, code, reason, returned) => {
                record(&journal, Entry::PeerEnded(socket));
                events.ended(Some(code), Some(reason.into()), None);
                let _ = returned.send(()); // Only behind the return of the callback.
                break;
            }
            Wire::Cancel => break,
        }
    }
}

/// The signed peer with a scripted cable. A socket opens with a challenge and can reach the established state, unless
/// `end_next_open`, `end_next_channel` or `refuse_next_hello` closes it first.
#[derive(Clone)]
pub(super) struct CableTransport { http: Arc<SignedPeer>, pin: String, journal: Arc<watch::Sender<Journal>>, wires: Arc<Mutex<Vec<mpsc::Sender<Wire>>>>, withheld: Arc<Mutex<Option<String>>>, unconfirmed: Arc<Mutex<Option<Value>>>, held: HeldSend, early_end: Arc<Mutex<Option<(u16, &'static str)>>>, handshake: Arc<Handshake>, runtime: tokio::runtime::Handle }

impl CableTransport {
    pub(super) fn new(http: Arc<SignedPeer>, pin: String) -> Self {
        Self { http, pin, journal: Arc::new(watch::Sender::new(Journal::default())), wires: Default::default(), withheld: Default::default(), unconfirmed: Default::default(), held: Default::default(), early_end: Default::default(), handshake: Default::default(), runtime: tokio::runtime::Handle::current() }
    }

    /// The next socket gets no challenge: the one callback queued for it is the peer's close, so it never gets ready. The
    /// close is not ordered against the return of the open call.
    pub(super) fn end_next_open(&self, code: u16, reason: &'static str) { *self.early_end.lock().unwrap() = Some((code, reason)); }

    /// The next channel subscribe gets the peer's close in place of its confirmation, so that socket got a challenge and
    /// the client has no turn for its hello.
    pub(super) fn end_next_channel(&self, code: u16, reason: &'static str) { *self.handshake.end.lock().unwrap() = Some((code, reason)); }

    /// The next hello send stays pending while the peer closes, and returns false once that close callback has returned.
    pub(super) fn refuse_next_hello(&self, code: u16, reason: &'static str) { *self.handshake.refused_hello.lock().unwrap() = Some((code, reason)); }

    /// Journals the raw channel subscribe and hello of every socket from now on.
    pub(super) fn record_handshake(&self) { self.handshake.recorded.store(true, Ordering::SeqCst); }

    /// Keeps the native send of the next subscribe of this document pending until the returned sender is used or the
    /// socket is cancelled. Premise of the stand: a socket whose send did not return through a release stays blocked and
    /// answers `close` with no terminal, whether or not the client still holds that send.
    #[must_use]
    pub(super) fn hold_send(&self, document: &str) -> oneshot::Sender<()> {
        let (release, released) = oneshot::channel();
        *self.held.lock().unwrap() = Some((document.to_owned(), released));
        release
    }

    /// Leaves the next subscribe of this document without its `subscribed`. The test answers it, if at all, with `push`.
    pub(super) fn withhold_confirmation(&self, document: &str) { *self.withheld.lock().unwrap() = Some(document.to_owned()); }

    /// The id of the last subscribe that the peer left without its `subscribed`. Set before the journal shows that frame.
    pub(super) fn unconfirmed(&self) -> Option<Value> { self.unconfirmed.lock().unwrap().clone() }

    pub(super) fn journal(&self) -> Journal { self.journal.borrow().clone() }

    /// The first client frame that `wanted` accepts, with its socket. None: none arrived within the bound.
    pub(super) async fn sent(&self, wanted: impl Fn(&Value) -> bool) -> Option<(usize, Value)> { self.sent_after(0, wanted).await }

    /// `sent` among the entries from the journal index `from` on.
    pub(super) async fn sent_after(&self, from: usize, wanted: impl Fn(&Value) -> bool) -> Option<(usize, Value)> {
        match self.entry_after(from, |entry| matches!(entry, Entry::Sent(_, frame) if wanted(frame))).await { Some(Entry::Sent(socket, frame)) => Some((socket, frame)), _ => None }
    }

    /// The first entry from the journal index `from` on that `wanted` accepts. None: none arrived within the bound.
    pub(super) async fn entry_after(&self, from: usize, wanted: impl Fn(&Entry) -> bool) -> Option<Entry> {
        let found = |journal: &Journal| journal.entries.iter().skip(from).find(|entry| wanted(entry)).cloned();
        let mut changes = self.journal.subscribe();
        let _ = tokio::time::timeout(Duration::from_secs(2), changes.wait_for(|journal| found(journal).is_some())).await;
        found(&self.journal.borrow())
    }

    /// Stops the delivery of one socket behind the frames queued before, until the returned sender is used.
    #[must_use]
    pub(super) fn hold(&self, socket: usize) -> oneshot::Sender<()> {
        let (release, released) = oneshot::channel();
        let wire = self.wires.lock().unwrap()[socket].clone();
        queue(&self.journal, &wire, Wire::Hold(released));
        release
    }

    /// Resolves once every callback queued on this socket before it has returned. It says nothing about what the
    /// client did with those frames afterwards.
    pub(super) fn delivered(&self, socket: usize) -> oneshot::Receiver<()> {
        let (reached, delivered) = oneshot::channel();
        let wire = self.wires.lock().unwrap()[socket].clone();
        queue(&self.journal, &wire, Wire::Reached(reached));
        delivered
    }

    /// Journals an act that a wrapper of this peer sees itself.
    pub(super) fn note(&self, entry: Entry) { record(&self.journal, entry); }

    /// Ends an established socket with the peer's close, behind every callback queued on it before.
    pub(super) fn push_ended(&self, socket: usize, code: u16, reason: &'static str) {
        let wire = self.wires.lock().unwrap()[socket].clone();
        queue(&self.journal, &wire, Wire::Terminal(socket, code, reason));
    }

    /// Sends one binary frame on an established socket, after every frame queued on it before.
    pub(super) fn push_binary(&self, socket: usize) {
        let wire = self.wires.lock().unwrap()[socket].clone();
        queue(&self.journal, &wire, Wire::Binary(socket));
    }

    /// Reports one binary frame of a socket whose delivery has not started yet. The caller is then its one caller.
    pub(super) fn report_binary(&self, socket: usize, events: &dyn CableEvents) { binary(&self.journal, socket, events); }

    /// Sends one server frame on an established socket, after every frame queued on it before.
    pub(super) fn push(&self, socket: usize, body: Value) {
        let wire = self.wires.lock().unwrap()[socket].clone();
        queue(&self.journal, &wire, Wire::Frame(body));
    }
}

struct CableSocket { http: Arc<SignedPeer>, journal: Arc<watch::Sender<Journal>>, ordinal: usize, wire: mpsc::Sender<Wire>, withheld: Arc<Mutex<Option<String>>>, unconfirmed: Arc<Mutex<Option<Value>>>, held: HeldSend, handshake: Arc<Handshake>, silent: AtomicBool, cancelled: Notify, c2s: Mutex<[u8; 32]> }

impl CableSocket {
    fn queue(&self, item: Wire) { queue(&self.journal, &self.wire, item); }

    fn raw(&self, entry: Entry) { if self.handshake.recorded.load(Ordering::SeqCst) { record(&self.journal, entry); } }

    /// Opens the sealed hello, derives both directions and answers the ready frame.
    fn ready(&self, hello: &str) {
        let hello = self.http.peer.lock().unwrap().open(hello);
        let field = |name: &str| hello[name].as_str().unwrap().to_owned();
        let client = <[u8; 32]>::try_from(decoded(&field("clientKey"))).unwrap();
        let shared = StaticSecret::from(PRIVATE_KEY).diffie_hellman(&PublicKey::from(client));
        let material = [shared.as_bytes().to_vec(), decoded(&field("responseKey"))].concat();
        let hkdf = Hkdf::<Sha256>::new(Some(&CHALLENGE), &material);
        let derive = |direction: &str| {
            let info = ["test", direction, &field("kid"), "https://peer.test", "/cable"].join("\0");
            let mut key = [0_u8; 32];
            hkdf.expand(info.as_bytes(), &mut key).unwrap();
            key
        };
        *self.c2s.lock().unwrap() = derive("c2s");
        self.queue(Wire::Key(derive("s2c")));
        let digest: String = Sha256::digest(CHALLENGE).iter().map(|byte| format!("{byte:02x}")).collect();
        self.queue(Wire::Frame(json!({"t":"ready","connectionId":"00000000-0000-4000-8000-000000000000","challengeDigest":digest})));
    }

    fn unsealed(&self, token: &str) -> Value {
        let parts: Vec<&str> = token.split('.').collect();
        let key = *self.c2s.lock().unwrap();
        let sealed = [decoded(parts[3]), decoded(parts[4])].concat();
        let plain = Aes256Gcm::new_from_slice(&key).unwrap().decrypt(Nonce::from_slice(&decoded(parts[2])), Payload { msg: &sealed, aad: parts[0].as_bytes() }).unwrap();
        serde_json::from_slice(&plain).unwrap()
    }

    /// Takes one client frame and gives the result of its send. A held subscribe reaches the server only when the test
    /// releases its send; a cancel ends it with false.
    async fn take(&self, token: &str) -> bool {
        let frame = self.unsealed(token);
        let held = self.held.lock().unwrap().take_if(|(document, _)| frame["t"] == "subscribe" && frame["query"] == document.as_str());
        if let Some((_, released)) = held {
            self.silent.store(true, Ordering::SeqCst);
            record(&self.journal, Entry::Held(self.ordinal, frame.clone()));
            let mut pending = Pending { journal: self.journal.clone(), ordinal: self.ordinal, returned: false };
            let released = tokio::select! {
                released = released => released,
                () = self.cancelled.notified() => {
                    pending.returned = true;
                    record(&self.journal, Entry::Refused(self.ordinal));
                    return false;
                }
            };
            // A dropped sender is no release: the order its holder wanted is lost.
            if released.is_err() {
                self.journal.send_modify(|journal| journal.dropped = true);
                std::future::pending::<()>().await;
            }
            pending.returned = true;
            self.silent.store(false, Ordering::SeqCst);
        }
        self.accept(frame);
        true
    }

    /// Journals one client frame and acknowledges a subscription under the id the client chose, unless it is withheld.
    fn accept(&self, frame: Value) {
        // Queued before the journal shows the subscribe: whoever saw it pushes behind the acknowledgement.
        if frame["t"] == "subscribe" {
            if self.withheld.lock().unwrap().take_if(|document| frame["query"] == document.as_str()).is_some() {
                *self.unconfirmed.lock().unwrap() = Some(frame["id"].clone());
            } else {
                self.queue(Wire::Frame(json!({"t":"subscribed","id":frame["id"]})));
            }
        }
        record(&self.journal, Entry::Sent(self.ordinal, frame));
    }
}

#[async_trait::async_trait]
impl PlatformSocket for CableSocket {
    async fn send(&self, text: String) -> bool {
        let command: Value = serde_json::from_str(&text).unwrap();
        if command["command"] == "subscribe" {
            self.raw(Entry::Channel(self.ordinal));
            let end = self.handshake.end.lock().unwrap().take();
            match end {
                Some((code, reason)) => self.queue(Wire::Terminal(self.ordinal, code, reason)),
                None => self.queue(Wire::Confirm(command["identifier"].clone())),
            }
            return true;
        }
        let data: Value = serde_json::from_str(command["data"].as_str().unwrap()).unwrap();
        if data["action"] == "frame" { return self.take(data["frame"].as_str().unwrap()).await; }
        let refused = self.handshake.refused_hello.lock().unwrap().take_if(|_| data["action"] == "hello" && data["hello"].as_str().is_some_and(|hello| !hello.is_empty()));
        if let Some((code, reason)) = refused {
            let (returned, callback) = oneshot::channel();
            self.queue(Wire::TerminalThen(self.ordinal, code, reason, returned));
            match callback.await {
                Ok(()) => record(&self.journal, Entry::Rejected(self.ordinal)),
                Err(_) => self.journal.send_modify(|journal| journal.dropped = true),
            }
            return false;
        }
        self.raw(Entry::Hello(self.ordinal)); // Before the hello is opened, so a bad one is seen too.
        self.ready(data["hello"].as_str().unwrap());
        true
    }

    fn close(&self, code: u16, _: String) {
        record(&self.journal, Entry::Closed(self.ordinal, code));
        // The native terminal, so a close needs no drain timer. None on a blocked socket: its close cannot go out.
        if !self.silent.load(Ordering::SeqCst) { self.queue(Wire::Ended(code)); }
    }

    fn cancel(&self) {
        record(&self.journal, Entry::Cancelled(self.ordinal));
        self.queue(Wire::Cancel);
        self.cancelled.notify_one(); // Kept as a permit when no send waits yet.
    }
}

#[async_trait::async_trait]
impl Transport for CableTransport {
    fn app_headers(&self) -> HashMap<String, String> { self.http.app_headers() }
    fn rotate_connections(&self) {}
    async fn send(&self, request: HttpRequest) -> RawOutcome { self.http.send(request).await }
    async fn open_cable(&self, _: String, _: HashMap<String, String>, _: u64, events: Arc<dyn CableEvents>) -> CableOutcome {
        let (wire, queued) = mpsc::channel(WIRE_LIMIT);
        let ordinal = {
            let mut wires = self.wires.lock().unwrap();
            let ordinal = wires.len();
            if ordinal < SOCKET_LIMIT { wires.push(wire.clone()); }
            ordinal
        };
        if ordinal >= SOCKET_LIMIT {
            self.journal.send_modify(|journal| journal.dropped = true);
            return CableOutcome::Failed { failure: RawFailure::deadline(), handshake_status: None };
        }
        record(&self.journal, Entry::Opened(ordinal));
        self.runtime.spawn(deliver(queued, events, self.journal.clone()));
        let public = PublicKey::from(&StaticSecret::from(PRIVATE_KEY));
        let challenge = json!({"type":"challenge","v":1,"kid":self.pin,"challenge":URL_SAFE_NO_PAD.encode(CHALLENGE),"x25519":URL_SAFE_NO_PAD.encode(public.as_bytes()),"limits":{"maxFrameBytes":32768,"maxSubscriptions":32}});
        let socket = CableSocket { http: self.http.clone(), journal: self.journal.clone(), ordinal, wire, withheld: self.withheld.clone(), unconfirmed: self.unconfirmed.clone(), held: self.held.clone(), handshake: self.handshake.clone(), silent: Default::default(), cancelled: Default::default(), c2s: Default::default() };
        match self.early_end.lock().unwrap().take() {
            Some((code, reason)) => socket.queue(Wire::Terminal(ordinal, code, reason)),
            None => socket.queue(Wire::Challenge(challenge)),
        }
        CableOutcome::Open { connection: Arc::new(socket) }
    }
    async fn put(&self, target: PutTarget, file: PutFile, identity: TransferIdentity, progress: Arc<ByteProgress>) -> RawOutcome { self.http.put(target, file, identity, progress).await }
}
