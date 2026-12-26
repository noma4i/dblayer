//! Sealed transport of a signed `nodes` read. It records each answered document without key material.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::{oneshot, Notify};

use super::numbered_peer::{seal, Peer};
use crate::ffi::{ByteProgress, CableEvents, CableOutcome, CredentialStore, DbError, HttpRequest, PutFile, PutTarget, RawFailure, RawOutcome, Transport};
use crate::server_contract::{refusal, Contract};
use crate::transport::TransferIdentity;

/// One `nodes` request the contract admitted, with the verified document its hash stands for. `answered` is the length of the answered vector, absent when the answer has no data. `moved` holds the answered positions whose ID differs from the sent one or that were never sent.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Exchange { pub line: String, pub signed: bool, pub operation: Value, pub document: Value, pub variables: Value, pub generation: i64, pub answered: Option<usize>, pub moved: Vec<usize> }

/// Signals of one held reply: the admission to report and the release to await.
type Hold = (oneshot::Sender<()>, oneshot::Receiver<()>);

pub(super) struct SignedPeer { pub peer: Mutex<Peer>, pub generation: AtomicI64, pub exchanges: Mutex<Vec<Exchange>>, pub faults: Mutex<Vec<Value>>, credential: Mutex<Value>, pub retired: Mutex<Vec<(Value, Contract<String>)>>, issued: Mutex<HashMap<String, Value>>, held: Mutex<Option<Hold>>, pub handoffs: Mutex<Vec<&'static str>>, pub answers: Mutex<Vec<Value>>, pub attempts: AtomicUsize, pub attempted: Notify, pub sent: Mutex<Vec<Value>> }

impl SignedPeer {
    pub(super) fn new(peer: Peer) -> Self {
        Self { peer: Mutex::new(peer), generation: AtomicI64::new(1), exchanges: Default::default(), faults: Default::default(), credential: Default::default(), retired: Default::default(), issued: Default::default(), held: Default::default(), handoffs: Default::default(), answers: Default::default(), attempts: Default::default(), attempted: Default::default(), sent: Default::default() }
    }

    /// Counts a call at a public transport entry, before anything reads it. No payload is kept.
    fn attempt(&self) { self.attempts.fetch_add(1, Ordering::SeqCst); self.attempted.notify_one(); }

    /// Holds the reply of the next admitted `nodes` exchange. The first signal follows its admission; the reply leaves on the second.
    pub(super) fn hold_next_reply(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let ((admitted, admission), (release, released)) = (oneshot::channel(), oneshot::channel());
        *self.held.lock().unwrap() = Some((admitted, released));
        (admission, release)
    }

    /// A setup fault is kept as evidence and answered with a final error, so nothing retries or panics.
    fn fault(&self, plain: &Value) -> RawOutcome { RawOutcome::response(200, seal(plain, self.refuse(plain))) }

    fn refuse(&self, plain: &Value) -> Value {
        self.faults.lock().unwrap().push(plain["body"]["variables"].clone());
        refusal("setup: unexpected request")
    }

    /// Whether a sign-in or a read has the shape of the wire and may reach a history. Both carry a credential, a request id of
    /// that credential alone and a `sequence` member: 1 for a sign-in with a credential not yet replaced, null for a read of the active one.
    fn may_enter(&self, plain: &Value) -> bool {
        let credential = &plain["credential"];
        let filled = |value: &Value| value.as_str().is_some_and(|text| !text.is_empty());
        if !filled(credential) || !filled(&plain["requestId"]) { return false; }
        if self.issued.lock().unwrap().get(plain["requestId"].as_str().unwrap_or_default()).is_some_and(|owner| owner != credential) { return false; }
        if plain["path"] == "/sign-in" {
            plain["sequence"].as_u64() == Some(1) && !self.retired.lock().unwrap().iter().any(|(old, _)| old == credential)
        } else if plain["body"]["operationName"] == "CreateDraft" {
            // The one mutation: a numbered request of the active credential. The contract judges the number.
            plain["sequence"].as_u64().is_some() && *self.credential.lock().unwrap() == *credential
        } else {
            plain.get("sequence") == Some(&Value::Null) && *self.credential.lock().unwrap() == *credential
        }
    }

    fn issue(&self, plain: &Value) { self.issued.lock().unwrap().insert(plain["requestId"].as_str().unwrap_or_default().to_string(), plain["credential"].clone()); }

    /// Each staged credential is one login with its own cursor and replay history. Another credential is admitted against a fresh
    /// history, which replaces the active login only when that admission succeeds.
    fn sign_in(&self, peer: &mut Peer, plain: &Value) -> RawOutcome {
        let active = self.credential.lock().unwrap().clone();
        let kept = (!active.is_null() && active != plain["credential"]).then(|| std::mem::replace(&mut peer.contract, Contract::new()));
        let mut admitted = false;
        let answer = peer.exchange(plain, |_| {
            admitted = true;
            *self.credential.lock().unwrap() = plain["credential"].clone();
            self.issue(plain);
            json!({"data":{"effect":1}})
        });
        match kept {
            Some(replaced) if admitted => self.retired.lock().unwrap().push((active, replaced)),
            Some(unchanged) => peer.contract = unchanged,
            None => {}
        }
        answer.map_or_else(|| self.fault(plain), |answer| RawOutcome::response(200, answer))
    }
}

#[async_trait::async_trait]
impl Transport for SignedPeer {
    fn app_headers(&self) -> HashMap<String, String> { HashMap::new() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: HttpRequest) -> RawOutcome {
        self.attempt();
        let mut hold = None;
        let outcome = self.answer(request, &mut hold);
        if let Some((admitted, released)) = hold {
            let _ = admitted.send(());
            let _ = released.await;
        }
        outcome
    }

    async fn open_cable(&self, _: String, _: HashMap<String, String>, _: u64, _: Arc<dyn CableEvents>) -> CableOutcome { self.attempt(); CableOutcome::Failed { failure: RawFailure::deadline(), handshake_status: None } }
    async fn put(&self, _: PutTarget, _: PutFile, _: TransferIdentity, _: Arc<ByteProgress>) -> RawOutcome { self.attempt(); RawOutcome::Failed { failure: RawFailure::deadline() } }
}

impl SignedPeer {
    /// Answers one request with every peer lock released on return. `hold` is filled only when this request is the one admitted.
    fn answer(&self, request: HttpRequest, hold: &mut Option<Hold>) -> RawOutcome {
        let mut peer = self.peer.lock().unwrap();
        let plain = peer.open(&request.body);
        // Every opened request, before any check or admission. It holds keys: compare it, never format it.
        self.sent.lock().unwrap().push(plain.clone());
        if plain["path"] != "/sign-in" && plain["path"] != "/graphql" { return RawOutcome::Failed { failure: RawFailure::deadline() }; }
        if !self.may_enter(&plain) { return self.fault(&plain); }
        if plain["path"] == "/sign-in" { return self.sign_in(&mut peer, &plain); }
        self.issue(&plain);
        let body = &plain["body"];
        // Every GraphQL attempt the transport hands over, also one the contract answers without admitting it.
        self.handoffs.lock().unwrap().push(if body["query"].is_null() { "hash" } else { "document" });
        let (query, persisted) = (&body["query"], body.pointer("/extensions/persistedQuery"));
        let hash = persisted.and_then(|persisted| persisted["sha256Hash"].as_str());
        // Malformed: a query that is no text, a persisted extension without a hash, or neither a document nor a hash.
        let malformed = !(query.is_null() || query.is_string()) || (persisted.is_some() && hash.is_none()) || (query.is_null() && hash.is_none());
        if malformed { return self.fault(&plain); }
        if let (Some(query), Some(hash)) = (query.as_str(), hash) {
            let digest: String = Sha256::digest(query.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect();
            if digest != hash { return self.fault(&plain); }
        }
        // Only an admitted new request reads the current script and publishes facts; a replay keeps its stored answer.
        let answer = peer.exchange(&plain, |contract| {
            if let (Some(query), Some(hash)) = (query.as_str(), hash) { contract.register_document(hash, query); }
            let document = query.as_str().or_else(|| hash.and_then(|hash| contract.document(hash)));
            let generation = self.generation.load(Ordering::SeqCst);
            if body["operationName"] == "CreateDraft" {
                let signed = plain["credential"].is_string() && plain["credential"] == *self.credential.lock().unwrap();
                self.exchanges.lock().unwrap().push(Exchange { line: format!("{} {}", request.method, request.url), signed, operation: body["operationName"].clone(), document: json!(document), variables: body["variables"].clone(), generation, answered: None, moved: Vec::new() });
                return json!({"data":{"createDraft":{"__typename":"Draft","id":"9","text":"stamped"}}});
            }
            // A single `node` read. Generation 12 answers null without errors and declares no absence.
            if body["operationName"] == "NoteNode" {
                let id = &body["variables"]["id"];
                let note = json!({"__typename":"Note","id":id,"text":format!("{}-{generation}", id.as_str().unwrap_or_default()),"rank":generation});
                let signed = plain["credential"].is_string() && plain["credential"] == *self.credential.lock().unwrap();
                self.exchanges.lock().unwrap().push(Exchange { line: format!("{} {}", request.method, request.url), signed, operation: body["operationName"].clone(), document: json!(document), variables: body["variables"].clone(), generation, answered: None, moved: Vec::new() });
                // Generation 13 answers null with one exact NOT_FOUND on the root, still without a declaration.
                let mut reply = json!({"data":{"node": if matches!(generation, 12 | 13) { Value::Null } else { note }}});
                if generation == 13 { reply["errors"] = json!([{"message":"node not found","path":["node"],"extensions":{"code":"NOT_FOUND"}}]); }
                self.answers.lock().unwrap().push(reply.clone());
                return reply;
            }
            let wanted = if generation == 2 || generation == 3 { 4 } else { 3 };
            // Generations 7, 8 and 20 answer whatever vector the reuse rule actually leaves for the wire.
            let admitted = |ids: &Vec<Value>| (matches!(generation, 7 | 8 | 20) || ids.len() == wanted) && ids.iter().all(Value::is_string);
            let Some(ids) = body["variables"]["ids"].as_array().filter(|ids| admitted(ids)) else {
                return self.refuse(&plain);
            };
            let mut nodes: Vec<Value> = ids.iter().map(|id| json!({"__typename":"Note","id":id,"text":format!("{}-{generation}", id.as_str().unwrap_or_default()),"rank":generation})).collect();
            // Generation 2 is the malformed one: two whole objects trade places inside a valid prefix and suffix.
            if generation == 2 { nodes.swap(1, 2); }
            // Generation 4: the resolver of the non-null `text` of note 2 fails, which nulls that nullable list member.
            // Generation 12 nulls the same member and reports no error and declares no absence.
            let failed = ids.iter().position(|id| matches!(generation, 4 | 12) && *id == "2");
            if let Some(at) = failed { nodes[at] = Value::Null; }
            // Generation 9 is one position short: a valid prefix, and no entry at all for the last sent ID.
            if generation == 9 { nodes.pop(); }
            // Generation 11 is one position long: every sent ID in place, then note 4, which this vector did not ask for.
            if generation == 11 { nodes.push(json!({"__typename":"Note","id":"4","text":"4-11","rank":generation})); }
            // Generation 14 is one position long by a null alone: every sent ID in place, then a null without an error.
            if generation == 14 { nodes.push(Value::Null); }
            // The refusals of generations 6 and 20 below carry no data, so they answer no vector.
            let answered = (!matches!(generation, 6 | 20)).then_some(nodes.len());
            let moved = (0..nodes.len()).filter(|at| ids.get(*at) != Some(&nodes[*at]["id"])).collect();
            let signed = plain["credential"].is_string() && plain["credential"] == *self.credential.lock().unwrap();
            self.exchanges.lock().unwrap().push(Exchange { line: format!("{} {}", request.method, request.url), signed, operation: body["operationName"].clone(), document: json!(document), variables: body["variables"].clone(), generation, answered, moved });
            *hold = self.held.lock().unwrap().take();
            let reply = match failed {
                // Generation 6 refuses the whole exchange: one pathless error without extensions and no data.
                _ if generation == 6 => json!({"errors":[{"message":"node lookup refused"}]}),
                // Generation 20 refuses the credential of the exchange with the documented code (docs/server-sync.md).
                _ if generation == 20 => json!({"errors":[{"message":"authentication refused","extensions":{"code":"UNAUTHENTICATED"}}]}),
                Some(at) if generation == 4 => json!({"data":{"nodes":nodes},"errors":[{"message":"text resolver failed","path":["nodes",at,"text"]}]}),
                _ => json!({"data":{"nodes":nodes}}),
            };
            // The body as handed to the seal, so a test reads what was answered.
            self.answers.lock().unwrap().push(reply.clone());
            reply
        });
        answer.map_or_else(|| self.fault(&plain), |answer| RawOutcome::response(200, answer))
    }
}

/// Loses every `CreateDraft` before the peer, which opens it without admitting it; everything else reaches the peer.
/// `sends` counts every call on entry, `mutations` the lost creates. The first `held` creates report themselves and fail
/// when the test lets them; later ones fail at once and signal `excess`. `active` counts the held calls not yet returned.
/// The first request identity and the first opened create are kept for comparison. Both hold secrets: never format them.
/// `stamps` keeps one `Stamp` per create, in the order of their numbers. The create numbered by `refuse_time` is
/// answered with the time refusal of the wire instead of being lost.
pub(super) struct LostCreates { peer: Arc<SignedPeer>, held: usize, lost: tokio::sync::mpsc::Sender<oneshot::Sender<()>>, first: Mutex<Option<([Value; 3], bool)>>, original: Mutex<Option<(Value, String)>>, refusal: Mutex<Option<(usize, i64)>>, pub stamps: Mutex<Vec<Stamp>>, pub sends: AtomicUsize, pub mutations: AtomicUsize, pub active: AtomicUsize, pub excess: Notify }

/// Request line, audience, issue time and the names of the logical fields that differ from the first create. No secret.
pub(super) type Stamp = (String, Value, Value, Vec<&'static str>);

impl LostCreates {
    /// The receiver yields one signal per held call, in the order of their entry.
    pub(super) fn new(peer: Arc<SignedPeer>, held: usize) -> (Arc<Self>, tokio::sync::mpsc::Receiver<oneshot::Sender<()>>) {
        let (lost, entries) = tokio::sync::mpsc::channel(1);
        (Arc::new(Self { peer, held, lost, first: Default::default(), original: Default::default(), refusal: Default::default(), stamps: Default::default(), sends: Default::default(), mutations: Default::default(), active: Default::default(), excess: Default::default() }), entries)
    }

    /// Answers create number `call` with an empty HTTP 400 that carries `server_seconds` as `X-Server-Time`.
    pub(super) fn refuse_time(&self, call: usize, server_seconds: i64) { *self.refusal.lock().unwrap() = Some((call, server_seconds)); }

    /// Whether every create so far carried the filled request id, sequence and credential of the first one.
    pub(super) fn one_identity(&self) -> bool { self.first.lock().unwrap().as_ref().is_some_and(|(_, unchanged)| *unchanged) }

    fn compare(&self, plain: &Value) {
        let identity = [&plain["requestId"], &plain["sequence"], &plain["credential"]].map(Value::clone);
        let text = |value: &Value| value.as_str().is_some_and(|text| !text.is_empty());
        let filled = text(&identity[0]) && identity[1].as_u64().is_some() && text(&identity[2]);
        let mut first = self.first.lock().unwrap();
        match first.as_mut() {
            Some((original, unchanged)) => *unchanged &= *original == identity,
            None => *first = Some((identity, filled)),
        }
    }

    /// Numbers one create and records its stamp under one lock, so the stamp at `n - 1` belongs to call `n`.
    fn stamp(&self, line: String, plain: &Value, text: &[u8]) -> usize {
        // The body as sent, for its member order; top-level order is free. The first such key is the top-level one: the other
        // top-level values are no objects and a quote inside a string is escaped. The parser finds where the value ends.
        let body = std::str::from_utf8(text).unwrap_or_default().split_once("\"body\":").map_or_else(String::new, |(_, rest)| {
            let mut values = serde_json::Deserializer::from_str(rest).into_iter::<Value>();
            let _ = values.next();
            rest[..values.byte_offset()].to_owned()
        });
        let mut stamps = self.stamps.lock().unwrap();
        let mut original = self.original.lock().unwrap();
        let (original, sent) = original.get_or_insert_with(|| (plain.clone(), body.clone()));
        // Every member of the plain request except the issue time. The method is also POST on every call.
        let mut changed: Vec<&'static str> = ["method", "path", "audience", "kid", "requestId", "sequence", "credential", "responseKey", "body"].into_iter()
            .filter(|field| original[*field] != plain[*field] || (*field == "method" && plain[*field] != "POST")).collect();
        if *sent != body { changed.push("body order or encoding"); }
        stamps.push((line, plain["audience"].clone(), plain["issuedAt"].clone(), changed));
        self.mutations.fetch_add(1, Ordering::SeqCst) + 1
    }
}

#[async_trait::async_trait]
impl Transport for LostCreates {
    fn app_headers(&self) -> HashMap<String, String> { self.peer.app_headers() }
    fn rotate_connections(&self) {}
    async fn send(&self, request: HttpRequest) -> RawOutcome {
        self.sends.fetch_add(1, Ordering::SeqCst);
        let text = self.peer.peer.lock().unwrap().open_bytes(&request.body);
        let plain: Value = serde_json::from_slice(&text).unwrap();
        if plain["body"]["operationName"] != "CreateDraft" { return self.peer.send(request).await; }
        self.compare(&plain);
        let call = self.stamp(format!("{} {}", request.method, request.url), &plain, &text);
        if call > self.held {
            self.excess.notify_one();
        } else {
            self.active.fetch_add(1, Ordering::SeqCst);
            let (proceed, proceeded) = oneshot::channel();
            let _ = self.lost.send(proceed).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), proceeded).await;
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
        let refusal = *self.refusal.lock().unwrap();
        match refusal {
            Some((refused, seconds)) if refused == call => RawOutcome::Response { status: 400, etag: None, body: String::new(), server_time: Some(seconds.to_string()) },
            _ => RawOutcome::Failed { failure: RawFailure::deadline() },
        }
    }
    async fn open_cable(&self, url: String, headers: HashMap<String, String>, timeout: u64, events: Arc<dyn CableEvents>) -> CableOutcome { self.peer.open_cable(url, headers, timeout, events).await }
    async fn put(&self, target: PutTarget, file: PutFile, identity: TransferIdentity, progress: Arc<ByteProgress>) -> RawOutcome { self.peer.put(target, file, identity, progress).await }
}

/// The second field counts `set` and `clear` calls, also those that leave the store as it was.
#[derive(Default)]
pub(super) struct Vault(Mutex<Option<String>>, pub AtomicUsize);

impl CredentialStore for Vault {
    fn get(&self) -> Result<Option<String>, DbError> { Ok(self.0.lock().unwrap().clone()) }
    fn set(&self, credential: String) -> Result<(), DbError> { self.1.fetch_add(1, Ordering::SeqCst); *self.0.lock().unwrap() = Some(credential); Ok(()) }
    fn clear(&self) -> Result<(), DbError> { self.1.fetch_add(1, Ordering::SeqCst); *self.0.lock().unwrap() = None; Ok(()) }
}

/// A vault whose reads fail until `unlock`. The receiver of `unlock` fires at the first read the vault then answers.
pub(super) struct LockedPort { vault: Arc<Vault>, open: AtomicBool, pub failed: AtomicUsize, answered: Mutex<Option<oneshot::Sender<()>>>, held: Mutex<Option<(oneshot::Sender<()>, mpsc::Receiver<bool>)>>, pub reads: AtomicUsize, pub expired: AtomicBool }

impl LockedPort {
    pub(super) fn new(vault: Arc<Vault>) -> Self { Self { vault, open: Default::default(), failed: Default::default(), answered: Default::default(), held: Default::default(), reads: Default::default(), expired: Default::default() } }

    /// Holds the next read of the locked store. The receiver fires at its entry. `true` on the sender answers it from the vault and unlocks the store; `false` or a drop fails it. `expired` records a wait nothing ended.
    pub(super) fn hold_next_read(&self) -> (oneshot::Receiver<()>, mpsc::Sender<bool>) {
        let ((entered, entry), (release, released)) = (oneshot::channel(), mpsc::channel());
        *self.held.lock().unwrap() = Some((entered, released));
        (entry, release)
    }

    pub(super) fn unlock(&self) -> oneshot::Receiver<()> {
        let (answered, answer) = oneshot::channel();
        *self.answered.lock().unwrap() = Some(answered);
        self.open.store(true, Ordering::SeqCst);
        answer
    }
}

impl CredentialStore for LockedPort {
    fn get(&self) -> Result<Option<String>, DbError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if !self.open.load(Ordering::SeqCst) {
            let held = self.held.lock().unwrap().take();
            if let Some((entered, released)) = held {
                let _ = entered.send(());
                let verdict = released.recv_timeout(Duration::from_secs(5));
                if verdict == Err(mpsc::RecvTimeoutError::Timeout) { self.expired.store(true, Ordering::SeqCst); }
                if verdict == Ok(true) {
                    self.open.store(true, Ordering::SeqCst);
                    return self.vault.get();
                }
            }
            self.failed.fetch_add(1, Ordering::SeqCst);
            return Err(DbError::Storage { detail: "the store is unavailable".into() });
        }
        let read = self.vault.get();
        if let Some(answered) = self.answered.lock().unwrap().take() { let _ = answered.send(()); }
        read
    }
    fn set(&self, credential: String) -> Result<(), DbError> { self.vault.set(credential) }
    fn clear(&self) -> Result<(), DbError> { self.vault.clear() }
}
