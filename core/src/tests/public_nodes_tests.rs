use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

use super::cable_peer::{CableTransport, Entry};
use super::numbered_peer::Peer;
use super::reactive_end_tests::{apply, bounded, contents as row_contents};
use super::signed_nodes_peer::{Exchange, LockedPort, LostCreates, SignedPeer, Vault};
use crate::ffi::{ConfigCode, CredentialStore, DbError, EncryptedConfig, EncryptedEndpoints, EncryptedOperationClass, EncryptedSessionOperation, TestClock, WireRow};
use crate::ffi::{ByteProgress, CableEvents, CableOutcome, Cell, Config, Database, HttpRequest, OpenDatabase, OpenOptions, OpenPorts, OperationDefinition, PutFile, PutTarget, RawFailure, RawOutcome, SessionStanding, Transport};
use crate::ffi::{EndCause, OperationInfo, QueryOrder, QuerySpec, ReadClaim, ReadFetch, ReadRequest, ReadStream, ReadValue, RowEdit, WireOperationReceipt};
use crate::owners::read::feed::CableCloseInitiator;
use crate::schema::{ActionDeclaration, Coverage, FieldSpec, ModelSpec, NodeRead, RelationSpec, RemoteShape, RemoteSpec, RootShape, Storage};
use crate::test_wait::within;
use crate::transport::{SessionCode, TransferIdentity};
use crate::value::{ScalarKind, SortDirection};
use serde_json::{json, Value};

const DOCUMENT: &str = "query NoteNodes($ids: [ID!]!) { nodes(ids: $ids) { __typename ... on Note { id text rank } } }";
const SINGLE_DOCUMENT: &str = "query NoteNode($id: ID!) { node(id: $id) { __typename ... on Note { id text rank } } }";
const ENDPOINT: &str = "https://graphql.test/graphql";
const CREDENTIAL_HEADERS: [&str; 3] = ["authorization", "proxy-authorization", "cookie"];

#[derive(Default)]
struct Notes { requests: Mutex<Vec<HttpRequest>>, unexpected: AtomicUsize }

#[async_trait::async_trait]
impl Transport for Notes {
    fn app_headers(&self) -> HashMap<String, String> { HashMap::new() }
    fn rotate_connections(&self) {}

    async fn send(&self, request: HttpRequest) -> RawOutcome {
        self.requests.lock().unwrap().push(request.clone());
        let refused = RawOutcome::Failed { failure: RawFailure::deadline() };
        if request.url != ENDPOINT { return refused; }
        let Ok(body) = serde_json::from_str::<Value>(&request.body) else { return refused };
        let Some(ids) = body["variables"]["ids"].as_array() else { return refused };
        let nodes = ids.iter().map(|id| match id.as_str() {
            Some("1") => Some(json!({"__typename":"Note","id":"1","text":"alpha","rank":10})),
            Some("2") => Some(json!({"__typename":"Note","id":"2","text":"beta","rank":20})),
            _ => None,
        }).collect::<Option<Vec<_>>>();
        match nodes {
            Some(nodes) => RawOutcome::response(200, json!({"data":{"nodes":nodes}}).to_string()),
            None => refused,
        }
    }

    async fn open_cable(&self, _: String, _: HashMap<String, String>, _: u64, _: Arc<dyn CableEvents>) -> CableOutcome {
        self.unexpected.fetch_add(1, Ordering::SeqCst);
        CableOutcome::Failed { failure: RawFailure::deadline(), handshake_status: None }
    }

    async fn put(&self, _: PutTarget, _: PutFile, _: TransferIdentity, _: Arc<ByteProgress>) -> RawOutcome {
        self.unexpected.fetch_add(1, Ordering::SeqCst);
        RawOutcome::Failed { failure: RawFailure::deadline() }
    }
}

fn schema() -> String {
    let mut model = ModelSpec::new("Note", vec![
        FieldSpec::scalar("id", ScalarKind::Id),
        FieldSpec::scalar("text", ScalarKind::Str),
        FieldSpec::scalar("rank", ScalarKind::Int),
    ]);
    model.storage = Storage::Disk;
    let mut relation = RelationSpec::global("byIds");
    relation.node = Some(NodeRead::Many);
    relation.remote = Some(RemoteSpec {
        operation: "NoteNodes".into(),
        shape: RemoteShape::List { coverage: Coverage::Complete },
        stale_time: "1.hour".into(),
        empty_stale_time: None,
        selects_page_info: false,
        page_size: None,
        variables: BTreeMap::new(),
        root: None,
        total_from: None,
    });
    model.relations.push(relation);
    // The single node read declares no deletion authority.
    let mut single = RelationSpec::global("byId");
    single.node = Some(NodeRead::One);
    single.is_global = false;
    single.text_params = vec!["nodeId".into()];
    single.remote = Some(serde_json::from_value(json!({"operation":"NoteNode","shape":{"type":"single"},"stale_time":"1.hour","empty_stale_time":null,"selects_page_info":false,"page_size":null,"root":null,"variables":{"id":{"from":"param","name":"nodeId"}}})).unwrap());
    model.relations.push(single);
    json!({"models":[model],"operations":[]}).to_string()
}

/// Every operation the shared schema names, for each open of it.
fn operations() -> OpenOptions {
    OpenOptions { operations: [("NoteNodes", DOCUMENT), ("NoteNode", SINGLE_DOCUMENT)].map(|(name, document)| OperationDefinition { name: name.into(), document: document.into() }).to_vec() }
}

async fn open(owner: &OpenDatabase, path: String, http: Arc<Notes>) -> Arc<Database> {
    let options = operations();
    let ports = OpenPorts { endpoint: Some(ENDPOINT.into()), transport: Some(http), ..Default::default() };
    owner.open(Config { path: Some(path) }, schema(), options, ports, None).await.expect("database open refused")
}

type Note = (String, Vec<Cell>);

fn note(id: &str, generation: i64) -> Note {
    (id.into(), vec![Cell::Text { value: format!("{id}-{generation}") }, Cell::Int { value: generation }])
}

fn notes(rows: Vec<WireRow>) -> Vec<Note> { rows.into_iter().map(|row| (row.id, row.cells)).collect() }

/// The stored rows of ids 1..4, each with its revision.
async fn stored_notes(database: &Database) -> Vec<Option<(i64, Note)>> {
    let mut rows = Vec::new();
    for id in ["1", "2", "3", "4"] {
        let row = database.read_row(database.session_epoch(), "Note".into(), id.into()).await.expect("stored read refused");
        rows.push(row.map(|row| (row.revision, (row.id, row.cells))));
    }
    rows
}

/// V806: a claimed and once pulled account list is released and pulled twice while an account reset is held in the
/// credential clear, after a sibling list gave `SessionEnded`. It gives `SessionEnded` and then nothing.
/// Observed red: `Closed` twice, a wrong first cause and, apart from it, no exhaustion. No internal mechanism is inferred.
/// Limits: the sibling is a shared witness for its own list only, so a late cleanup per list can escape; a release that is
/// ignored or computes its cause from the current epoch can pass. No atomicity of the reset and the release is claimed.
/// V805 covers the release ahead of the reset and the release behind a completed reset.
/// Not covered: a pull of the released reader first made behind the reset, and a release queued behind an unfinished call.
#[tokio::test(flavor = "multi_thread")]
async fn account_list_reader_released_while_reset_holds_the_clear_keeps_session_ended() {
    let keys = Peer::new();
    within(async {
        let credentials = Arc::new(HeldClear::default());
        let (http, database, _clock, _directory) = signed_database_with(keys, credentials.clone()).await;
        let old = database.session_epoch();
        let (witness, witness_reader) = note_list(&database, old).await;
        let (retained, reader) = note_list(&database, old).await;
        for (stream, claimed) in [(&witness, witness_reader), (&retained, reader)] {
            let initial = bounded("initial value", stream.pull(claimed)).await;
            assert!(matches!(&initial, Ok(Some(ReadValue::Snapshot { state, .. })) if state.error.is_none()), "setup: an old account list gave {initial:?}");
        }

        let (entered, entry) = tokio::sync::oneshot::channel();
        // Dropping `release`, also by a failed assertion, lets the held clear return.
        let (release, released) = std::sync::mpsc::channel();
        *credentials.armed.lock().unwrap() = Some((entered, released));
        let resetting = database.clone();
        let reset = tokio::spawn(async move { resetting.session_reset().await });
        tokio::time::timeout(Duration::from_secs(1), entry).await.expect("setup: reset did not reach clear").expect("setup: clear signal lost");
        let ended = Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded }));
        assert_eq!(bounded("witness end", witness.pull(witness_reader)).await, ended, "setup: the older list did not end while clear was held");

        retained.release_reader(reader);
        let held_at_release = !reset.is_finished();
        let first = bounded("first retained pull", retained.pull(reader)).await;
        let second = bounded("second retained pull", retained.pull(reader)).await;
        let held_behind_pulls = !reset.is_finished();
        drop(release);
        tokio::time::timeout(Duration::from_secs(1), reset).await.expect("setup: reset did not finish").unwrap().expect("setup: reset refused");
        database.close_database().await.unwrap();

        assert!(!credentials.expired.load(Ordering::SeqCst), "setup: clear left before its release");
        assert_eq!((held_at_release, held_behind_pulls), (true, true), "setup: (reset unfinished at the release, behind both pulls)");
        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert_eq!((first, second), (ended, Ok(None)), "(first, second pull) of the list released while clear was held");
    }).await;
}

fn contents(rows: &[Option<(i64, Note)>]) -> Vec<Option<Note>> { rows.iter().map(|row| row.as_ref().map(|(_, note)| note.clone())).collect() }

/// An online, signed-in database over the sealed peer. The directory keeps its file alive.
async fn signed_database(keys: (Peer, String, String)) -> (Arc<SignedPeer>, Arc<Database>, Arc<TestClock>, tempfile::TempDir) {
    signed_database_with(keys, Arc::new(Vault::default())).await
}

pub(super) fn signed_ports(http: Arc<SignedPeer>, server_key: String, pin: String, credentials: Arc<dyn CredentialStore>) -> OpenPorts {
    let session = EncryptedSessionOperation { path: "/sign-in".into(), class: EncryptedOperationClass::Login };
    let endpoints = EncryptedEndpoints { graphql: "/graphql".into(), cable: "/cable".into(), logout: "/logout".into(), bootstrap: "/bootstrap".into(), session_operations: [("signIn".into(), session)].into() };
    let encrypted = EncryptedConfig { origin: "https://peer.test".into(), server_key, pin, endpoints, protocol_label: "test".into(), cable_purpose: "test".into(), cable_channel: "test".into() };
    OpenPorts { encrypted: Some(encrypted), credentials: Some(credentials), executor: Some(http), ..Default::default() }
}

async fn signed_database_with((peer, server_key, pin): (Peer, String, String), credentials: Arc<dyn CredentialStore>) -> (Arc<SignedPeer>, Arc<Database>, Arc<TestClock>, tempfile::TempDir) {
    let http = Arc::new(SignedPeer::new(peer));
    let ports = signed_ports(http.clone(), server_key, pin, credentials);
    let options = operations();
    let directory = tempfile::tempdir().unwrap();
    let config = Config { path: Some(directory.path().join("signed.sqlite").to_str().unwrap().to_owned()) };
    let clock = TestClock::new(1_000);
    let database = OpenDatabase::new().open_with_clock(config, schema(), ports, clock.clone(), options, None).await.expect("database open refused");
    database.set_online(true).await.unwrap();
    database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("login refused");
    (http, database, clock, directory)
}

/// A signed `NoteNodes` exchange with the selected document, as the peer records it.
fn exchange(ids: &[&str], generation: i64, moved: &[usize]) -> Exchange { Exchange { line: "POST https://peer.test/graphql".into(), signed: true, operation: json!("NoteNodes"), document: json!(DOCUMENT), variables: json!({ "ids": ids }), generation, answered: (generation != 6).then_some(ids.len()), moved: moved.to_vec() } }

#[tokio::test(flavor = "multi_thread")]
async fn indexed_field_error_keeps_that_member_and_commits_its_neighbors() {
    nulled_member_keeps_its_row(4, Some("text")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unexplained_null_keeps_that_member_and_commits_its_neighbors() {
    nulled_member_keeps_its_row(12, None).await;
}

/// One member of a fresh answer of `generation` is null. Its row stays, both neighbors commit and a later answer repairs it.
/// `failed_field` names the field of the one indexed error of that answer; without it the answer has no `errors` member.
async fn nulled_member_keeps_its_row(generation: i64, failed_field: Option<&str>) {
    let keys = Peer::new();
    within(async {
        let (http, database, clock, _directory) = signed_database(keys).await;
        let ask = || database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), ["1", "2", "3"].map(String::from).to_vec());
        let all = |generation| ["1", "2", "3"].map(|id| note(id, generation)).to_vec();
        assert_eq!(notes(ask().await.expect("reference read refused")), all(1));
        let before = stored_notes(&database).await;
        assert_eq!(contents(&before), [Some(note("1", 1)), Some(note("2", 1)), Some(note("3", 1)), None]);
        clock.advance(1_001);
        http.generation.store(generation, Ordering::SeqCst);
        let partial = ask().await.map(notes);
        let held = stored_notes(&database).await;
        clock.advance(1_001);
        http.generation.store(5, Ordering::SeqCst);
        let recovered = ask().await.map(notes).map_err(|error| error.to_string());
        let updated = stored_notes(&database).await;
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected vector");
        assert_eq!(counts(&http), (3, vec!["hash", "document", "hash", "hash"]), "one send for each read after the document miss: the null member is not retried");
        let mut sent = http.exchanges.lock().unwrap().clone();
        let reply = http.answers.lock().unwrap()[1].clone();
        let at = sent[1].variables["ids"].as_array().unwrap().iter().position(|id| id == "2").expect("setup: ID 2 was not sent");
        let nulls = reply["data"]["nodes"].as_array().unwrap().iter().enumerate().filter_map(|(at, node)| node.is_null().then_some(at)).collect::<Vec<_>>();
        let error_paths = reply.get("errors").map(|errors| errors.as_array().unwrap().iter().map(|error| error["path"].clone()).collect::<Vec<_>>());
        assert_eq!((nulls, error_paths), (vec![at], failed_field.map(|field| vec![json!(["nodes", at, field])])), "setup: (null positions, error paths) of the answered body {reply}");
        let nulled = sent.iter().map(|sent| sent.moved.iter().map(|at| sent.variables["ids"][*at].clone()).collect::<Vec<_>>()).collect::<Vec<_>>();
        assert_eq!(nulled, [vec![], vec![json!("2")], vec![]]);
        sent.iter_mut().for_each(|sent| { sent.moved.clear(); sent.variables["ids"].as_array_mut().unwrap().sort_by(|left, right| left.as_str().cmp(&right.as_str())) });
        assert_eq!(sent, [1, generation, 5].map(|generation| exchange(&["1", "2", "3"], generation, &[])));

        let newer = |rows: &[Option<(i64, Note)>], base: &[Option<(i64, Note)>], at: usize| rows[at].as_ref().map(|row| row.0) > base[at].as_ref().map(|row| row.0);
        assert_eq!(
            (contents(&held), newer(&held, &before, 0), held[1] == before[1], newer(&held, &before, 2)),
            (vec![Some(note("1", generation)), Some(note("2", 1)), Some(note("3", generation)), None], true, true, true),
            "(rows, first newer, middle retained, last newer) from reads after return; the partial read answered {partial:?}"
        );
        assert_eq!((recovered, [0, 1, 2].map(|at| newer(&updated, &held, at))), (Ok(all(5)), [true; 3]), "(later read, each restored row newer than before it)");
        assert_eq!(contents(&updated), [Some(note("1", 5)), Some(note("2", 5)), Some(note("3", 5)), None]);
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn forced_single_node_read_keeps_the_stored_row_on_bare_null_and_undeclared_not_found() {
    let (null_keys, not_found_keys) = (Peer::new(), Peer::new());
    within(async {
        let null = forced_single_null(null_keys, 12, json!({"data":{"node":null}})).await;
        let not_found = forced_single_null(not_found_keys, 13, json!({"data":{"node":null},"errors":[{"message":"node not found","path":["node"],"extensions":{"code":"NOT_FOUND"}}]})).await;
        let kept = |reference: &Stored| (reference.clone(), Ok(Some(note("2", 5))), true, vec![None, Some(note("2", 5)), None, None]);
        assert_eq!(
            [&null.1, &not_found.1], [&kept(&null.0), &kept(&not_found.0)],
            "[unexplained null, NOT_FOUND] as (stored rows after it, later read, newer revision, final rows); the reads answered {} and {}", null.2, not_found.2
        );
    }).await;
}

type Stored = Vec<Option<(i64, Note)>>;

/// One forced single node read answered `answered` on its own database. Returns the reference rows, what survived and the call outcome.
async fn forced_single_null(keys: (Peer, String, String), generation: i64, answered: Value) -> (Stored, (Stored, Result<Option<Note>, String>, bool, Vec<Option<Note>>), String) {
    let (http, database, clock, _directory) = signed_database(keys).await;
    let ask = || database.node(database.session_epoch(), "Note".into(), "byId".into(), "2".into(), true);
    let seen = |row: Option<WireRow>| row.map(|row| (row.id, row.cells));
    assert_eq!(seen(ask().await.expect("reference read refused")), Some(note("2", 1)));
    let before = stored_notes(&database).await;
    clock.advance(1_001);
    http.generation.store(generation, Ordering::SeqCst);
    let outcome = format!("{:?}", ask().await.map(seen));
    let handed = counts(&http);
    let held = stored_notes(&database).await;
    clock.advance(1_001);
    http.generation.store(5, Ordering::SeqCst);
    let recovered = ask().await.map(seen).map_err(|error| error.to_string());
    let updated = stored_notes(&database).await;
    database.close_database().await.unwrap();

    assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
    assert_eq!(handed, (2, WARM.to_vec()), "setup: the second read reached the peer");
    assert_eq!(http.answers.lock().unwrap()[1], answered, "setup: the answered body");
    let sent = http.exchanges.lock().unwrap().iter().map(|sent| (sent.signed, sent.operation.clone(), sent.document.clone(), sent.variables.clone(), sent.generation)).collect::<Vec<_>>();
    assert_eq!(sent, [1, generation, 5].map(|generation| (true, json!("NoteNode"), json!(SINGLE_DOCUMENT), json!({"id":"2"}), generation)));
    assert_eq!(contents(&before), [None, Some(note("2", 1)), None, None], "setup: reference content in storage");
    let newer = updated[1].as_ref().map(|row| row.0) > before[1].as_ref().map(|row| row.0);
    (before, (held, recovered, newer, contents(&updated)), outcome)
}

#[tokio::test(flavor = "multi_thread")]
async fn swapped_ordered_nodes_are_refused_without_landing() {
    let keys = Peer::new();
    within(async {
        let (http, database, clock, _directory) = signed_database(keys).await;
        let ask = |ids: &[&str]| database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), ids.iter().map(|id| id.to_string()).collect());

        let reference = notes(ask(&["1", "2", "3"]).await.expect("reference read refused"));
        assert_eq!(reference, ["1", "2", "3"].map(|id| note(id, 1)));
        let before = stored_notes(&database).await;
        assert_eq!(contents(&before), [Some(note("1", 1)), Some(note("2", 1)), Some(note("3", 1)), None]);
        let asked = ["4", "3", "2", "1"];
        // Each later ask starts past the 1 s repeat suppression, so no earlier result can answer it.
        clock.advance(1_001);
        http.generation.store(2, Ordering::SeqCst);
        let swapped = ask(&asked).await.map(notes);
        let after = stored_notes(&database).await;
        clock.advance(1_001);
        http.generation.store(3, Ordering::SeqCst);
        let recovered = ask(&asked).await.map(notes).map_err(|error| error.to_string());
        let updated = contents(&stored_notes(&database).await);
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected vector");
        let mut sent = http.exchanges.lock().unwrap().clone();
        sent.iter_mut().for_each(|exchange| exchange.variables["ids"].as_array_mut().unwrap().sort_by(|left, right| left.as_str().cmp(&right.as_str())));
        assert_eq!(sent, [exchange(&["1", "2", "3"], 1, &[]), exchange(&["1", "2", "3", "4"], 2, &[1, 2]), exchange(&["1", "2", "3", "4"], 3, &[])]);
        assert_eq!(counts(&http), (3, vec!["hash", "document", "hash", "hash"]), "one send for each read after the document miss: the refused answer is not retried");

        let expected = (true, before, Ok(asked.map(|id| note(id, 3)).to_vec()), ["1", "2", "3", "4"].map(|id| Some(note(id, 3))).to_vec());
        assert_eq!((matches!(swapped, Err(DbError::Invalid { .. })), after, recovered, updated), expected, "(refused, rows after the swap, later read, rows after it); the swapped read answered {swapped:?}");
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_collection_readers_add_no_channel_of_a_declared_model_subscription() {
    let keys = Peer::new();
    within(async {
        let mut model = shared_note_model();
        model.listens = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = cable_stand(keys, model).await;
        // The other producer of committed rows: an explicit node read with no stream of its own.
        let commit = |id: &str| database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), vec![id.to_string()]);
        let query = || QuerySpec { model: "Note".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
        let baseline = held_channels(&database).await;

        let list = database.subscribe_values(database.session_epoch(), ReadRequest::List { query: query() });
        let ReadClaim::Claimed { reader: list_reader } = list.claim_reader().await else { panic!("setup: the list claim was refused") };
        let first = bounded("first list", list.pull(list_reader)).await;
        let Ok(Some(ReadValue::Snapshot { rows: mut listed, .. })) = first else { panic!("setup: no first list: {first:?}") };
        assert_eq!(row_contents(&listed), [note("1", 7)], "setup: the initial list");
        // The first value follows the admission of its reader, so this census follows what that admission asked of Feed.
        let with_list = held_channels(&database).await;
        assert_eq!(notes(commit("2").await.expect("setup: the second row was refused")), [note("2", 7)], "setup: the second explicit read");
        // The first changed list must be right, so a later correction cannot hide a wrong one.
        while row_contents(&listed) == [note("1", 7)] {
            match bounded("next list", list.pull(list_reader)).await {
                Ok(Some(ReadValue::Snapshot { rows, .. })) => listed = rows,
                Ok(Some(ReadValue::Delta { edits, .. })) => listed = apply(std::mem::take(&mut listed), &edits).expect("edits that do not apply"),
                Ok(Some(ReadValue::State { .. })) => {}
                other => panic!("no changed list: {other:?}"),
            }
        }
        assert_eq!(row_contents(&listed), [note("1", 7), note("2", 7)], "the first changed list");
        // A channel taken only when the reader recomputes is visible before the cancel releases it.
        let after_listed = held_channels(&database).await;
        tokio::time::timeout(Duration::from_secs(1), list.cancel()).await.expect("the list cancellation was not acknowledged");
        // Without this, a channel of the list could stand in the reading of the count.
        let after_list = held_channels(&database).await;

        let count = database.subscribe_values(database.session_epoch(), ReadRequest::Count { query: query() });
        let ReadClaim::Claimed { reader: count_reader } = count.claim_reader().await else { panic!("setup: the count claim was refused") };
        let first = bounded("first count", count.pull(count_reader)).await;
        assert!(matches!(first, Ok(Some(ReadValue::Count { count: 2, .. }))), "setup: the initial count: {first:?}");
        let with_count = held_channels(&database).await;
        assert_eq!(notes(commit("3").await.expect("setup: the third row was refused")), [note("3", 7)], "setup: the third explicit read");
        loop {
            match bounded("next count", count.pull(count_reader)).await {
                Ok(Some(ReadValue::Count { count: 3, .. })) => break,
                Ok(Some(ReadValue::Count { count: 2, .. } | ReadValue::State { .. })) => {}
                other => panic!("no count of 3: {other:?}"),
            }
        }
        // Before the events reader, whose channel would hide one that the count took here.
        let after_counted = held_channels(&database).await;
        // A count of 3 must stand for a stored third row.
        assert_eq!(contents(&stored_notes(&database).await), [Some(note("1", 7)), Some(note("2", 7)), Some(note("3", 7)), None], "the stored rows behind the count");

        // The channel of the model is admissible here: a reader with a Feed right gets it, while the count is still read.
        let before_events = cable.journal().entries.len();
        let events = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Note".into() });
        let ReadClaim::Claimed { reader: events_reader } = events.claim_reader().await else { panic!("setup: the events claim was refused") };
        let ready = bounded("events registration", events.pull(events_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the events reader is not ready: {ready:?}");
        let (_, target) = cable.sent(|frame| subscribes(frame, NOTE_EVENTS)).await.expect("no subscribe of the model for its events reader");
        assert_distinct_channel_ids(&control, &target);
        let with_events = held_channels(&database).await;
        cable.push(control_socket, json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t1"}}}}));
        let control_event = bounded("control delivery", tags.pull(tags_reader)).await;
        let cut = cable.journal(); // Before the close, which withdraws on its own.
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert_eq!((baseline, with_list, after_listed, after_list, with_count, after_counted, with_events), (1, 1, 1, 1, 1, 1, 2), "channels with the control: before, with the list, after its update, after it, with the count, after its update, with the events reader");
        assert!(matches!(&control_event, Ok(Some(ReadValue::Event { id, .. })) if id == "t1"), "no control delivery: {control_event:?}");
        assert!(!cut.dropped, "the journal dropped evidence");
        let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>();
        assert_eq!(lifecycle, [&Entry::Opened(0)], "one socket, open up to the cut");
        let (at, frames): (Vec<_>, Vec<_>) = cut.entries.iter().enumerate().filter_map(|(at, entry)| match entry { Entry::Sent(socket, frame) => Some((at, (*socket, frame["t"].clone(), frame["id"].clone()))), _ => None }).unzip();
        assert_eq!(frames, [(0, json!("subscribe"), control["id"].clone()), (0, json!("subscribe"), target["id"].clone())], "the client frames up to the cut");
        assert!(at[1] >= before_events, "the model was subscribed before its events reader: frame at {}, reader at {before_events}", at[1]);
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn short_ordered_nodes_vector_is_refused_without_landing() {
    let keys = Peer::new();
    within(async {
        let (http, database, clock, _directory) = signed_database(keys).await;
        let ask = || database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), ["1", "2", "3"].map(String::from).to_vec());
        let all = |generation| ["1", "2", "3"].map(|id| note(id, generation)).to_vec();

        assert_eq!(notes(ask().await.expect("reference read refused")), all(1));
        let before = stored_notes(&database).await;
        assert_eq!(contents(&before), [Some(note("1", 1)), Some(note("2", 1)), Some(note("3", 1)), None]);
        // Each wrong length is followed by the next lookup. Every ask starts past the 1 s repeat suppression.
        let mut rounds = Vec::new();
        for (malformed, valid) in [(9, 10), (11, 15), (14, 16)] {
            clock.advance(1_001);
            http.generation.store(malformed, Ordering::SeqCst);
            let refused = ask().await.map(notes);
            let kept = stored_notes(&database).await;
            clock.advance(1_001);
            http.generation.store(valid, Ordering::SeqCst);
            let recovered = ask().await.map(notes).map_err(|error| error.to_string());
            rounds.push((malformed, valid, refused, kept, recovered, stored_notes(&database).await));
        }
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected vector");
        assert_eq!(counts(&http), (7, vec!["hash", "document", "hash", "hash", "hash", "hash", "hash", "hash"]), "(admitted GraphQL exchanges, GraphQL handoffs by hash or document) recorded by the peer through close");
        let mut sent = http.exchanges.lock().unwrap().clone();
        // Each answered body follows its own outgoing vector; only the wrong lengths differ at the tail.
        let shapes = sent.iter().map(|sent| {
            let generation = sent.generation;
            let mut nodes = sent.variables["ids"].as_array().unwrap().iter().map(|id| json!({"__typename":"Note","id":id,"text":format!("{}-{generation}", id.as_str().unwrap()),"rank":generation})).collect::<Vec<_>>();
            match generation {
                9 => { nodes.pop(); }
                11 => nodes.push(json!({"__typename":"Note","id":"4","text":"4-11","rank":11})),
                14 => nodes.push(Value::Null),
                _ => {}
            }
            json!({"data":{"nodes":nodes}})
        }).collect::<Vec<_>>();
        assert_eq!(*http.answers.lock().unwrap(), shapes, "setup: the answered bodies");
        sent.iter_mut().for_each(|sent| sent.variables["ids"].as_array_mut().unwrap().sort_by(|left, right| left.as_str().cmp(&right.as_str())));
        let admitted = [1, 9, 10, 11, 15, 14, 16].map(|generation| {
            let (answered, moved): (usize, &[usize]) = match generation { 9 => (2, &[]), 11 | 14 => (4, &[3]), _ => (3, &[]) };
            Exchange { answered: Some(answered), ..exchange(&["1", "2", "3"], generation, moved) }
        });
        assert_eq!(sent, admitted, "setup: (answered length, unsent positions) of each exchange");

        let mut held = before;
        for (malformed, valid, refused, kept, recovered, updated) in rounds {
            assert!(matches!(refused, Err(DbError::Invalid { .. })), "generation {malformed} was answered {refused:?}");
            assert_eq!(kept, held, "rows and revisions after generation {malformed}");
            assert_eq!(recovered, Ok(all(valid)), "the lookup after generation {malformed}");
            assert_eq!(contents(&updated), [Some(note("1", valid)), Some(note("2", valid)), Some(note("3", valid)), None], "rows after the lookup that follows generation {malformed}");
            held = updated;
        }
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn successful_overlapping_nodes_reads_reuse_ids_at_999_ms_and_refetch_expired_members_at_1000_ms() {
    let keys = Peer::new();
    within(async {
        let (http, database, clock, _directory) = signed_database(keys).await;
        let ask = |ids: [&str; 3]| database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), ids.map(String::from).to_vec());

        let first = notes(ask(["1", "2", "3"]).await.expect("reference read refused"));
        assert_eq!(first, ["1", "2", "3"].map(|id| note(id, 1)));
        // The clock has not moved during the first call, so 1, 2 and 3 settled at its start.
        clock.advance(999);
        http.generation.store(7, Ordering::SeqCst);
        let within_second = ask(["3", "4", "1"]).await.map(notes).map_err(|error| error.to_string());
        // 1 and 3 are now exactly 1000 ms old; 4 settled 1 ms ago.
        clock.advance(1);
        http.generation.store(8, Ordering::SeqCst);
        let at_second = ask(["3", "4", "1"]).await.map(notes).map_err(|error| error.to_string());
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        let mut sent = http.exchanges.lock().unwrap().clone();
        sent.iter_mut().for_each(|sent| sent.variables["ids"].as_array_mut().unwrap().sort_by(|left, right| left.as_str().cmp(&right.as_str())));
        assert_eq!(
            sent,
            [exchange(&["1", "2", "3"], 1, &[]), exchange(&["4"], 7, &[]), exchange(&["1", "3"], 8, &[])],
            "reads answered at 999 ms {within_second:?}, at 1000 ms {at_second:?}"
        );
        assert_eq!(within_second, Ok(vec![note("3", 1), note("4", 7), note("1", 1)]), "read at 999 ms");
        assert_eq!(at_second, Ok(vec![note("3", 8), note("4", 7), note("1", 8)]), "read at 1000 ms");
    }).await;
}

/// Every admitted exchange with its IDs sorted, once each proves the signature, the document and the IDs 1, 2 and 3.
#[track_caller]
fn signed_exchanges_of_three(http: &SignedPeer) -> Vec<Exchange> {
    let mut sent = http.exchanges.lock().unwrap().clone();
    sent.iter_mut().for_each(|sent| sent.variables["ids"].as_array_mut().unwrap().sort_by(|left, right| left.as_str().cmp(&right.as_str())));
    let signed = sent.iter().map(|sent| exchange(&["1", "2", "3"], sent.generation, &[])).collect::<Vec<_>>();
    assert_eq!(sent, signed, "setup: signature, document and IDs of every admitted exchange");
    sent
}

/// (admitted exchanges, GraphQL handoffs). A replayed or refused attempt adds a handoff and no admission.
fn counts(http: &SignedPeer) -> (usize, Vec<&'static str>) { (http.exchanges.lock().unwrap().len(), http.handoffs.lock().unwrap().clone()) }

/// The first read misses the persisted document by its hash and sends the document once.
const FIRST: [&str; 2] = ["hash", "document"];
/// A later exchange of the known document is one more handoff with the hash alone.
const WARM: [&str; 3] = ["hash", "document", "hash"];

/// Runs the first `read` with its reply held for 500 ms of clock time after its admission, then releases it.
async fn reply_after_500_ms<T>(http: &SignedPeer, clock: &TestClock, read: impl std::future::Future<Output = T>) -> T {
    let (admission, release) = http.hold_next_reply();
    let mut read = std::pin::pin!(read);
    tokio::select! {
        biased;
        _ = &mut read => panic!("setup: the first read ended before its reply left"),
        entered = admission => entered.expect("setup: the peer dropped the held reply"),
    }
    assert_eq!(counts(http), (1, FIRST.to_vec()), "setup: (admissions, handoffs) before the clock moves");
    clock.advance(500);
    tokio::select! {
        biased;
        _ = &mut read => panic!("setup: the first read ended at +500 ms with its reply held"),
        _ = std::future::ready(()) => {}
    }
    release.send(()).expect("setup: the held reply was abandoned");
    read.await
}

#[tokio::test(flavor = "multi_thread")]
async fn delayed_nodes_reply_is_reused_for_1000_ms_from_settlement_not_dispatch() {
    let keys = Peer::new();
    within(async {
        let (http, database, clock, _directory) = signed_database(keys).await;
        let ask = || database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), ["1", "2", "3"].map(String::from).to_vec());
        let all = |generation| Ok::<_, String>(["1", "2", "3"].map(|id| note(id, generation)).to_vec());
        let admitted = || counts(&http);
        let settle = |result: Result<Vec<WireRow>, DbError>| result.map(notes).map_err(|error| error.to_string());

        let first = settle(reply_after_500_ms(&http, &clock, ask()).await);

        // +1200 ms: 700 ms after settlement. A changed server value exposes a new exchange.
        clock.advance(700);
        http.generation.store(7, Ordering::SeqCst);
        let reused = (settle(ask().await), admitted());
        // +1500 ms: 1000 ms after settlement, 300 ms after the reuse.
        clock.advance(300);
        http.generation.store(8, Ordering::SeqCst);
        let renewed = (settle(ask().await), admitted());
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        let sent = signed_exchanges_of_three(&http);
        assert_eq!(sent.first().map(|sent| sent.generation), Some(1), "setup: initial generation");
        assert_eq!(
            (first, reused, renewed),
            (all(1), (all(1), (1, FIRST.to_vec())), (all(8), (2, WARM.to_vec()))),
            "(first read released at +500 ms, (values, (admissions, handoffs)) at +1200 ms, the same at +1500 ms)"
        );
        assert_eq!(sent, [1, 8].map(|generation| exchange(&["1", "2", "3"], generation, &[])));
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_nodes_exchange_is_reused_inside_1000_ms_and_asked_again_after_it() {
    let keys = Peer::new();
    within(async {
        let (http, database, clock, _directory) = signed_database(keys).await;
        let ask = || database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), ["1", "2", "3"].map(String::from).to_vec());
        let observe = |result: Result<Vec<WireRow>, DbError>| (result.map(notes), counts(&http));
        let refusal = || Err::<Vec<Note>, _>(DbError::Graphql { messages: vec!["node lookup refused".into()], extensions: None });

        http.generation.store(6, Ordering::SeqCst);
        let first = observe(reply_after_500_ms(&http, &clock, ask()).await);
        // 999 ms after the reply: inside the interval. The peer now answers validly, so a new exchange shows.
        clock.advance(999);
        http.generation.store(7, Ordering::SeqCst);
        let inside = observe(ask().await);
        // 1000 ms after the reply: the interval of the refusal is over, 1 ms after the second call.
        clock.advance(1);
        http.generation.store(8, Ordering::SeqCst);
        let expired = observe(ask().await);
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert_eq!(first, (refusal(), (1, FIRST.to_vec())), "setup: (answer, (admissions, handoffs)) of the refusal released at +500 ms");
        let sent = signed_exchanges_of_three(&http);
        assert_eq!(sent.first().map(|sent| sent.generation), Some(6), "setup: the refused exchange is of generation 6");
        assert_eq!(
            (inside, expired),
            ((refusal(), (1, FIRST.to_vec())), (Ok(["1", "2", "3"].map(|id| note(id, 8)).to_vec()), (2, WARM.to_vec()))),
            "((answer, (admissions, handoffs)) 999 ms after the reply, the same 1000 ms after it)"
        );
        assert_eq!(sent, [6, 8].map(|generation| exchange(&["1", "2", "3"], generation, &[])));
    }).await;
}

/// Holds one armed `clear` until the test drops its release sender. `expired` records a wait that ended without that release.
#[derive(Default)]
struct HeldClear { vault: Vault, armed: Mutex<Option<(tokio::sync::oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>, expired: AtomicBool }

impl CredentialStore for HeldClear {
    fn get(&self) -> Result<Option<String>, DbError> { self.vault.get() }
    fn set(&self, credential: String) -> Result<(), DbError> { self.vault.set(credential) }
    fn clear(&self) -> Result<(), DbError> {
        let armed = self.armed.lock().unwrap().take();
        if let Some((entered, release)) = armed {
            let _ = entered.send(());
            if release.recv_timeout(Duration::from_secs(5)) != Err(RecvTimeoutError::Disconnected) { self.expired.store(true, Ordering::SeqCst); }
        }
        self.vault.clear()
    }
}

/// A claimed reader of every account note asked with `epoch`.
async fn note_list(database: &Database, epoch: u64) -> (Arc<ReadStream>, u64) {
    let query = QuerySpec { model: "Note".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
    let stream = database.subscribe_values(epoch, ReadRequest::List { query });
    let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await.expect("setup: list claim timed out");
    let ReadClaim::Claimed { reader } = claim else { panic!("setup: list was not claimed: {claim:?}") };
    (stream, reader)
}

#[tokio::test(flavor = "multi_thread")]
async fn account_list_asked_with_the_ending_epoch_ends_without_successor_rows() {
    let keys = Peer::new();
    within(async {
        let credentials = Arc::new(HeldClear::default());
        let (http, database, _clock, _directory) = signed_database_with(keys, credentials.clone()).await;
        let old = database.session_epoch();
        let (witness, witness_reader) = note_list(&database, old).await;
        let initial = bounded("witness value", witness.pull(witness_reader)).await;
        assert!(matches!(&initial, Ok(Some(ReadValue::Snapshot { state, .. })) if state.error.is_none()), "setup: the old account list gave {initial:?}");

        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *credentials.armed.lock().unwrap() = Some((entered, released));
        let resetting = database.clone();
        let reset = tokio::spawn(async move { resetting.session_reset().await });
        tokio::time::timeout(Duration::from_secs(1), entry).await.expect("setup: reset did not reach clear").expect("setup: clear signal lost");
        let ended = Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded }));
        assert_eq!(bounded("witness end", witness.pull(witness_reader)).await, ended, "setup: the older list did not end while clear was held");
        let (retained, reader) = note_list(&database, old).await;
        drop(release);
        tokio::time::timeout(Duration::from_secs(1), reset).await.expect("setup: reset did not finish").unwrap().expect("setup: reset refused");

        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: second login refused");
        let fresh = database.session_epoch();
        assert_ne!(fresh, old, "setup: the epoch did not change");
        http.generation.store(7, Ordering::SeqCst);
        let committed = database.nodes(fresh, "Note".into(), "byIds".into(), vec!["2".into()]).await.map(notes);
        let (live, live_reader) = note_list(&database, fresh).await;
        let listed = bounded("fresh list", live.pull(live_reader)).await;
        let first = bounded("first retained pull", retained.pull(reader)).await;
        let second = bounded("second retained pull", retained.pull(reader)).await;
        database.close_database().await.unwrap();

        assert!(!credentials.expired.load(Ordering::SeqCst), "setup: clear left before its release");
        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        let replaced = http.retired.lock().unwrap().iter().map(|(_, login)| login.last()).collect::<Vec<_>>();
        assert_eq!((replaced, http.peer.lock().unwrap().contract.last()), (vec![1], 1), "setup: (cursors of replaced logins, cursor of the successor)");
        assert_eq!(*http.exchanges.lock().unwrap(), [exchange(&["2"], 7, &[])], "setup: the signed nodes exchange of the successor");
        assert_eq!(committed.expect("setup: fresh read refused"), [note("2", 7)]);
        assert!(matches!(&listed, Ok(Some(ReadValue::Snapshot { rows, state, .. })) if state.error.is_none() && notes(rows.clone()) == [note("2", 7)]), "setup: the fresh list gave {listed:?}");
        assert_eq!((first, second), (ended, Ok(None)), "(first, second pull) of the list asked with the ending epoch; a row 2-7 is a successor leak");
    }).await;
}

/// V805: two claimed account lists each take an initial snapshot with the same row. One reader is released ahead of an
/// account reset, the other behind it, and behind their snapshots neither is pulled again until both are released. The
/// earlier transition wins on each: `Closed` once, then nothing, for the first and `SessionEnded` once, then nothing, for
/// the second. Two inputs, each with its own database, differ only in which reader is pulled first: a queue of causes
/// shared by the streams passes when the pulls follow the releases. A list asked with the old epoch behind the reset shows
/// before the later release that the epoch is over and the database is open: a closed database answers `Closed`.
/// Not covered: a pull between the reset and the later release, interleaved pulls of the two readers behind their first
/// ones, and a release queued behind an unfinished call.
#[tokio::test(flavor = "multi_thread")]
async fn account_list_reader_released_behind_a_reset_keeps_session_ended_for_one_pull() {
    let inputs = [(false, Peer::new()), (true, Peer::new())];
    within(async {
        let mut observed = Vec::new();
        for (later_first, keys) in inputs {
            let (http, database, _clock, _directory) = signed_database(keys).await;
            let old = database.session_epoch();
            http.generation.store(7, Ordering::SeqCst);
            database.nodes(old, "Note".into(), "byIds".into(), vec!["1".into()]).await.expect("setup: account read refused");
            let (earlier, earlier_reader) = note_list(&database, old).await;
            let (later, later_reader) = note_list(&database, old).await;
            let mut readers = [(&earlier, earlier_reader), (&later, later_reader)];
            for (stream, reader) in readers {
                let held = bounded("account value", stream.pull(reader)).await;
                assert!(matches!(&held, Ok(Some(ReadValue::Snapshot { rows, state, .. })) if state.error.is_none() && notes(rows.clone()) == [note("1", 7)]), "setup: an account list gave {held:?}");
            }

            earlier.release_reader(earlier_reader);
            database.session_reset().await.expect("setup: reset refused");
            let (probe, probe_reader) = note_list(&database, old).await;
            let probed = bounded("old epoch probe", probe.pull(probe_reader)).await;
            later.release_reader(later_reader);

            if later_first { readers.reverse(); }
            let mut pulls = Vec::new();
            for (stream, reader) in readers {
                pulls.push((bounded("first pull", stream.pull(reader)).await, bounded("second pull", stream.pull(reader)).await));
            }
            if later_first { pulls.reverse(); }
            database.close_database().await.unwrap();
            let faults = http.faults.lock().unwrap().clone();
            observed.push((faults, probed, pulls));
        }

        let ended = |cause| Ok(Some(ReadValue::Ended { cause }));
        let expected = (Vec::<Value>::new(), ended(EndCause::SessionEnded), vec![(ended(EndCause::Closed), Ok(None)), (ended(EndCause::SessionEnded), Ok(None))]);
        assert_eq!(
            observed,
            [expected.clone(), expected],
            "[pulls in release order, later release pulled first]: (peer faults, old epoch probe before the later release, pulls of [the reader released ahead of the reset, the reader released behind it])"
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn anonymous_public_nodes_survive_offline_reopen() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.sqlite").to_str().unwrap().to_owned();
        let expected = [
            ("2".to_string(), vec![Cell::Text { value: "beta".into() }, Cell::Int { value: 20 }]),
            ("1".to_string(), vec![Cell::Text { value: "alpha".into() }, Cell::Int { value: 10 }]),
        ];
        let http = Arc::new(Notes::default());

        {
            let owner = OpenDatabase::new();
            let database = open(&owner, path.clone(), http.clone()).await;
            database.set_online(true).await.unwrap();
            let returned = database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), vec!["2".into(), "1".into()]).await;
            let status = database.session_status();
            database.close_database().await.unwrap();
            let returned = returned.unwrap_or_else(|error| panic!("first anonymous nodes read refused: {error:?}"));
            assert_eq!(returned.into_iter().map(|row| (row.id, row.cells)).collect::<Vec<_>>(), expected);
            assert_eq!(status.unwrap().phase, SessionStanding::None);
        }

        let offline_http = Arc::new(Notes::default());
        let owner = OpenDatabase::new();
        let reopened = open(&owner, path, offline_http.clone()).await;
        let offline = reopened.set_online(false).await;
        let epoch = reopened.session_epoch();
        let second = reopened.read_row(epoch, "Note".into(), "2".into()).await;
        let first = reopened.read_row(epoch, "Note".into(), "1".into()).await;
        reopened.close_database().await.unwrap();
        offline.expect("offline switch refused");

        let stored = [second, first].map(|row| row.expect("offline stored read refused").map(|row| (row.id, row.cells)));
        assert_eq!(stored, expected.map(Some));

        assert!(offline_http.requests.lock().unwrap().is_empty(), "reopened database used the network");
        assert_eq!(offline_http.unexpected.load(Ordering::SeqCst), 0);
        assert_eq!(http.unexpected.load(Ordering::SeqCst), 0);
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!((request.url.as_str(), request.method.as_str()), (ENDPOINT, "POST"));
        let content_types = request.headers.iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("content-type"))
            .map(|(_, value)| value.split(';').next().unwrap_or_default().trim().to_ascii_lowercase())
            .collect::<Vec<_>>();
        assert_eq!(content_types, ["application/json"]);
        let credentials = request.headers.keys()
            .filter(|name| CREDENTIAL_HEADERS.iter().any(|credential| name.eq_ignore_ascii_case(credential)))
            .collect::<Vec<_>>();
        assert!(credentials.is_empty(), "credential headers on an anonymous request: {credentials:?}");
        let body = serde_json::from_str::<Value>(&request.body).unwrap();
        assert_eq!((&body["operationName"], &body["query"]), (&json!("NoteNodes"), &json!(DOCUMENT)));
        let mut ids = body["variables"]["ids"].as_array().expect("ids variable missing").iter().map(|id| id.as_str()).collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, [Some("1"), Some("2")]);
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn saved_login_without_credential_ports_cannot_authorize_a_local_account_read() {
    saved_login_reopened_without_credential("absent ports", None).await;
    saved_login_reopened_without_credential("empty store", Some(Arc::new(Vault::default()))).await;
}

/// One fresh install: a signed login, a reopen without its credential, then a reopen with the original ports.
/// The middle open has no ports, or the signed ports over `empty`.
async fn saved_login_reopened_without_credential(case: &str, empty: Option<Arc<Vault>>) {
    eprintln!("port case: {case}");
    let keys = Peer::new();
    within(async {
        let models: Vec<_> = [("DeviceNote", "device"), ("AccountNote", "account")].into_iter().map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let schema = json!({ "models": models }).to_string();
        let directory = tempfile::tempdir().unwrap();
        let config = || Config { path: Some(directory.path().join("saved.sqlite").to_str().unwrap().to_owned()) };
        let stored = |row: Option<WireRow>| row.map(|row| (row.id, row.revision, row.cells));

        let (peer, server_key, pin) = keys;
        let http = Arc::new(SignedPeer::new(peer));
        let credentials = Arc::new(Vault::default());
        let clock = TestClock::new(1_000);
        let ports = || signed_ports(http.clone(), server_key.clone(), pin.clone(), credentials.clone());
        let progress = || (http.peer.lock().unwrap().contract.last(), http.retired.lock().unwrap().len(), http.faults.lock().unwrap().len());
        let owner = OpenDatabase::new();
        let database = owner.open_with_clock(config(), schema.clone(), ports(), clock.clone(), OpenOptions::default(), None).await.expect("setup: signed open refused");
        database.set_online(true).await.unwrap();
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let epoch = database.session_epoch();
        let mut ids = Vec::new();
        for model in ["DeviceNote", "AccountNote"] {
            let written = database.create(epoch, model.into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: local row refused");
            ids.push(written.optimistic_value.expect("setup: local create returned no row").id);
        }
        let [device, account]: [String; 2] = ids.try_into().unwrap();
        let kept_device = stored(database.read_row(epoch, "DeviceNote".into(), device.clone()).await.expect("setup: device read refused"));
        let kept_account = stored(database.read_row(epoch, "AccountNote".into(), account.clone()).await.expect("setup: authorized read refused"));
        let original = database.session_status().expect("setup: status refused");
        database.close_database().await.expect("setup: signed close refused");
        drop((database, owner));
        assert_eq!(original.phase, SessionStanding::Active);
        assert!(kept_device.is_some() && kept_account.is_some(), "setup: a written row is missing");
        assert_eq!(progress(), (1, 0, 0), "setup: (login cursor, replaced logins, unexpected requests)");
        // Compared only, never formatted.
        let secret = credentials.get().expect("setup: credential store refused");
        assert!(secret.is_some(), "setup: the login left no credential");
        // Each count holds `set` and `clear` together, and a store can read the same after a write.
        let writes = || (credentials.1.load(Ordering::SeqCst), empty.as_ref().map(|vault| vault.1.load(Ordering::SeqCst)));
        let delta = |from: (usize, Option<usize>), to: (usize, Option<usize>)| (to.0 - from.0, to.1.zip(from.1).map(|(to, from)| to - from));
        let baseline = writes();

        let owner = OpenDatabase::new();
        let middle = empty.as_ref().map_or_else(OpenPorts::default, |vault| signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone()));
        let attempts = || http.attempts.load(Ordering::SeqCst);
        let prior = attempts();
        assert!(prior > 0, "setup: the peer counted no attempt for the login");
        let reopened = owner.open_with_clock(config(), schema.clone(), middle, clock.clone(), OpenOptions::default(), None).await.expect("setup: reopen without a credential refused");
        let at_open = reopened.session_status();
        reopened.set_online(false).await.expect("setup: offline switch refused without a credential");
        let epoch = reopened.session_epoch();
        let restricted = reopened.read_row(epoch, "AccountNote".into(), account.clone()).await;
        let public = reopened.read_row(epoch, "DeviceNote".into(), device.clone()).await;
        let inactive = reopened.session_status();
        reopened.close_database().await.expect("the reopened database must close normally");
        drop((reopened, owner));
        let during_middle = attempts() - prior;
        let at_middle = writes();
        let middle_writes = delta(baseline, at_middle);
        let middle_kept = matches!(credentials.get(), Ok(current) if current == secret);
        eprintln!("V751 {case}, through middle close: store writes (original, empty) {middle_writes:?}");

        let owner = OpenDatabase::new();
        let restored = owner.open_with_clock(config(), schema, ports(), clock.clone(), OpenOptions::default(), None).await.expect("preservation: signed reopen refused");
        restored.set_online(false).await.expect("preservation: offline switch refused");
        let status = restored.session_status();
        let preserved = restored.read_row(restored.session_epoch(), "AccountNote".into(), account).await.map(stored);
        let preserved_device = restored.read_row(restored.session_epoch(), "DeviceNote".into(), device).await.map(stored);
        restored.close_database().await.expect("the restored database must close normally");
        drop((restored, owner));
        let restore_writes = delta(at_middle, writes());
        eprintln!("V751 {case}, restored open through close: store writes (original, empty) {restore_writes:?}");

        let mut failures = Vec::new();
        let unwritten = (0, empty.as_ref().map(|_| 0));
        if middle_writes != unwritten { failures.push(format!("effects: store writes through the middle close (original, empty): {middle_writes:?}")); }
        if !middle_kept { failures.push("preservation: the original credential differs before the ports are restored".into()); }
        if restore_writes != unwritten { failures.push(format!("effects: store writes from the restored open through its close (original, empty): {restore_writes:?}")); }
        match restricted {
            Err(DbError::NoSession { .. }) => {}
            Ok(row) => failures.push(format!("access: expected NoSession, got a successful {}", if row.is_some() { "row" } else { "miss" })),
            Err(_) => failures.push("access: expected NoSession, got another error".into()),
        }
        if !matches!(public.map(stored), Ok(row) if row == kept_device) { failures.push("access: the device row is unusable without a credential".into()); }
        for (when, status) in [("at open", at_open), ("after the reads", inactive)] {
            if !matches!(status, Ok(status) if status.phase != SessionStanding::Active && status.identity.is_none()) { failures.push(format!("access: no readable status without an active account or identity {when}")); }
        }
        if let Some(vault) = &empty {
            if during_middle != 0 { failures.push(format!("access: {during_middle} transport attempts over an empty store")); }
            if !matches!(vault.get(), Ok(None)) { failures.push("access: a credential appeared in the empty store".into()); }
        }
        if !matches!(status, Ok(status) if status.phase == SessionStanding::Active && status.identity == original.identity) { failures.push("preservation: the original session is not active".into()); }
        if !matches!(preserved, Ok(row) if row == kept_account) { failures.push("preservation: the original account row or its revision changed".into()); }
        if !matches!(preserved_device, Ok(row) if row == kept_device) { failures.push("preservation: the original device row or its revision changed".into()); }
        if !matches!(credentials.get(), Ok(current) if current == secret) { failures.push("preservation: the original store no longer holds the original credential".into()); }
        if progress() != (1, 0, 0) { failures.push("preservation: the peer saw a new or replaced login or an unexpected request".into()); }
        assert!(failures.is_empty(), "port case {case}:\n{}", failures.join("\n"));
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn saved_login_withheld_by_a_failing_store_is_active_after_foreground_then_explicit_sign_in() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("AccountNote", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        let mut model = serde_json::to_value(model).unwrap();
        model["partition"] = "account".into();
        let schema = json!({ "models": [model] }).to_string();
        let directory = tempfile::tempdir().unwrap();
        let config = || Config { path: Some(directory.path().join("retry.sqlite").to_str().unwrap().to_owned()) };
        let stored = |row: Option<WireRow>| row.map(|row| (row.id, row.revision, row.cells));
        let http = Arc::new(SignedPeer::new(peer));
        let vault = Arc::new(Vault::default());
        let ports = |credentials: Arc<dyn CredentialStore>| signed_ports(http.clone(), server_key.clone(), pin.clone(), credentials);
        let clock = TestClock::new(1_000);
        let database = OpenDatabase::new().open_with_clock(config(), schema.clone(), ports(vault.clone()), clock.clone(), OpenOptions::default(), None).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let written = database.create(database.session_epoch(), "AccountNote".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: local row refused");
        let id = written.optimistic_value.expect("setup: local create returned no row").id;
        let kept = stored(database.read_row(database.session_epoch(), "AccountNote".into(), id.clone()).await.expect("setup: authorized read refused"));
        let original = database.session_status().expect("setup: status refused");
        database.close_database().await.expect("setup: signed close refused");
        drop(database);
        assert!(original.phase == SessionStanding::Active && original.identity.is_some() && kept.is_some(), "setup: no saved active account with its row");
        let (attempts, writes) = (http.attempts.load(Ordering::SeqCst), vault.1.load(Ordering::SeqCst));
        // Compared only, never formatted.
        let secret = vault.get().expect("setup: credential store refused");
        assert!(secret.is_some(), "setup: no saved key after the first close");
        let port = Arc::new(LockedPort::new(vault.clone()));
        let reopened = OpenDatabase::new().open_with_clock(config(), schema, ports(port.clone()), clock, OpenOptions::default(), None).await.expect("setup: reopen over a failing store refused");
        let at_open = reopened.session_status().expect("setup: status refused at open");
        reopened.set_online(false).await.expect("setup: offline switch refused");
        let held = reopened.session_status().expect("setup: status refused over a failing store");
        let refused = matches!(reopened.read_row(held.epoch, "AccountNote".into(), id.clone()).await, Err(DbError::NoSession { .. }));
        assert!(port.failed.load(Ordering::SeqCst) > 0, "setup: the port failed no read");
        let sink = reopened.online_sink().expect("setup: signal sink refused");
        let token = sink.register_foreground();
        sink.enter_background(token);
        let mut answered = port.unlock();
        assert!(answered.try_recv().is_err(), "setup: the store was read before the foreground");
        sink.enter_foreground(token);
        // Trace: foreground, the port signal of its read, then an explicit signIn. `within` bounds both waits.
        // The signIn body is dropped unread, so no secret or identity reaches the output.
        answered.await.expect("setup: read signal lost");
        let login = reopened.session_call("signIn".into(), json!({"value":"account"}).to_string()).await;
        let already = matches!(login, Err(DbError::Session { code: SessionCode::AlreadyAuthenticated, .. }));
        let after = reopened.session_status().expect("outcome: status refused after the foreground");
        let restored = reopened.read_row(after.epoch, "AccountNote".into(), id).await;
        reopened.close_database().await.expect("the reopened database must close normally");

        let mut failures = Vec::new();
        if at_open.phase == SessionStanding::Active || at_open.identity.is_some() { failures.push("withheld: an account or identity is published at open"); }
        if held.phase == SessionStanding::Active || held.identity.is_some() { failures.push("withheld: an account or identity is published after the offline switch"); }
        if !refused { failures.push("withheld: the account read is not refused with NoSession"); }
        if !already { failures.push("restored: the explicit signIn is not refused as AlreadyAuthenticated"); }
        if !matches!(vault.get(), Ok(current) if current == secret) { failures.push("effects: the original key changed"); }
        if after.phase != SessionStanding::Active || after.identity != original.identity { failures.push("restored: the original account is not active"); }
        if after.epoch <= held.epoch { failures.push("restored: no new access epoch"); }
        if !matches!(restored.map(stored), Ok(row) if row == kept) { failures.push("restored: the original row or its revision is not readable at the new epoch"); }
        let progress = (http.peer.lock().unwrap().contract.last(), http.retired.lock().unwrap().len(), http.faults.lock().unwrap().len());
        if (http.attempts.load(Ordering::SeqCst), vault.1.load(Ordering::SeqCst), progress) != (attempts, writes, (1, 0, 0)) { failures.push("effects: a transport attempt, store write or login replacement followed the first close"); }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_login_over_an_empty_store_is_refused_before_any_attempt() {
    let keys = Peer::new();
    let (server_key, pin) = (keys.1.clone(), keys.2.clone());
    within(async {
        let credentials = Arc::new(Vault::default());
        let (http, database, clock, directory) = signed_database_with(keys, credentials.clone()).await;
        let config = || Config { path: Some(directory.path().join("signed.sqlite").to_str().unwrap().to_owned()) };
        let ports = |vault: Arc<Vault>| signed_ports(http.clone(), server_key.clone(), pin.clone(), vault);
        let attempts = || http.attempts.load(Ordering::SeqCst);
        let progress = || (http.peer.lock().unwrap().contract.last(), http.retired.lock().unwrap().len(), http.faults.lock().unwrap().len());
        let original = database.session_status().expect("setup: status refused");
        database.close_database().await.expect("setup: signed close refused");
        drop(database);
        assert_eq!(original.phase, SessionStanding::Active, "setup: the first login is not active");
        // Identities are only tested or compared, never formatted.
        assert!(original.identity.is_some(), "setup: the first login published no identity");
        assert_eq!(progress(), (1, 0, 0), "setup: (login cursor, replaced logins, unexpected requests)");
        let prior = attempts();
        assert!(prior > 0, "setup: the peer counted no attempt for the first login");
        // Compared only, never formatted.
        let secret = credentials.get().expect("setup: credential store refused");
        assert!(secret.is_some(), "setup: the first login left no credential");

        let empty = Arc::new(Vault::default());
        let reopened = OpenDatabase::new().open_with_clock(config(), schema(), ports(empty.clone()), clock.clone(), operations(), None).await.expect("setup: reopen over an empty store refused");
        reopened.set_online(true).await.expect("setup: online switch refused over an empty store");
        let before = reopened.session_status().expect("setup: status refused over an empty store");
        assert!(before.phase != SessionStanding::Active, "setup: active account over an empty store");
        assert!(matches!(empty.get(), Ok(None)), "setup: the store is not empty before the second login");
        let at_call = attempts();
        assert_eq!(at_call - prior, 0, "setup: transport attempts during the reopen and online switch, before signIn");
        // Judged with the login decision below, so a write made by the reopen does not end the test before signIn.
        let writes = || empty.1.load(Ordering::SeqCst);
        let setup_writes = writes();
        let login = reopened.session_call("signIn".into(), json!({"value":"account"}).to_string());
        // The accepted body is dropped unread, so no secret or identity reaches the output.
        let decision = match tokio::time::timeout(Duration::from_secs(2), login).await {
            Err(_) => Err("unanswered"),
            Ok(Ok(_)) => Err("accepted"),
            Ok(Err(DbError::Session { code, .. })) => Ok(code),
            Ok(Err(_)) => Err("another error"),
        };
        let at_answer = attempts() - at_call;
        let staged = !matches!(empty.get(), Ok(None));
        let status = reopened.session_status().expect("status refused after the second login");
        let closed = reopened.close_database().await.map_err(|_| "close refused");
        drop(reopened);
        let after_close = attempts() - at_call;
        let store_writes = (setup_writes, writes() - setup_writes);
        let identity_absent = (before.identity.is_none(), status.identity.is_none());
        // Asserted before the preservation open, so a later recovery error cannot hide the login decision.
        assert_eq!(
            (decision, at_answer, after_close, staged, status.phase == SessionStanding::Active, identity_absent, store_writes, progress(), closed),
            (Ok(SessionCode::NoCredential), 0, 0, false, false, (true, true), (0, 0), (1, 0, 0), Ok(())),
            "primary: (typed session code or other outcome, attempts since signIn at answer, after close, credential in the empty store, active account, identity absent (before, after signIn), empty store writes (reopen and online switch, signIn through close), (cursor, replaced, unexpected), close)"
        );

        let restored = OpenDatabase::new().open_with_clock(config(), schema(), ports(credentials.clone()), clock.clone(), operations(), None).await.expect("preservation: signed reopen refused");
        restored.set_online(false).await.expect("preservation: offline switch refused");
        let recovered = restored.session_status().expect("preservation: status refused");
        restored.close_database().await.expect("preservation: close refused");
        assert!(recovered.phase == SessionStanding::Active && recovered.identity == original.identity, "preservation: the original account did not reopen");
        assert!(matches!(credentials.get(), Ok(current) if current == secret), "preservation: the original credential changed");
        assert_eq!((attempts() - prior, progress()), (0, (1, 0, 0)), "preservation: the restored open used the transport or a login");
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_login_over_an_unavailable_store_without_a_retry_is_refused_with_storage() {
    // All cases are observed before any is judged: explicit login over a saved account, then implicit enrollment and a sessionless command, each on a new database.
    let observed = [unavailable_store_without_a_retry("signIn").await, unavailable_store_without_a_retry("enroll").await, unavailable_store_without_a_retry("register").await];
    let expected = |operation| (operation, "storage".to_owned(), (0, 0), (0, 0), 0, true, "closed");
    assert_eq!(
        observed,
        [expected("signIn"), expected("enroll"), expected("register")],
        "[explicit signIn, implicit enroll, sessionless register]: (operation, outcome, (attempts, store writes) at answer, after close, store reads from the call through close, optional key unchanged, close)"
    );
}

/// `signIn` runs over a saved account. `enroll`, an Authenticated operation, and `register`, a Sessionless one that competes for the same pending slot, run on a new file with no saved credential.
async fn unavailable_store_without_a_retry(operation: &'static str) -> (&'static str, String, (usize, usize), (usize, usize), usize, bool, &'static str) {
    let keys = Peer::new();
    let (server_key, pin) = (keys.1.clone(), keys.2.clone());
    within(async {
        let saved = operation == "signIn";
        let vault = Arc::new(Vault::default());
        let (http, clock, directory) = if saved {
            let (http, database, clock, directory) = signed_database_with(keys, vault.clone()).await;
            let original = database.session_status().expect("setup: status refused");
            database.close_database().await.expect("setup: signed close refused");
            drop(database);
            assert!(original.phase == SessionStanding::Active, "setup: the first login is not active");
            (http, clock, directory)
        } else {
            (Arc::new(SignedPeer::new(keys.0)), TestClock::new(1_000), tempfile::tempdir().unwrap())
        };
        // Compared only, never formatted.
        let secret = vault.get().expect("setup: credential store refused");
        assert_eq!(secret.is_some(), saved, "setup: {operation}: saved key presence");
        let (attempts, writes) = (http.attempts.load(Ordering::SeqCst), vault.1.load(Ordering::SeqCst));
        let effects = || (http.attempts.load(Ordering::SeqCst) - attempts, vault.1.load(Ordering::SeqCst) - writes);

        // Never unlocked and no foreground observer: nothing here asks for a retry.
        let port = Arc::new(LockedPort::new(vault.clone()));
        let mut ports = signed_ports(http.clone(), server_key, pin, port.clone());
        if !saved {
            let class = if operation == "register" { EncryptedOperationClass::Sessionless } else { EncryptedOperationClass::Authenticated };
            let declared = EncryptedSessionOperation { path: format!("/{operation}"), class };
            ports.encrypted.as_mut().expect("setup: no encrypted config").endpoints.session_operations.insert(operation.into(), declared);
        }
        let config = Config { path: Some(directory.path().join("signed.sqlite").to_str().unwrap().to_owned()) };
        let reopened = OpenDatabase::new().open_with_clock(config, schema(), ports, clock, operations(), None).await.expect("setup: open over a failing store refused");
        assert!(port.failed.load(Ordering::SeqCst) > 0, "setup: {operation}: the port failed no read at open");
        reopened.set_online(true).await.expect("setup: online switch refused over a failing store");
        assert_eq!(effects(), (0, 0), "setup: {operation}: (transport attempts, store writes) before the call");

        // Never unlocked, so every store read counts as failed.
        let reads = port.failed.load(Ordering::SeqCst);
        // The accepted body and the error detail are dropped unread.
        let login = reopened.session_call(operation.into(), json!({"value":"account"}).to_string());
        let decision = match tokio::time::timeout(Duration::from_secs(2), login).await {
            Err(_) => "unanswered".to_owned(),
            Ok(Ok(_)) => "accepted".to_owned(),
            Ok(Err(DbError::Storage { .. })) => "storage".to_owned(),
            Ok(Err(DbError::Session { code, .. })) => format!("session {code:?}"),
            Ok(Err(_)) => "another error".to_owned(),
        };
        let at_answer = effects();
        let closed = match tokio::time::timeout(Duration::from_secs(2), reopened.close_database()).await {
            Err(_) => "unanswered",
            Ok(Ok(())) => "closed",
            Ok(Err(_)) => "refused",
        };
        drop(reopened);
        let retained = matches!(vault.get(), Ok(current) if current == secret);
        let rereads = port.failed.load(Ordering::SeqCst) - reads;
        (operation, decision, at_answer, effects(), rereads, retained, closed)
    }).await
}

#[tokio::test(flavor = "multi_thread")]
async fn call_admitted_during_a_credential_retry_is_decided_by_the_result_of_that_read() {
    // The two runs of an operation differ only in what the held read answers at its release. All four close before any is judged.
    let mut failures = Vec::new();
    for operation in ["signIn", "register"] {
        for restored in [false, true] {
            let (witness, effects, seen) = call_during_a_held_retry(operation, restored).await;
            let (answer, account) = if restored { ("AlreadyAuthenticated", "original account") } else { ("storage", "withheld") };
            let expected = (false, answer.to_owned(), account, 0, true, (1, 0, 0), "closed");
            let run = format!("{operation}, original key {restored}");
            if !matches!(witness, "barrier" | "transport") { failures.push(format!("{run}: inconclusive, no witness of admission during the read: {witness}")); }
            if seen != expected { failures.push(format!("{run}: (answered while held, outcome, account, key reads after the held one, key unchanged, peer progress, close) {seen:?}, expected {expected:?}")); }
            if effects != [(0, 0); 3] { failures.push(format!("{run}: prohibited (transport attempts, store writes) while held, at answer, after close: {effects:?}")); }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

type HeldRun = (&'static str, [(usize, usize); 3], (bool, String, &'static str, usize, bool, (i64, usize, usize), &'static str));

/// `signIn`, or `register`, a Sessionless command of the same pending slot, over a saved login while one retry read of its key is held.
async fn call_during_a_held_retry(operation: &'static str, restored: bool) -> HeldRun {
    let keys = Peer::new();
    let (server_key, pin) = (keys.1.clone(), keys.2.clone());
    within(async {
        let vault = Arc::new(Vault::default());
        let (http, database, clock, directory) = signed_database_with(keys, vault.clone()).await;
        let original = database.session_status().expect("setup: status refused");
        database.close_database().await.expect("setup: signed close refused");
        drop(database);
        assert!(original.phase == SessionStanding::Active && original.identity.is_some(), "setup: the first login is not active");
        // Compared only, never formatted.
        let secret = vault.get().expect("setup: credential store refused");
        assert!(secret.is_some(), "setup: no saved key after the first close");
        let (attempts, writes) = (http.attempts.load(Ordering::SeqCst), vault.1.load(Ordering::SeqCst));
        let effects = || (http.attempts.load(Ordering::SeqCst) - attempts, vault.1.load(Ordering::SeqCst) - writes);
        let port = Arc::new(LockedPort::new(vault.clone()));
        let mut ports = signed_ports(http.clone(), server_key, pin, port.clone());
        let declared = EncryptedSessionOperation { path: "/register".into(), class: EncryptedOperationClass::Sessionless };
        ports.encrypted.as_mut().expect("setup: no encrypted config").endpoints.session_operations.insert("register".into(), declared);
        let config = Config { path: Some(directory.path().join("signed.sqlite").to_str().unwrap().to_owned()) };
        let reopened = OpenDatabase::new().open_with_clock(config, schema(), ports, clock, operations(), None).await.expect("setup: reopen over a failing store refused");
        reopened.set_online(true).await.expect("setup: online switch refused over a failing store");
        assert!(port.failed.load(Ordering::SeqCst) > 0, "setup: the port failed no read at open");

        let sink = reopened.online_sink().expect("setup: signal sink refused");
        let token = sink.register_foreground();
        sink.enter_background(token);
        let (mut entry, release) = port.hold_next_read();
        assert!(entry.try_recv().is_err(), "setup: the store was read before the foreground");
        sink.enter_foreground(token);
        entry.await.expect("setup: retry read signal lost");
        let reads = port.reads.load(Ordering::SeqCst);

        // Places are taken in this order, so the barrier enters its owner only after the call did. Its answer proves admission, nothing about publication.
        let (caller, witness) = (reopened.in_order(), reopened.in_order());
        let mut call = std::pin::pin!(caller.session_call(operation.into(), json!({"value":"account"}).to_string()));
        let mut barrier = std::pin::pin!(witness.session_call("unregistered".into(), "{}".into()));
        let mut early = None;
        // A started exchange can queue the barrier, so its transport entry is a witness of its own. The first login may have left a stored permit.
        let marker = async {
            loop {
                tokio::select! {
                    biased;
                    answer = &mut call, if early.is_none() => early = Some(answer),
                    _ = http.attempted.notified() => if effects().0 > 0 { break "transport" },
                    answer = &mut barrier => break if matches!(answer, Err(DbError::Invalid { .. })) { "barrier" } else { "another barrier answer" },
                }
            }
        };
        let admitted = tokio::time::timeout(Duration::from_secs(2), marker).await.unwrap_or("barrier unanswered");
        let (answered_early, held) = (early.is_some(), effects());
        release.send(restored).expect("setup: the held read is gone");
        // A safety bound: a correct answer needs no later signal. The accepted body and the error detail are dropped unread.
        let answer = match early {
            Some(answer) => Some(answer),
            None => tokio::time::timeout(Duration::from_secs(2), &mut call).await.ok(),
        };
        let decision = match answer {
            None => "unanswered".to_owned(),
            Some(Ok(_)) => "accepted".to_owned(),
            Some(Err(DbError::Storage { .. })) => "storage".to_owned(),
            Some(Err(DbError::Session { code, .. })) => format!("{code:?}"),
            Some(Err(_)) => "another error".to_owned(),
        };
        let at_answer = effects();
        let status = reopened.session_status().expect("outcome: status refused after the answer");
        let account = match (status.phase == SessionStanding::Active, status.identity) {
            (true, identity) if identity == original.identity => "original account",
            (false, None) => "withheld",
            _ => "another account state",
        };
        let closing = tokio::time::timeout(Duration::from_secs(2), reopened.close_database()).await;
        let closed = closing.map_or("unanswered", |result| if result.is_ok() { "closed" } else { "refused" });
        assert!(!port.expired.load(Ordering::SeqCst), "setup: the held read left before its release");
        let rereads = port.reads.load(Ordering::SeqCst) - reads;
        let retained = matches!(vault.get(), Ok(current) if current == secret);
        let progress = (http.peer.lock().unwrap().contract.last(), http.retired.lock().unwrap().len(), http.faults.lock().unwrap().len());
        (admitted, [held, at_answer, effects()], (answered_early, decision, account, rereads, retained, progress, closed))
    }).await
}

/// Hands one request to the test and leaves it unanswered until the release sender drops, the core drops the send or 6 s pass.
struct Unanswered(Mutex<Option<(tokio::sync::oneshot::Sender<String>, tokio::sync::oneshot::Receiver<()>)>>);

fn unanswered() -> (Arc<Unanswered>, tokio::sync::oneshot::Receiver<String>, tokio::sync::oneshot::Sender<()>) {
    let ((sent, request), (release, released)) = (tokio::sync::oneshot::channel(), tokio::sync::oneshot::channel());
    (Arc::new(Unanswered(Mutex::new(Some((sent, released))))), request, release)
}

#[async_trait::async_trait]
impl Transport for Unanswered {
    fn app_headers(&self) -> HashMap<String, String> { HashMap::new() }
    fn rotate_connections(&self) {}
    async fn send(&self, request: HttpRequest) -> RawOutcome {
        let first = self.0.lock().unwrap().take();
        if let Some((sent, released)) = first {
            let _ = sent.send(request.body);
            let _ = tokio::time::timeout(Duration::from_secs(6), released).await;
        }
        RawOutcome::Failed { failure: RawFailure::deadline() }
    }
    async fn open_cable(&self, _: String, _: HashMap<String, String>, _: u64, _: Arc<dyn CableEvents>) -> CableOutcome { CableOutcome::Failed { failure: RawFailure::deadline(), handshake_status: None } }
    async fn put(&self, _: PutTarget, _: PutFile, _: TransferIdentity, _: Arc<ByteProgress>) -> RawOutcome { RawOutcome::Failed { failure: RawFailure::deadline() } }
}

async fn close_outcome(database: Arc<Database>) -> &'static str {
    tokio::time::timeout(Duration::from_secs(2), database.close_database()).await.map_or("close unanswered within 2 s", |closed| if closed.is_ok() { "closed" } else { "close refused" })
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_implicit_enrollment_after_an_unanswered_first_one_is_refused_with_storage_over_a_failing_store() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        // Opens the sealed requests; it is the transport of the failing-store open only, so its attempts belong to that open.
        let peer = Arc::new(SignedPeer::new(peer));
        let directory = tempfile::tempdir().unwrap();
        let vault = Arc::new(Vault::default());
        let clock = TestClock::new(1_000);
        let open = |credentials: Arc<dyn CredentialStore>, executor: Arc<dyn Transport>| {
            let mut ports = signed_ports(peer.clone(), server_key.clone(), pin.clone(), credentials);
            ports.executor = Some(executor);
            ports.encrypted.as_mut().expect("setup: no encrypted config").endpoints.session_operations.insert("enroll".into(), EncryptedSessionOperation { path: "/enroll".into(), class: EncryptedOperationClass::Authenticated });
            let config = Config { path: Some(directory.path().join("enroll.sqlite").to_str().unwrap().to_owned()) };
            let clock = clock.clone();
            async move {
                let database = OpenDatabase::new().open_with_clock(config, schema(), ports, clock, operations(), None).await.ok()?;
                database.set_online(true).await.ok()?;
                Some(database)
            }
        };
        // Sensitive: compared only, never formatted. Errors and bodies are never printed either.
        let logical = |token: String| { let plain = peer.peer.lock().unwrap().open(&token); ["path", "requestId", "credential", "sequence", "body"].map(|key| plain[key].clone()) };
        let enroll = |database: Arc<Database>, value: &'static str| async move { database.session_call("enroll".into(), json!({ "value": value }).to_string()).await };
        let (held, request, release) = unanswered();
        let database = open(vault.clone(), held).await.expect("setup: first open or online switch refused");
        let first = tokio::spawn(enroll(database.clone(), "original"));
        let Ok(Ok(token)) = tokio::time::timeout(Duration::from_secs(2), request).await else { panic!("setup: no first request reached the transport within 2 s") };
        let original = logical(token);
        assert!(!first.is_finished(), "setup: the first enrollment was answered before the interruption");
        assert_eq!(close_outcome(database).await, "closed", "setup: close over the unanswered enrollment");
        drop(release);
        assert!(matches!(first.await, Ok(Err(_))), "setup: the interrupted enrollment did not end with an error");
        let secret = vault.get().ok().flatten();
        assert!(original[0] == "/enroll" && original[1].as_str().is_some_and(|id| !id.is_empty()), "setup: original path or request id");
        assert!(secret.as_deref().is_some_and(|secret| !secret.is_empty() && original[2] == secret), "setup: the original credential is not the one in the vault");
        assert!(original[3] == 1 && original[4] == json!({"value":"original"}), "setup: original sequence or payload");
        let writes = vault.1.load(Ordering::SeqCst);
        let kept = || (vault.1.load(Ordering::SeqCst) - writes, vault.get().ok().flatten() == secret);
        let port = Arc::new(LockedPort::new(vault.clone()));
        let database = open(port.clone(), peer.clone()).await.expect("setup: open or online switch refused over a failing store");
        let reads = port.failed.load(Ordering::SeqCst);
        assert!(reads > 0, "setup: the port failed no read at open");
        let decision = match tokio::time::timeout(Duration::from_secs(2), enroll(database.clone(), "second")).await {
            Err(_) => "no outcome within 2 s",
            Ok(Ok(_)) => "accepted",
            Ok(Err(DbError::Storage { .. })) => "storage",
            Ok(Err(_)) => "another error",
        };
        let closed = close_outcome(database).await;
        let refusal = (decision, closed, peer.attempts.load(Ordering::SeqCst), port.failed.load(Ordering::SeqCst) - reads, kept());
        // Nothing here panics, so a failed recovery cannot hide the second outcome.
        let (held, request, release) = unanswered();
        let recovery = match open(vault.clone(), held).await {
            None => ("open or online switch refused", "not opened"),
            Some(database) => {
                let replay = match tokio::time::timeout(Duration::from_secs(2), request).await {
                    Ok(Ok(token)) if logical(token.clone()) == original => "original request",
                    Ok(Ok(_)) => "different request",
                    _ => "no request reached the transport within 2 s",
                };
                (replay, close_outcome(database).await)
            }
        };
        drop(release);
        assert_eq!((refusal, recovery, kept()), (("storage", "closed", 0, 0, (0, true)), ("original request", "closed"), (0, true)),
            "(second enroll: outcome, close, transport attempts, store reads from the call through close, (store writes, key unchanged)), (healthy reopen: replay, close), (final store writes, key unchanged)");
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn numbered_create_document_fallback_keeps_the_original_pair() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("Draft", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Disk;
        let mut create = ActionDeclaration::new("create", RootShape::Upsert);
        (create.mutation, create.root) = (Some("CreateDraft".into()), Some("createDraft".into()));
        model.actions.push(create);
        let schema = json!({"models":[model],"operations":[]}).to_string();
        let document = "mutation CreateDraft($text: String!) { createDraft(text: $text) { __typename id text } }";
        let options = OpenOptions { operations: vec![OperationDefinition { name: "CreateDraft".into(), document: document.into() }] };
        let directory = tempfile::tempdir().unwrap();
        let config = Config { path: Some(directory.path().join("pair.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let ports = signed_ports(http.clone(), server_key, pin, Arc::new(Vault::default()));
        let database = OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), options, None).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let accepted = database.create(database.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: create refused");
        let confirmed = tokio::time::timeout(Duration::from_secs(2), database.confirmed(accepted, false)).await;
        database.close_database().await.expect("the database must close normally");
        drop(database);

        // One lock per statement. The requests hold keys, so only names, numbers and verdicts are formatted.
        let sent = http.sent.lock().unwrap().clone();
        let handoffs = http.handoffs.lock().unwrap().clone();
        let admitted = http.exchanges.lock().unwrap().iter().map(|one| (one.signed, one.document.clone(), one.variables.clone())).collect::<Vec<_>>();
        let cursor = http.peer.lock().unwrap().contract.last();
        let faults = http.faults.lock().unwrap().len();

        let row = confirmed.ok().and_then(Result::ok).and_then(|confirmed| confirmed.value).map(|value| (value.id, value.cells));
        assert_eq!(row, Some(("9".to_owned(), vec![Cell::Text { value: "stamped".into() }])), "outcome: confirmed row");
        assert_eq!(sent.iter().map(|plain| plain["sequence"].as_u64()).collect::<Vec<_>>(), [Some(1), Some(2), Some(2)], "outcome: numbers of sign-in and both forms");
        assert_eq!((handoffs.as_slice(), faults, cursor), (&FIRST[..], 0, 2), "outcome: (forms, faults, cursor)");
        assert_eq!(admitted, [(true, json!(document), json!({"text":"held"}))], "outcome: one execution");
        let (hash, full) = (&sent[1], &sent[2]);
        assert!(hash["body"]["query"].is_null() && full["body"]["query"] == document, "outcome: not the hash and then the original document");
        assert!([hash, full].iter().all(|plain| ["requestId", "responseKey", "credential"].iter().all(|field| plain[*field].as_str().is_some_and(|text| !text.is_empty()))), "outcome: an empty wire field");
        assert!(hash["credential"] == sent[0]["credential"], "outcome: not the original credential");
        // The document is the one allowed difference of the body; the issue time belongs to the envelope.
        let mut completed = full.clone();
        completed["body"].as_object_mut().expect("outcome: no body").remove("query");
        let differing = ["path", "audience", "kid", "requestId", "sequence", "credential", "responseKey", "body"].into_iter().filter(|field| hash[*field] != completed[*field]).collect::<Vec<_>>();
        assert_eq!(differing, Vec::<&str>::new(), "outcome: logical fields the fallback changed");
    }).await;
}

/// V772: a retained Never reader keeps one logical row through the swap of a temporary id and the commit after it.
#[tokio::test(flavor = "multi_thread")]
async fn retained_never_entity_reader_follows_a_created_row_to_its_server_id() {
    async fn draft_reader(database: &Database, id: &str) -> (Arc<ReadStream>, u64, i64, Vec<WireRow>) {
        let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Entity { model: "Draft".into(), id: id.into(), fetch: ReadFetch::Never });
        let Ok(ReadClaim::Claimed { reader }) = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await else { panic!("setup: the reader of {id} was not claimed") };
        let first = bounded("first value", stream.pull(reader)).await;
        let Ok(Some(ReadValue::Snapshot { revision, rows, .. })) = first else { panic!("setup: no first snapshot of {id}: {first:?}") };
        (stream, reader, revision, rows)
    }
    fn draft(id: &str, text: &str, note: Cell) -> Vec<(String, Vec<Cell>)> { vec![(id.into(), vec![Cell::Text { value: text.into() }, note])] }
    /// The retained reader: what it last accepted, and whether it took the one rewrite of the temporary id.
    struct Held { stream: Arc<ReadStream>, reader: u64, revision: i64, rows: Vec<WireRow>, temporary: String, swapped: bool }
    /// Takes deliveries until the held rows are `wanted`. The `publishable` rows are the set allowed at publication, after all edits of a delivery. The `intermediate` rows are allowed between edits only.
    async fn follow(held: &mut Held, publishable: &[Vec<(String, Vec<Cell>)>], intermediate: &[Vec<(String, Vec<Cell>)>], wanted: &[(String, Vec<Cell>)]) {
        while row_contents(&held.rows) != wanted {
            let value = bounded("next value", held.stream.pull(held.reader)).await.unwrap_or_else(|late| panic!("inconclusive: {late}, holding {:?}", held.rows));
            let (kind, revision, edits, snapshot) = match value {
                Some(ReadValue::Delta { base, revision, edits, .. }) => {
                    assert_eq!(base, held.revision, "delta on a base the reader never accepted: {edits:?}, holding {:?}", held.rows);
                    ("delta", revision, edits, None)
                }
                Some(ReadValue::Snapshot { revision, rows, edits, .. }) => ("snapshot", revision, edits, Some(rows)),
                Some(ReadValue::State { .. }) => continue,
                other => panic!("the retained reader lost the row: got {other:?}, holding {:?}", held.rows),
            };
            assert!(revision >= held.revision, "{kind} goes back from revision {} to {revision}: {edits:?}", held.revision);
            let mut rows = held.rows.clone();
            for edit in &edits {
                rows = match edit {
                    RowEdit::Rewrite { index, row, temporary: Some(old) } => {
                        assert!(!held.swapped && old == &held.temporary && row.id == "9", "{kind} has an unaccounted identity rewrite: {edit:?}, holding {rows:?}, snapshot rows {snapshot:?}");
                        assert!(*index == 0 && rows.len() == 1 && rows[0].id == held.temporary, "{kind} rewrites a row the reader does not hold: {edit:?}, holding {rows:?}, snapshot rows {snapshot:?}");
                        held.swapped = true;
                        vec![row.clone()]
                    }
                    other => apply(rows.clone(), std::slice::from_ref(other)).unwrap_or_else(|| panic!("{kind} edit does not apply: {edit:?}, holding {rows:?}, snapshot rows {snapshot:?}")),
                };
                let id = if held.swapped { "9" } else { held.temporary.as_str() };
                assert!(rows.len() == 1 && rows[0].id == id && (publishable.contains(&row_contents(&rows)) || intermediate.contains(&row_contents(&rows))), "{kind} lost or replaced the retained row: {edit:?} left {rows:?}, snapshot rows {snapshot:?}");
            }
            if let Some(snapshot) = &snapshot {
                assert_eq!(snapshot, &rows, "snapshot rows (left) differ from its edits applied to the held rows (right): {edits:?}");
            }
            assert!(publishable.contains(&row_contents(&rows)),"{kind} publishes a torn row: {rows:?}, holding {:?}", held.rows);
            assert!(rows[0].revision <= revision, "{kind} at revision {revision} carries a row of a later one: {rows:?}");
            // A row version names its last committed change. Equal delivery revisions stay legal only for an unchanged row.
            if row_contents(&rows) != row_contents(&held.rows) || rows[0].revision != held.rows[0].revision {
                assert!(revision > held.revision, "{kind} shows a new commit at the accepted revision {revision}: {edits:?}, holding {:?}", held.rows);
                assert!(rows[0].revision > held.rows[0].revision, "{kind} changes the row without advancing its revision: {rows:?}, holding {:?}", held.rows);
            }
            (held.revision, held.rows) = (revision, rows);
        }
    }

    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut note = FieldSpec::scalar("note", ScalarKind::Str);
        (note.nullable, note.optional, note.merge) = (true, true, Some(crate::schema::MergeRule::Local));
        let mut model = ModelSpec::new("Draft", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str), note]);
        model.storage = Storage::Disk;
        let mut create = ActionDeclaration::new("create", RootShape::Upsert);
        (create.mutation, create.root) = (Some("CreateDraft".into()), Some("createDraft".into()));
        model.actions.push(create);
        let schema = json!({"models":[model],"operations":[]}).to_string();
        let document = "mutation CreateDraft($text: String!) { createDraft(text: $text) { __typename id text } }";
        let options = OpenOptions { operations: vec![OperationDefinition { name: "CreateDraft".into(), document: document.into() }] };
        let directory = tempfile::tempdir().unwrap();
        let config = Config { path: Some(directory.path().join("swap.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let ports = signed_ports(http.clone(), server_key, pin, Arc::new(Vault::default()));
        let database = OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), options, None).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let epoch = database.session_epoch();

        // Offline until the retained reader holds the temporary row, so the server cannot assign an id before that.
        database.set_online(false).await.expect("setup: offline switch refused");
        let accepted = database.create(epoch, "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: create refused");
        let temporary = accepted.optimistic_value.as_ref().expect("setup: the create showed no row").id.clone();
        assert!(temporary.starts_with(crate::identity::TEMP_ID_PREFIX), "setup: not a temporary id: {temporary}");
        let (stream, reader, revision, rows) = draft_reader(&database, &temporary).await;
        assert_eq!(row_contents(&rows), draft(&temporary, "held", Cell::Null), "setup: retained snapshot before the server");
        let mut retained = Held { stream, reader, revision, rows, temporary: temporary.clone(), swapped: false };
        assert!(http.handoffs.lock().unwrap().is_empty(), "setup: the create reached the server before the retained snapshot");

        database.set_online(true).await.expect("online switch refused");
        let confirmed = tokio::time::timeout(Duration::from_secs(2), database.confirmed(accepted, false)).await.expect("inconclusive: no confirmation").expect("create not confirmed");
        assert_eq!(confirmed.value.map(|row| (row.id, row.cells)), draft("9", "stamped", Cell::Null).pop(), "confirmed row");
        let stored = database.read_row(epoch, "Draft".into(), "9".into()).await.expect("stored read refused");
        assert_eq!(stored.as_ref().map(|row| (row.id.clone(), row.cells.clone())), draft("9", "stamped", Cell::Null).pop(), "committed row");
        let stored_revision = stored.map(|row| row.revision);

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert_eq!(http.exchanges.lock().unwrap().len(), 1, "setup: one execution of the create");

        // The commit is observed above. A value that drops the row is a lost identity; no value at all proves neither.
        let swapped = draft("9", "stamped", Cell::Null);
        follow(&mut retained, &[draft(&temporary, "held", Cell::Null), swapped.clone()], &[draft("9", "held", Cell::Null)], &swapped).await;
        assert_eq!(retained.rows.first().map(|row| row.revision), stored_revision, "row revision after the swap, held (left) against stored (right)");

        // The retained reader alone takes the next commit: no other subscription is open that could repair it.
        database.set_local(epoch, "Draft".into(), "9".into(), "note".into(), json!("later").to_string()).await.expect("local write refused");
        let later = draft("9", "stamped", Cell::Text { value: "later".into() });
        let stored = database.read_row(epoch, "Draft".into(), "9".into()).await.expect("stored read refused");
        assert_eq!(stored.as_ref().map(|row| (row.id.clone(), row.cells.clone())), later.first().cloned(), "row after the local write");
        follow(&mut retained, &[swapped, later.clone()], &[], &later).await;
        assert_eq!(retained.rows.first().map(|row| row.revision), stored.map(|row| row.revision), "row revision after the local write, held (left) against stored (right)");

        // Readers opened afterwards resolve by lookup.
        let (_alias, _, _, alias_rows) = draft_reader(&database, &temporary).await;
        assert_eq!(row_contents(&alias_rows), later, "new reader of the temporary id");
        let (_fresh, _, _, fresh_rows) = draft_reader(&database, "9").await;
        assert_eq!(row_contents(&fresh_rows), later, "new reader of the server id");

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert_eq!(http.exchanges.lock().unwrap().len(), 1, "one execution of the create");
        database.close_database().await.expect("the database must close normally");
    }).await;
}

/// The peer decides and executes each request; the reply to the first full document is then lost. With `unwind` the
/// transport call panics in place of that reply, after an explicit release only, and sets the flag just before it.
struct LostDocumentReply { peer: Arc<SignedPeer>, hold: Mutex<Option<(tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>>, unwind: Option<Arc<AtomicBool>> }

#[async_trait::async_trait]
impl Transport for LostDocumentReply {
    fn app_headers(&self) -> HashMap<String, String> { self.peer.app_headers() }
    fn rotate_connections(&self) {}
    async fn send(&self, request: HttpRequest) -> RawOutcome {
        let answer = self.peer.send(request).await;
        if self.peer.handoffs.lock().unwrap().last() != Some(&"document") { return answer; }
        let held = self.hold.lock().unwrap().take();
        let Some((arrived, released)) = held else { return answer };
        let _ = arrived.send(());
        let released = tokio::time::timeout(Duration::from_secs(6), released).await;
        if let (Some(injected), Ok(Ok(()))) = (&self.unwind, released) {
            injected.store(true, Ordering::SeqCst);
            panic!("injected: the transport executor is lost after the execution");
        }
        RawOutcome::Failed { failure: RawFailure::deadline() }
    }
    async fn open_cable(&self, url: String, headers: HashMap<String, String>, timeout: u64, events: Arc<dyn CableEvents>) -> CableOutcome { self.peer.open_cable(url, headers, timeout, events).await }
    async fn put(&self, target: PutTarget, file: PutFile, identity: TransferIdentity, progress: Arc<ByteProgress>) -> RawOutcome { self.peer.put(target, file, identity, progress).await }
}

async fn queued(database: &Database) -> Vec<OperationInfo> {
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
    let Ok(ReadClaim::Claimed { reader }) = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await else { panic!("setup: the queue was not claimed") };
    let Ok(Some(ReadValue::Operations { items, .. })) = bounded("queue", stream.pull(reader)).await else { panic!("setup: no first queue value") };
    items
}

#[tokio::test(flavor = "multi_thread")]
async fn discard_of_an_executed_unanswered_create_is_in_flight_after_offline_reopen() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("Draft", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Disk;
        let mut create = ActionDeclaration::new("create", RootShape::Upsert);
        (create.mutation, create.root) = (Some("CreateDraft".into()), Some("createDraft".into()));
        model.actions.push(create);
        let schema = json!({"models":[model],"operations":[]}).to_string();
        let document = "mutation CreateDraft($text: String!) { createDraft(text: $text) { __typename id text } }";
        let (directory, http, vault) = (tempfile::tempdir().unwrap(), Arc::new(SignedPeer::new(peer)), Arc::new(Vault::default()));
        let open = |executor: Arc<dyn Transport>| {
            let config = Config { path: Some(directory.path().join("discard.sqlite").to_str().unwrap().to_owned()) };
            let mut ports = signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
            ports.executor = Some(executor);
            let options = OpenOptions { operations: vec![OperationDefinition { name: "CreateDraft".into(), document: document.into() }] };
            let schema = schema.clone();
            async move { OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), options, None).await.expect("setup: signed open refused") }
        };

        let ((arrived, arrival), (release, released)) = (tokio::sync::oneshot::channel(), tokio::sync::oneshot::channel());
        let database = open(Arc::new(LostDocumentReply { peer: http.clone(), hold: Mutex::new(Some((arrived, released))), unwind: None })).await;
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let accepted = database.create(database.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: create refused");
        tokio::time::timeout(Duration::from_secs(2), arrival).await.expect("setup: no full document within 2 s").expect("setup: arrival signal lost");
        assert_eq!(close_outcome(database).await, "closed", "setup: close over the unanswered full document");
        drop(release);
        let admitted = || http.exchanges.lock().unwrap().iter().map(|one| (one.signed, one.document.clone(), one.variables.clone())).collect::<Vec<_>>();
        let sent = || (http.handoffs.lock().unwrap().clone(), http.attempts.load(Ordering::SeqCst));
        assert_eq!(admitted(), [(true, json!(document), json!({"text":"held"}))], "setup: the full document did not execute once");
        assert_eq!(sent(), (FIRST.to_vec(), 3), "setup: (forms, attempts) before the reopen");

        // Offline: `set_online` is never called on this open.
        let database = open(http.clone()).await;
        let before = queued(&database).await;
        assert!(before.len() == 1 && accepted.operation == Some(before[0].seq), "setup: the reopened queue does not hold the original create");
        let discarded = tokio::time::timeout(Duration::from_secs(2), database.discard(database.session_epoch(), "Draft".into(), before[0].row_id.clone(), None)).await;
        let decision = match discarded {
            Err(_) => "no outcome within 2 s",
            Ok(Ok(())) => "accepted",
            Ok(Err(DbError::InFlight { .. })) => "in flight",
            Ok(Err(DbError::NotFound { .. })) => "not found",
            Ok(Err(_)) => "another refusal",
        };
        let after = queued(&database).await;
        assert_eq!(close_outcome(database).await, "closed", "cleanup: close after discard");

        assert_eq!(sent(), (FIRST.to_vec(), 3), "setup: an offline open or discard reached the transport");
        assert_eq!((decision, after.len(), after == before), ("in flight", 1, true), "outcome: (discard, queued operations, queue unchanged)");
    }).await;
}

/// Records the request line of every call. The reply of the first GraphQL call that reaches the peer is held after the
/// peer decided it, and delivered on release; `expired` records a hold the test did not release.
struct HeldReply { peer: Arc<SignedPeer>, hold: Mutex<Option<(tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>>, lines: Mutex<Vec<String>>, expired: AtomicBool }

#[async_trait::async_trait]
impl Transport for HeldReply {
    fn app_headers(&self) -> HashMap<String, String> { self.peer.app_headers() }
    fn rotate_connections(&self) {}
    async fn send(&self, request: HttpRequest) -> RawOutcome {
        self.lines.lock().unwrap().push(format!("{} {}", request.method, request.url));
        let before = self.peer.handoffs.lock().unwrap().len();
        let answer = self.peer.send(request).await;
        if self.peer.handoffs.lock().unwrap().len() == before { return answer; }
        let held = self.hold.lock().unwrap().take();
        let Some((arrived, mut released)) = held else { return answer };
        let _ = arrived.send(());
        // The receiver outlives the flag, so a release refused without the flag means the caller dropped this call.
        if !matches!(tokio::time::timeout(Duration::from_secs(4), &mut released).await, Ok(Ok(()))) { self.expired.store(true, Ordering::SeqCst); }
        answer
    }
    async fn open_cable(&self, url: String, headers: HashMap<String, String>, timeout: u64, events: Arc<dyn CableEvents>) -> CableOutcome { self.peer.open_cable(url, headers, timeout, events).await }
    async fn put(&self, target: PutTarget, file: PutFile, identity: TransferIdentity, progress: Arc<ByteProgress>) -> RawOutcome { self.peer.put(target, file, identity, progress).await }
}

/// The first value of a new stream. A refused claim or a late value is returned, so the caller keeps what it has seen.
async fn first_value(database: &Database, request: ReadRequest) -> Result<Option<ReadValue>, String> {
    let stream = database.subscribe_values(database.session_epoch(), request);
    let Ok(ReadClaim::Claimed { reader }) = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await else { return Err("the claim was not granted".into()) };
    bounded("first value", stream.pull(reader)).await
}

/// Every `Draft` row of a new list, in id order.
async fn listed_drafts(database: &Database) -> Result<Vec<(String, Vec<Cell>)>, String> {
    let query = QuerySpec { model: "Draft".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
    match first_value(database, ReadRequest::List { query }).await {
        Ok(Some(ReadValue::Snapshot { rows, .. })) => Ok(row_contents(&rows)),
        other => Err(format!("{other:?}")),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn executed_create_survives_offline_reopen_after_its_transport_executor_is_lost() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("Draft", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Disk;
        let mut create = ActionDeclaration::new("create", RootShape::Upsert);
        (create.mutation, create.root) = (Some("CreateDraft".into()), Some("createDraft".into()));
        model.actions.push(create);
        let schema = json!({"models":[model],"operations":[]}).to_string();
        let document = "mutation CreateDraft($text: String!) { createDraft(text: $text) { __typename id text } }";
        let (directory, http, vault) = (tempfile::tempdir().unwrap(), Arc::new(SignedPeer::new(peer)), Arc::new(Vault::default()));
        let open = |executor: Arc<dyn Transport>| {
            let config = Config { path: Some(directory.path().join("lost.sqlite").to_str().unwrap().to_owned()) };
            let mut ports = signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
            ports.executor = Some(executor);
            let options = OpenOptions { operations: vec![OperationDefinition { name: "CreateDraft".into(), document: document.into() }] };
            let schema = schema.clone();
            async move { OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), options, None).await }
        };
        let admitted = || http.exchanges.lock().unwrap().iter().map(|one| (one.signed, one.document.clone(), one.variables.clone())).collect::<Vec<_>>();
        let sent = || (http.handoffs.lock().unwrap().clone(), http.attempts.load(Ordering::SeqCst));

        let ((arrived, arrival), (release, released)) = (tokio::sync::oneshot::channel(), tokio::sync::oneshot::channel());
        let injected = Arc::new(AtomicBool::new(false));
        let database = open(Arc::new(LostDocumentReply { peer: http.clone(), hold: Mutex::new(Some((arrived, released))), unwind: Some(injected.clone()) })).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let accepted = database.create(database.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: create refused");
        tokio::time::timeout(Duration::from_secs(2), arrival).await.expect("setup: no full document within 2 s").expect("setup: arrival signal lost");

        // Executed, not answered: the state that the loss must not change.
        let temporary = accepted.optimistic_value.as_ref().expect("setup: the create showed no row").id.clone();
        let row = database.read_row(database.session_epoch(), "Draft".into(), temporary.clone()).await.expect("setup: row read refused").map(|row| (row.id, row.cells));
        assert_eq!(row, Some((temporary.clone(), vec![Cell::Text { value: "held".into() }])), "setup: the optimistic row before the loss");
        let entries = |items: &[OperationInfo]| items.iter().map(|one| (one.seq, one.row_id.clone(), one.key.clone(), one.model.clone(), one.action.clone())).collect::<Vec<_>>();
        let original = entries(&queued(&database).await);
        assert!(original.len() == 1 && accepted.operation == Some(original[0].0) && original[0].1 == temporary && !original[0].2.is_empty() && original[0].3 == "Draft" && original[0].4 == "create", "setup: the queue does not hold the original create");
        let account = database.session_status().expect("setup: status refused");
        assert_eq!(account.phase, SessionStanding::Active, "setup: no active account");
        assert_eq!(admitted(), [(true, json!(document), json!({"text":"held"}))], "setup: the full document did not execute once");
        assert_eq!(sent(), (FIRST.to_vec(), 3), "setup: (forms, attempts) before the loss");
        // Plain requests hold secrets: compare them, never format them.
        let requests = http.sent.lock().unwrap().clone();
        let filled = ["requestId", "credential", "responseKey"].iter().all(|field| requests[2][*field].as_str().is_some_and(|text| !text.is_empty()));
        assert!(filled && requests[2]["method"] == "POST" && requests[2]["sequence"] == 2 && requests[2]["credential"] == requests[0]["credential"] && requests[2]["body"]["query"] == document, "setup: binding of the executed document request");
        let one_pair = ["method", "path", "audience", "kid", "requestId", "sequence", "credential", "responseKey"].iter().all(|field| requests[1][*field] == requests[2][*field]);
        assert!(one_pair && requests[1]["body"]["query"].is_null() && requests[2]["path"] == "/graphql", "setup: the hash and the document form do not carry one pair on one route");
        let line = http.exchanges.lock().unwrap()[0].line.clone();
        assert_eq!(line, "POST https://peer.test/graphql", "setup: route of the executed document request");
        assert!(account.identity.is_some() && temporary.starts_with(crate::identity::TEMP_ID_PREFIX) && temporary != "9", "setup: no active identity or no distinct temporary id");

        let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
        let Ok(ReadClaim::Claimed { reader }) = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await else { panic!("setup: the queue was not claimed") };
        let first = bounded("queue", stream.pull(reader)).await;
        assert!(matches!(first, Ok(Some(ReadValue::Operations { .. }))), "setup: no first queue value");
        release.send(()).expect("setup: the transport call left its hold early");
        // No close is called before this end, so the database stopped by itself after the injected loss.
        let mut queue_length = None;
        let ended = loop {
            match bounded("end after the loss", stream.pull(reader)).await {
                Ok(Some(ReadValue::Operations { items, .. })) => queue_length = Some(items.len()),
                Ok(Some(ReadValue::Ended { cause })) => break cause,
                other => panic!("inconclusive, not a product verdict: no end of the queue stream after the loss, injected {}, last queue length {queue_length:?}, (forms, attempts) {:?}: {other:?}", injected.load(Ordering::SeqCst), sent()),
            }
        };
        assert!(injected.load(Ordering::SeqCst), "setup: the queue stream ended without the injected failure");
        assert_eq!(ended, EndCause::Closed, "outcome: terminal cause of the queue stream after the injected failure");
        let stopped = database.session_status().map(|status| status.phase);
        assert!(matches!(stopped, Err(DbError::Closed { .. })), "outcome: session status after the end of the stream, before cleanup: {stopped:?}");
        assert_eq!(close_outcome(database).await, "closed", "cleanup: close after the loss");

        // Offline on the same file and vault: `set_online` and sign-in are never called on this open.
        let ((replay_arrived, replay_arrival), (replay_release, replay_released)) = (tokio::sync::oneshot::channel(), tokio::sync::oneshot::channel());
        let replay = Arc::new(HeldReply { peer: http.clone(), hold: Mutex::new(Some((replay_arrived, replay_released))), lines: Mutex::default(), expired: AtomicBool::new(false) });
        let database = open(replay.clone()).await.unwrap_or_else(|error| panic!("outcome: offline reopen refused: {error:?}"));
        let status = database.session_status().map(|status| (status.phase, status.identity == account.identity)).map_err(|error| format!("{error:?}"));
        let kept = database.read_row(database.session_epoch(), "Draft".into(), temporary.clone()).await.map(|row| row.map(|row| (row.id, row.cells))).map_err(|error| format!("{error:?}"));
        let shown = match first_value(&database, ReadRequest::Operations).await {
            Ok(Some(ReadValue::Operations { items, .. })) => Ok(items),
            other => Err(format!("{other:?}")),
        };
        let items = shown.as_deref().unwrap_or_default();
        let state = items.iter().map(|one| (one.status, one.attempts, one.error.clone(), one.blocked_by)).collect::<Vec<_>>();
        // Waiting to be sent or being sent, with no failure and no block. Which of the two is not asserted.
        let unharmed = items.iter().all(|one| matches!(one.status, crate::ffi::OperationQueueStatus::Pending | crate::ffi::OperationQueueStatus::Sending) && one.error.is_none() && one.blocked_by.is_none());
        let queue_length = shown.as_ref().map(Vec::len).map_err(String::clone);
        let offline = (status, queue_length, entries(items) == original, kept, unharmed, sent());
        // Printed as observed, so a later hang or panic keeps it. No entry of the queue is formatted: it holds its key.
        eprintln!("offline (account, queue length, same operation, row, unharmed, sends): {offline:?}; (status, attempts, error, blocked by): {state:?}");

        // Settlement is the publication of an empty queue after the online switch; its stream holds the queue first.
        let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
        let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await;
        let reader = match claim { Ok(ReadClaim::Claimed { reader }) => Some(reader), _ => None };
        let snapshot = match reader { Some(reader) => bounded("queue before online", stream.pull(reader)).await, None => Err("the claim was not granted".into()) };
        let positive = matches!(&snapshot, Ok(Some(ReadValue::Operations { items, .. })) if entries(items) == original);
        let unread = match &snapshot { Ok(Some(ReadValue::Operations { .. })) => None, other => Some(format!("{other:?}")) };
        let before_online = (positive, sent(), replay.lines.lock().unwrap().len());
        let switched = database.set_online(true).await.map_err(|error| format!("{error:?}"));

        // The peer has decided the replay and its reply has not been delivered. The exchange is judged before any sample.
        let arrived = matches!(tokio::time::timeout(Duration::from_secs(2), replay_arrival).await, Ok(Ok(())));
        // Names of the fields of the replay that differ from the executed request. Values hold secrets.
        let changed = || http.sent.lock().unwrap().get(3).map(|replay| ["method", "path", "audience", "kid", "requestId", "sequence", "credential", "responseKey", "body"].into_iter().filter(|field| requests[2][*field] != replay[*field]).collect::<Vec<_>>());
        let held_changed = changed();
        let held_faults = http.faults.lock().unwrap().len();
        let held_executions = admitted().len();
        let held_forms = http.handoffs.lock().unwrap().clone();
        let held_lines = replay.lines.lock().unwrap().clone();
        let exchange_valid = held_changed == Some(Vec::new()) && held_faults == 0 && held_executions == 1 && held_forms == ["hash", "document", "document"] && held_lines == ["POST https://peer.test/graphql"];
        let held_queue = match first_value(&database, ReadRequest::Operations).await {
            Ok(Some(ReadValue::Operations { items, .. })) => Ok((items.len(), entries(&items) == original)),
            other => Err(format!("{other:?}")),
        };
        let held_rows = listed_drafts(&database).await;
        let held_account = database.session_status().map(|status| (status.phase, status.identity == account.identity)).map_err(|error| format!("{error:?}"));
        let released_by_test = replay_release.send(()).is_ok();
        let expired = replay.expired.load(Ordering::SeqCst);
        // Only a valid hold makes the samples above a verdict on the held state.
        let hold = if held_faults != 0 { "invalid peer exchange: the peer refused a request" }
            else if !arrived { "missing: no reply of the replay was held within 2 s" }
            else if expired { "expired before the release" }
            else if !released_by_test { "dropped: the transport call ended before the release" }
            else if !exchange_valid { "invalid peer exchange: the replay is not the executed request sent once more" }
            else { "valid" };
        let held = hold == "valid";
        eprintln!("before online (same queue, sends, transport entries): {before_online:?}, unread {unread:?}; online call: {switched:?}");
        eprintln!("hold: {hold} (arrived {arrived}, released by the test {released_by_test}, expired {expired}); exchange (changed, faults, executions, forms, lines): ({held_changed:?}, {held_faults}, {held_executions}, {held_forms:?}, {held_lines:?})");
        eprintln!("samples, a held-state verdict only when the hold is valid: queue (length, same) {held_queue:?}; rows {held_rows:?}; account {held_account:?}");
        let settlement = loop {
            let Some(reader) = reader else { break Err("the claim was not granted".to_owned()) };
            match bounded("settlement", stream.pull(reader)).await {
                Ok(Some(ReadValue::Operations { items, .. })) if items.is_empty() => break Ok(()),
                Ok(Some(ReadValue::Operations { .. })) => {}
                other => break Err(format!("inconclusive: {other:?}")),
            }
        };
        let server = database.read_row(database.session_epoch(), "Draft".into(), "9".into()).await.map(|row| row.map(|row| (row.id, row.cells))).map_err(|error| format!("{error:?}"));
        let rows = listed_drafts(&database).await;
        let queue_after = match first_value(&database, ReadRequest::Operations).await {
            Ok(Some(ReadValue::Operations { items, .. })) => Ok(items.len()),
            other => Err(format!("{other:?}")),
        };
        let account_after_settlement = database.session_status().map(|status| (status.phase, status.identity == account.identity)).map_err(|error| format!("{error:?}"));
        let connected_close = close_outcome(database).await;

        let changed = changed();
        let cursor = http.peer.lock().unwrap().contract.last();
        let faults = http.faults.lock().unwrap().len();
        let exchanged = (admitted().len(), sent(), cursor, faults);
        let lines = replay.lines.lock().unwrap().clone();

        // Third open of the same file and vault, offline: whether what the connected handle showed persists. No write, no sign-in.
        let persisted = if connected_close != "closed" { Err("not reopened: the connected handle did not close".to_owned()) } else {
            match open(http.clone()).await {
                Err(error) => Err(format!("open refused: {error:?}")),
                Ok(database) => {
                    let status = database.session_status().map(|status| (status.phase, status.identity == account.identity)).map_err(|error| format!("{error:?}"));
                    let server = database.read_row(database.session_epoch(), "Draft".into(), "9".into()).await.map(|row| row.map(|row| (row.id, row.cells))).map_err(|error| format!("{error:?}"));
                    let rows = listed_drafts(&database).await;
                    let pending = match first_value(&database, ReadRequest::Operations).await {
                        Ok(Some(ReadValue::Operations { items, .. })) => Ok(items.iter().map(|one| (one.seq, one.status, one.attempts, one.error.clone(), one.blocked_by)).collect::<Vec<_>>()),
                        other => Err(format!("{other:?}")),
                    };
                    Ok((status, server, rows, pending, close_outcome(database).await))
                }
            }
        };
        let through_close = (admitted().len(), sent());
        let stamped = ("9".to_owned(), vec![Cell::Text { value: "stamped".into() }]);
        let same_account = (SessionStanding::Active, true);
        let forms = vec!["hash", "document", "document"];
        // Every failed name is reported. The list orders no events.
        let checks = [
            ("offline reopen", offline == (Ok(same_account), Ok(1), true, Ok(row.clone()), true, (FIRST.to_vec(), 3))),
            ("before the online call", before_online == (true, (FIRST.to_vec(), 3), 0)),
            ("online call", switched == Ok(())),
            ("replay reply held", arrived),
            ("release without expiry", released_by_test && !expired),
            ("peer exchange while held", exchange_valid),
            ("queue while held", !held || held_queue == Ok((1, true))),
            ("collection while held", !held || held_rows == Ok(row.into_iter().collect())),
            ("account while held", !held || held_account == Ok(same_account)),
            ("settlement", settlement == Ok(())),
            ("server row", server == Ok(Some(stamped.clone()))),
            ("all rows", rows == Ok(vec![stamped.clone()])),
            ("queue after the rows", queue_after == Ok(0)),
            ("account after settlement", account_after_settlement == Ok(same_account)),
            ("replay route and binding", lines == ["POST https://peer.test/graphql"] && changed == Some(Vec::new())),
            ("executions, sends, cursor, faults", exchanged == (1, (forms.clone(), 4), 2, 0)),
            ("close of the connected handle", connected_close == "closed"),
            ("third open", persisted == Ok((Ok(same_account), Ok(Some(stamped.clone())), Ok(vec![stamped]), Ok(Vec::new()), "closed"))),
            ("executions and sends through close", through_close == (1, (forms, 4))),
        ];
        let failed = checks.iter().filter(|(_, held)| !held).map(|(name, _)| *name).collect::<Vec<_>>();
        assert_eq!(failed, Vec::<&str>::new(), "outcome: failed checks.
offline (account, queue length, same operation, row, unharmed, sends): {offline:?}; (status, attempts, error, blocked by): {state:?}
before online (same queue, sends, transport entries): {before_online:?}, unread {unread:?}; online call: {switched:?}
hold: {hold} (arrived {arrived}, released by the test {released_by_test}, expired {expired}); exchange (changed, faults, executions, forms, lines): ({held_changed:?}, {held_faults}, {held_executions}, {held_forms:?}, {held_lines:?})
samples, a held-state verdict only when the hold is valid: queue (length, same) {held_queue:?}; rows {held_rows:?}; account {held_account:?}
settlement: {settlement:?}; server row {server:?}; all rows {rows:?}; queue length {queue_after:?}; account {account_after_settlement:?}
replay: lines {lines:?}, changed fields {changed:?}; (executions, sends, cursor, faults) {exchanged:?}; close {connected_close}
third open: {persisted:?}; through close: {through_close:?}");
    }).await;
}

/// V920: a create whose hash misses has two possible sends, the hash and the full document. The public count states both
/// while the document reply is held and after an orderly close and offline reopen. The sign-in is not one of them.
#[tokio::test(flavor = "multi_thread")]
async fn hash_miss_create_counts_two_sends_during_the_held_document_and_after_offline_reopen() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("Draft", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Disk;
        let mut create = ActionDeclaration::new("create", RootShape::Upsert);
        (create.mutation, create.root) = (Some("CreateDraft".into()), Some("createDraft".into()));
        model.actions.push(create);
        let schema = json!({"models":[model],"operations":[]}).to_string();
        let document = "mutation CreateDraft($text: String!) { createDraft(text: $text) { __typename id text } }";
        let (directory, http, vault) = (tempfile::tempdir().unwrap(), Arc::new(SignedPeer::new(peer)), Arc::new(Vault::default()));
        let open = |executor: Arc<dyn Transport>| {
            let config = Config { path: Some(directory.path().join("count.sqlite").to_str().unwrap().to_owned()) };
            let mut ports = signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
            ports.executor = Some(executor);
            let options = OpenOptions { operations: vec![OperationDefinition { name: "CreateDraft".into(), document: document.into() }] };
            let schema = schema.clone();
            async move { OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), options, None).await }
        };
        // Queue entries hold their key: the identities are compared only, the counts alone are formatted.
        let sample = |database: Arc<Database>| async move {
            match first_value(&database, ReadRequest::Operations).await {
                Ok(Some(ReadValue::Operations { items, .. })) => Ok((items.iter().map(|one| (one.seq, one.row_id.clone(), one.key.clone(), one.model.clone(), one.action.clone())).collect::<Vec<_>>(), items.iter().map(|one| one.attempts).collect::<Vec<_>>())),
                other => Err(format!("{other:?}")),
            }
        };
        let account = |database: &Database| database.session_status().map(|status| (status.phase, status.identity)).map_err(|error| format!("{error:?}"));
        let sends = || (http.handoffs.lock().unwrap().clone(), http.attempts.load(Ordering::SeqCst));

        let ((arrived, arrival), (release, released)) = (tokio::sync::oneshot::channel(), tokio::sync::oneshot::channel());
        let database = open(Arc::new(LostDocumentReply { peer: http.clone(), hold: Mutex::new(Some((arrived, released))), unwind: None })).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let accepted = database.create(database.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: create refused");
        let arrived = matches!(tokio::time::timeout(Duration::from_secs(2), arrival).await, Ok(Ok(())));
        let held = sample(database.clone()).await;
        // The receiver lives as long as the hold: still open after the sample means neither expired nor dropped before it.
        let still_held = !release.is_closed();
        let verified = account(&database);
        let during_hold = sends();
        let first_close = close_outcome(database).await;
        drop(release);

        // Offline on the same file and vault: `set_online` and sign-in are never called on this open.
        let database = open(http.clone()).await.expect("setup: offline reopen refused");
        let restored_account = account(&database);
        let restored = sample(database.clone()).await;
        let second_close = close_outcome(database).await;
        let through_close = sends();

        assert!(arrived && still_held, "invalid hold, no count verdict: (full document held, still held after the sample) = ({arrived}, {still_held})");
        assert_eq!((first_close, second_close), ("closed", "closed"), "cleanup: close over the held reply, close after the reopen");
        // Opened requests hold secrets: only the verdict is formatted.
        let bound = match http.sent.lock().unwrap().as_slice() {
            [login, hash, full] => ["method", "path", "audience", "kid", "requestId", "sequence", "credential", "responseKey"].iter().all(|field| !hash[*field].is_null() && hash[*field] == full[*field])
                && hash["credential"] == login["credential"] && hash["body"]["query"].is_null() && full["body"]["query"] == document && hash["body"]["variables"] == full["body"]["variables"],
            _ => false,
        };
        let executed = http.exchanges.lock().unwrap().iter().map(|one| (one.signed, one.document.clone(), one.variables.clone())).collect::<Vec<_>>();
        assert!(bound, "setup: not one authenticated binding carried by the hash and then the full document");
        assert_eq!((executed, http.faults.lock().unwrap().len()), (vec![(true, json!(document), json!({"text":"held"}))], 0), "setup: (executions, peer faults)");
        assert_eq!((during_hold, through_close), ((FIRST.to_vec(), 3), (FIRST.to_vec(), 3)), "setup: (forms, transport calls with the sign-in) during the hold and through offline cleanup");
        assert!(matches!(&verified, Ok((SessionStanding::Active, Some(_)))) && restored_account == verified, "setup: not the same verified account after the reopen");
        let (held, restored) = (held.expect("setup: no queue value during the hold"), restored.expect("setup: no queue value after the reopen"));
        let temporary = accepted.optimistic_value.as_ref().map(|row| row.id.as_str());
        assert!(matches!(held.0.as_slice(), [(seq, row, key, model, action)] if accepted.operation == Some(*seq) && temporary == Some(row.as_str()) && !key.is_empty() && model == "Draft" && action == "create"), "setup: the queue during the hold is not the original create alone");
        assert!(restored.0 == held.0, "outcome: the reopened queue does not hold the same action");
        assert_eq!((held.1, restored.1), (vec![2], vec![2]), "outcome: public attempts (during the hold, after the offline reopen)");
    }).await;
}

/// V923: the public queue count of one create while the reply of its third send is held, after an orderly close over an
/// unavailable document reply, an offline reopen and an online switch. No claim on a delta, a debit, settlement or a later count.
#[tokio::test(flavor = "multi_thread")]
async fn hash_miss_create_shows_three_attempts_during_the_held_resend_after_close_reopen_and_online() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("Draft", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Disk;
        let mut create = ActionDeclaration::new("create", RootShape::Upsert);
        (create.mutation, create.root) = (Some("CreateDraft".into()), Some("createDraft".into()));
        model.actions.push(create);
        let schema = json!({"models":[model],"operations":[]}).to_string();
        let document = "mutation CreateDraft($text: String!) { createDraft(text: $text) { __typename id text } }";
        let (directory, http, vault) = (tempfile::tempdir().unwrap(), Arc::new(SignedPeer::new(peer)), Arc::new(Vault::default()));
        let open = |executor: Arc<dyn Transport>| {
            let config = Config { path: Some(directory.path().join("resend.sqlite").to_str().unwrap().to_owned()) };
            let mut ports = signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
            ports.executor = Some(executor);
            let options = OpenOptions { operations: vec![OperationDefinition { name: "CreateDraft".into(), document: document.into() }] };
            let schema = schema.clone();
            async move { OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), options, None).await.expect("setup: signed open refused") }
        };
        // Queue entries hold their key: the identities are compared only, the counts alone are formatted.
        let split = |items: &[OperationInfo]| (items.iter().map(|one| (one.seq, one.row_id.clone(), one.key.clone(), one.model.clone(), one.action.clone())).collect::<Vec<_>>(), items.iter().map(|one| one.attempts).collect::<Vec<_>>());
        let sends = || (http.handoffs.lock().unwrap().clone(), http.attempts.load(Ordering::SeqCst));

        let ((arrived, arrival), (release, released)) = (tokio::sync::oneshot::channel(), tokio::sync::oneshot::channel());
        let database = open(Arc::new(LostDocumentReply { peer: http.clone(), hold: Mutex::new(Some((arrived, released))), unwind: None })).await;
        // Errors of an open handle are collected as fixed text, so it is closed within its bound before any verdict.
        let first = tokio::time::timeout(Duration::from_secs(3), async {
            database.set_online(true).await.map_err(|_| "online switch refused")?;
            database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.map_err(|_| "login refused")?;
            let accepted = database.create(database.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.map_err(|_| "create refused")?;
            if !matches!(tokio::time::timeout(Duration::from_secs(2), arrival).await, Ok(Ok(()))) { return Err("no full document within 2 s"); }
            let Ok(Some(ReadValue::Operations { items, .. })) = first_value(&database, ReadRequest::Operations).await else { return Err("no queue value during the first hold") };
            // The receiver lives as long as the hold: still open after the sample means neither expired nor dropped before it.
            if release.is_closed() { return Err("the first hold ended before the identity sample"); }
            Ok::<_, &'static str>((accepted, split(&items).0))
        }).await.unwrap_or(Err("the first phase is unanswered within 3 s"));
        let first_close = close_outcome(database).await;
        drop(release);
        let (accepted, original) = first.unwrap_or_else(|error| panic!("setup: {error}; first close: {first_close}"));
        assert_eq!(first_close, "closed", "setup: close over the unavailable document reply");
        let temporary = accepted.optimistic_value.as_ref().map(|row| row.id.as_str());
        assert!(matches!(original.as_slice(), [(seq, row, key, model, action)] if accepted.operation == Some(*seq) && temporary == Some(row.as_str()) && !key.is_empty() && model == "Draft" && action == "create"), "setup: the queue is not the original create alone");
        assert_eq!(sends(), (FIRST.to_vec(), 3), "setup: (forms, transport calls with the sign-in) before the resend");

        let ((arrived, arrival), (release, released)) = (tokio::sync::oneshot::channel(), tokio::sync::oneshot::channel());
        let replay = Arc::new(HeldReply { peer: http.clone(), hold: Mutex::new(Some((arrived, released))), lines: Mutex::default(), expired: AtomicBool::new(false) });
        let database = open(replay.clone()).await;
        let second = tokio::time::timeout(Duration::from_secs(3), async {
            database.set_online(true).await.map_err(|_| "online switch after the reopen refused")?;
            if !matches!(tokio::time::timeout(Duration::from_secs(2), arrival).await, Ok(Ok(()))) { return Err("no resend held within 2 s"); }
            let Ok(Some(ReadValue::Operations { items, .. })) = first_value(&database, ReadRequest::Operations).await else { return Err("no queue value during the hold") };
            // Taken before the release, so a later request cannot change these verdicts.
            let during_hold = (sends(), http.exchanges.lock().unwrap().len(), http.faults.lock().unwrap().len());
            if release.is_closed() || replay.expired.load(Ordering::SeqCst) { return Err("invalid hold, no count verdict: the resend hold ended before the sample"); }
            Ok::<_, &'static str>((split(&items), during_hold))
        }).await.unwrap_or(Err("the second phase is unanswered within 3 s"));
        let _ = release.send(());
        let second_close = close_outcome(database).await;
        // Recorded apart from the count, which stays the first verdict over a valid hold.
        if second_close != "closed" { eprintln!("cleanup: second close: {second_close}"); }

        let ((identity, attempts), during_hold) = second.unwrap_or_else(|error| panic!("setup: {error}; second close: {second_close}"));
        // Opened requests hold secrets: only the verdict is formatted.
        let bound = match http.sent.lock().unwrap().as_slice() {
            [login, hash, full, again, ..] => {
                // The peer faults a document that differs from the hash sent with it; the fault count below is zero.
                let digest = |one: &Value| one["body"]["extensions"]["persistedQuery"]["sha256Hash"].clone();
                ["method", "path", "audience", "kid", "requestId", "sequence", "credential", "responseKey"].iter().all(|field| !full[*field].is_null() && hash[*field] == full[*field] && full[*field] == again[*field])
                    && full["credential"] == login["credential"] && full["sequence"] == 2 && hash["body"]["query"].is_null() && full["body"]["query"] == document && full["body"] == again["body"]
                    && digest(hash).is_string() && digest(hash) == digest(full) && [hash, full, again].iter().all(|one| one["body"]["variables"] == json!({"text":"held"}))
            }
            _ => false,
        };
        assert!(bound, "setup: the three requests do not carry one binding, the original variables and the hashed document");
        assert_eq!(during_hold, ((vec!["hash", "document", "document"], 4), 1, 0), "setup: ((forms, transport calls with the sign-in), executions, peer faults) through the sample");
        assert!(identity == original, "outcome: the queue during the resend does not hold the original create");
        assert_eq!(attempts, vec![3], "outcome: public attempts while the third reply is held");
        assert_eq!(second_close, "closed", "cleanup: close after the release");
    }).await;
}

/// The send allowance of one durable mutation cycle as specified for recovery. It is not read from the retry code.
const DURABLE_SENDS: usize = 40;

/// Each queued operation as (is `operation`, model, action, status, attempts).
async fn shown_queue(database: &Database, operation: Option<i64>) -> Vec<(bool, String, String, crate::ffi::OperationQueueStatus, usize)> {
    queued(database).await.into_iter().map(|one| (Some(one.seq) == operation, one.model, one.action, one.status, one.attempts as usize)).collect()
}

/// Orders the caller behind the Session inputs queued before: an unknown operation is refused by Session itself. A lost
/// create above the allowance ends the wait as well. It does not wait for a request task Session has already started.
async fn session_marker(database: &Database, transport: &LostCreates, phase: &str) -> &'static str {
    let marker = database.session_call("unregistered".into(), "{}".into());
    let first = async {
        tokio::select! {
            biased;
            _ = transport.excess.notified() => "excess create at the transport",
            answer = marker => match answer {
                Err(DbError::Invalid { .. }) | Err(DbError::Session { code: SessionCode::SequenceConflict | SessionCode::StateLost, .. }) => "refused",
                _ => "another marker answer",
            },
        }
    };
    tokio::time::timeout(Duration::from_secs(2), first).await.unwrap_or_else(|_| panic!("inconclusive, not a product verdict: no marker answer and no excess create {phase}"))
}

/// One signed `Draft` create queued on disk over `LostCreates`, which holds every call of the allowance.
struct QueuedDraft { database: Arc<Database>, http: Arc<SignedPeer>, transport: Arc<LostCreates>, entries: tokio::sync::mpsc::Receiver<tokio::sync::oneshot::Sender<()>>, clock: Arc<TestClock>, accepted: WireOperationReceipt, _directory: tempfile::TempDir }

async fn queued_draft((peer, server_key, pin): (Peer, String, String)) -> QueuedDraft {
    let mut model = ModelSpec::new("Draft", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
    model.storage = Storage::Disk;
    let mut create = ActionDeclaration::new("create", RootShape::Upsert);
    (create.mutation, create.root) = (Some("CreateDraft".into()), Some("createDraft".into()));
    model.actions.push(create);
    let schema = json!({"models":[model],"operations":[]}).to_string();
    let document = "mutation CreateDraft($text: String!) { createDraft(text: $text) { __typename id text } }";
    let options = OpenOptions { operations: vec![OperationDefinition { name: "CreateDraft".into(), document: document.into() }] };
    let (directory, http, clock) = (tempfile::tempdir().unwrap(), Arc::new(SignedPeer::new(peer)), TestClock::new(1_000));
    let config = Config { path: Some(directory.path().join("allowance.sqlite").to_str().unwrap().to_owned()) };
    let (transport, entries) = LostCreates::new(http.clone(), DURABLE_SENDS);
    let mut ports = signed_ports(http.clone(), server_key, pin, Arc::new(Vault::default()));
    ports.executor = Some(transport.clone());
    let database = OpenDatabase::new().open_with_clock(config, schema, ports, clock.clone(), options, None).await.expect("setup: signed open refused");
    database.set_online(true).await.expect("setup: online switch refused");
    database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
    let accepted = database.create(database.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: create refused");
    QueuedDraft { database, http, transport, entries, clock, accepted, _directory: directory }
}

#[tokio::test(flavor = "multi_thread")]
async fn exhausted_numbered_create_is_not_sent_again_without_resume() {
    let keys = Peer::new();
    within(async {
        let QueuedDraft { database, http, transport, mut entries, clock, accepted, _directory } = queued_draft(keys).await;
        let operation = accepted.operation;

        // The clock moves only between calls: the held one has failed and its retry timer is armed.
        for call in 1..=DURABLE_SENDS {
            let entry = tokio::time::timeout(Duration::from_secs(2), entries.recv()).await.unwrap_or_else(|_| panic!("setup: no call {call} within 2 s"));
            let proceed = entry.expect("setup: the call channel closed");
            let armed = clock.armed();
            proceed.send(()).unwrap_or_else(|_| panic!("setup: call {call} left its hold early"));
            if call < DURABLE_SENDS {
                tokio::time::timeout(Duration::from_secs(2), clock.await_armed(armed)).await.unwrap_or_else(|_| panic!("setup: no retry timer after call {call} within 2 s"));
                assert_eq!(transport.active.load(Ordering::SeqCst), 0, "setup: the clock would move over call {call} in flight");
                clock.advance(37_000);
            }
        }

        let ended = match tokio::time::timeout(Duration::from_secs(2), database.confirmed(accepted, false)).await {
            Err(_) => "no outcome within 2 s",
            Ok(Ok(_)) => "confirmed",
            Ok(Err(DbError::Rejected { kept: true, .. })) => "kept failure",
            Ok(Err(DbError::Rejected { kept: false, .. })) => "rejected, not kept",
            Ok(Err(DbError::Unconfirmed)) => "unconfirmed",
            Ok(Err(_)) => "another error",
        };
        assert_eq!(ended, "kept failure", "setup: outcome of the waiter");
        assert_eq!(transport.active.load(Ordering::SeqCst), 0, "setup: a held call did not return");
        let kept = [(true, "Draft".to_owned(), "create".to_owned(), crate::ffi::OperationQueueStatus::Failed, DURABLE_SENDS)];
        let sends = || transport.mutations.load(Ordering::SeqCst);

        let at_failure = (session_marker(&database, &transport, "after the failure").await, sends());
        assert_eq!(shown_queue(&database, operation).await, kept, "setup: (same operation, model, action, status, attempts) at the failure");
        // A send left behind a timer gets its time. No held call is in flight to expire.
        clock.advance(60_000);
        // The first marker may share a mailbox batch with the clock wake and pass the timer input; the second cannot.
        let mut after_clock = "not asked after an excess create";
        if at_failure.0 == "refused" {
            after_clock = session_marker(&database, &transport, "after the clock step").await;
            if after_clock == "refused" { after_clock = session_marker(&database, &transport, "after the timer turn").await; }
        }
        let after_clock = (after_clock, sends());
        assert_eq!(shown_queue(&database, operation).await, kept, "setup: (same operation, model, action, status, attempts) after the clock step");
        assert_eq!(close_outcome(database).await, "closed", "setup: close after exhaustion");

        let others = transport.sends.load(Ordering::SeqCst) - sends();
        assert_eq!((others, http.attempts.load(Ordering::SeqCst), http.handoffs.lock().unwrap().len()), (1, 1, 0), "setup: only the sign-in reached the peer");
        assert_eq!((at_failure, after_clock, sends(), transport.one_identity()), (("refused", DURABLE_SENDS), ("refused", DURABLE_SENDS), DURABLE_SENDS, true),
            "outcome: ((marker, creates) after the failure, the same after the clock step, creates through close, one request identity), with no resume");
    }).await;
}

/// The queue identity of each operation, which must survive a reopen.
async fn queue_identity(database: &Database) -> Vec<(i64, String, String)> {
    queued(database).await.into_iter().map(|one| (one.seq, one.row_id, one.key)).collect()
}

/// Parks a signed queued create after its send allowance, reopens the file offline and runs `check` on that open, inside
/// the same test slot and while the database directory exists.
async fn after_parked_create_reopen<Check: std::future::Future<Output = ()>>(check: impl FnOnce(Arc<Database>, Arc<LostCreates>, Arc<SignedPeer>, Option<i64>, Vec<(i64, String, String)>) -> Check) {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let mut model = ModelSpec::new("Draft", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Disk;
        let mut create = ActionDeclaration::new("create", RootShape::Upsert);
        (create.mutation, create.root) = (Some("CreateDraft".into()), Some("createDraft".into()));
        model.actions.push(create);
        let schema = json!({"models":[model],"operations":[]}).to_string();
        let document = "mutation CreateDraft($text: String!) { createDraft(text: $text) { __typename id text } }";
        let options = || OpenOptions { operations: vec![OperationDefinition { name: "CreateDraft".into(), document: document.into() }] };
        let (directory, http, clock, vault) = (tempfile::tempdir().unwrap(), Arc::new(SignedPeer::new(peer)), TestClock::new(1_000), Arc::new(Vault::default()));
        let path = directory.path().join("parked.sqlite").to_str().unwrap().to_owned();
        let (transport, mut entries) = LostCreates::new(http.clone(), DURABLE_SENDS);
        let ports = || {
            let mut ports = signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
            ports.executor = Some(transport.clone());
            ports
        };
        let creates = || transport.mutations.load(Ordering::SeqCst);
        let others = || transport.sends.load(Ordering::SeqCst) - creates();
        let sign_in = || json!({"value":"account"}).to_string();

        let database = OpenDatabase::new().open_with_clock(Config { path: Some(path.clone()) }, schema.clone(), ports(), clock.clone(), options(), None).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), sign_in()).await.expect("setup: login refused");
        let accepted = database.create(database.session_epoch(), "Draft".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: create refused");
        let operation = accepted.operation;

        for call in 1..DURABLE_SENDS {
            let entry = tokio::time::timeout(Duration::from_secs(2), entries.recv()).await.unwrap_or_else(|_| panic!("setup: no call {call} within 2 s"));
            let proceed = entry.expect("setup: the call channel closed");
            let armed = clock.armed();
            proceed.send(()).unwrap_or_else(|_| panic!("setup: call {call} left its hold early"));
            tokio::time::timeout(Duration::from_secs(2), clock.await_armed(armed)).await.unwrap_or_else(|_| panic!("setup: no retry timer after call {call} within 2 s"));
            assert_eq!(transport.active.load(Ordering::SeqCst), 0, "setup: the clock would move over call {call} in flight");
            clock.advance(37_000);
        }
        // The path is lost while the last call of the allowance is in flight, so nothing can be sent before close.
        let entry = tokio::time::timeout(Duration::from_secs(2), entries.recv()).await.expect("setup: no last call within 2 s");
        let last = entry.expect("setup: the call channel closed");
        database.set_online(false).await.expect("setup: offline switch refused");
        let ended = match tokio::time::timeout(Duration::from_secs(2), database.confirmed(accepted, false)).await {
            Err(_) => "no outcome within 2 s",
            Ok(Err(DbError::Rejected { kept: true, .. })) => "kept failure",
            Ok(_) => "another outcome",
        };
        assert_eq!(ended, "kept failure", "setup: outcome of the waiter");
        drop(last);

        let kept = [(true, "Draft".to_owned(), "create".to_owned(), crate::ffi::OperationQueueStatus::Failed, DURABLE_SENDS)];
        assert_eq!(shown_queue(&database, operation).await, kept, "setup: (same operation, model, action, status, attempts) before close");
        let identity = queue_identity(&database).await;
        assert_eq!(close_outcome(database).await, "closed", "setup: first close");
        assert_eq!((creates(), others(), http.attempts.load(Ordering::SeqCst), transport.one_identity()), (DURABLE_SENDS, 1, 1, true),
            "setup: (creates, other sends, sends at the peer, one request identity) through the first close");

        let reopened = OpenDatabase::new().open_with_clock(Config { path: Some(path.clone()) }, schema.clone(), ports(), clock.clone(), options(), None).await.expect("setup: reopen refused");
        assert_eq!(shown_queue(&reopened, operation).await, kept, "setup: (same operation, model, action, status, attempts) restored");
        assert_eq!(queue_identity(&reopened).await, identity, "setup: (sequence, row, key) restored");
        assert_eq!(reopened.session_status().expect("setup: status refused").phase, SessionStanding::Active, "setup: restored account");
        // No create above the allowance so far, so `excess` holds no signal of the first open.
        assert_eq!(creates(), DURABLE_SENDS, "setup: a create was sent before the online switch");

        check(reopened, transport.clone(), http.clone(), operation, identity).await;
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ordinary_retry_keeps_an_exhausted_create_parked_offline() {
    after_parked_create_reopen(|reopened, transport, http, operation, identity| async move {
        let before = queued(&reopened).await;
        assert!(before.len() == 1 && before[0].error.is_some(), "setup: one parked operation with a failure");
        // The public API names no reason of the block, so the variant of the answer is not asserted.
        let retried = reopened.retry(reopened.session_epoch(), "Draft".into(), identity[0].1.clone(), None, None);
        let _answer = tokio::time::timeout(Duration::from_secs(2), retried).await.expect("inconclusive, not a product verdict: no retry answer");

        let after = queued(&reopened).await;
        let shown = after.iter().map(|one| (Some(one.seq) == operation, one.model.as_str(), one.action.as_str(), one.status, one.attempts as usize)).collect::<Vec<_>>();
        let failure_kept = after.iter().map(|one| &one.error).eq(before.iter().map(|one| &one.error));
        let identity_kept = after.iter().map(|one| (one.seq, &one.row_id, &one.key)).eq(identity.iter().map(|(seq, row, key)| (*seq, row, key)));
        assert_eq!(close_outcome(reopened).await, "closed", "setup: close after the offline retry");
        let creates = transport.mutations.load(Ordering::SeqCst);
        let through_close = (creates, transport.sends.load(Ordering::SeqCst) - creates, http.attempts.load(Ordering::SeqCst), transport.one_identity());
        assert_eq!((shown, failure_kept, identity_kept, through_close), (vec![(true, "Draft", "create", crate::ffi::OperationQueueStatus::Failed, DURABLE_SENDS)], true, true, (DURABLE_SENDS, 1, 1, true)),
            "outcome: ((same operation, model, action, status, attempts), failure kept, identity kept, (creates, other sends, sends at the peer, one identity) through close)");
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn exhausted_numbered_create_stays_parked_after_reopen() {
    after_parked_create_reopen(|reopened, transport, _, _, _| async move {
        let creates = || transport.mutations.load(Ordering::SeqCst);
        let others = || transport.sends.load(Ordering::SeqCst) - creates();
        let sign_in = || json!({"value":"account"}).to_string();

        reopened.set_online(true).await.expect("setup: online switch refused after reopen");
        let first = async {
            tokio::select! {
                biased;
                _ = transport.excess.notified() => "automatic create at the transport",
                answer = reopened.session_call("signIn".into(), sign_in()) => match answer {
                    Err(DbError::Session { code: SessionCode::AlreadyAuthenticated, .. }) => "login refused as already authenticated",
                    Ok(_) => "login accepted",
                    Err(_) => "login refused otherwise",
                },
            }
        };
        let first = tokio::time::timeout(Duration::from_secs(2), first).await.expect("inconclusive, not a product verdict: no login answer and no create after reopen");
        let after = (first, creates(), others(), transport.one_identity());
        assert_eq!(close_outcome(reopened).await, "closed", "setup: close after reopen");
        assert_eq!(after, ("login refused as already authenticated", DURABLE_SENDS, 1, true),
            "outcome: (first event after the online switch, creates, other sends, one request identity), with no resume");
    }).await;
}

/// A server time no test clock of these cycles reaches, so a create issued at or after it used the time of the refusal.
const REFUSAL_SECONDS: i64 = 1_900_000_000;

/// The cycle of one create whose call `refused` gets the time refusal. Every other call is lost.
///
/// It proves transmission only. A pair parked at the ceiling and a pair removed as finally refused give the same
/// observations here: the reason of the parked state and the pair it keeps for an explicit resume stay unproven.
async fn create_refused_for_time(refused: usize) {
    let keys = Peer::new();
    within(async {
        let QueuedDraft { database, http, transport, mut entries, clock, accepted, _directory } = queued_draft(keys).await;
        transport.refuse_time(refused, REFUSAL_SECONDS);
        let operation = accepted.operation;

        // The clock moves after an ordinary loss. The call that follows the refused one may leave at once or behind a
        // timer: its entry is taken first, and the clock moves only for a timer armed with no entry ready.
        let mut armed = clock.armed();
        // Whole seconds the clock moved between the refused call and the call that follows it.
        let mut waited = 0;
        for call in 1..=DURABLE_SENDS {
            let next = async {
                loop {
                    tokio::select! {
                        biased;
                        entry = tokio::time::timeout(Duration::from_secs(2), entries.recv()) => break entry.unwrap_or_else(|_| panic!("setup: no call {call} within 2 s")),
                        _ = clock.await_armed(armed), if call == refused + 1 => {
                            assert_eq!(transport.active.load(Ordering::SeqCst), 0, "setup: the clock would move over an active send before call {call}");
                            armed = clock.armed();
                            clock.advance(37_000);
                            waited += 37;
                        }
                    }
                }
            };
            let entry = tokio::time::timeout(Duration::from_secs(2), next).await.unwrap_or_else(|_| panic!("setup: no call {call} within 2 s"));
            let proceed = entry.expect("setup: the call channel closed");
            armed = clock.armed();
            proceed.send(()).unwrap_or_else(|_| panic!("setup: call {call} left its hold early"));
            if call < DURABLE_SENDS && call != refused {
                tokio::time::timeout(Duration::from_secs(2), clock.await_armed(armed)).await.unwrap_or_else(|_| panic!("setup: no retry timer after call {call} within 2 s"));
                assert_eq!(transport.active.load(Ordering::SeqCst), 0, "setup: the clock would move over call {call} in flight");
                clock.advance(37_000);
            }
        }

        // A create above the allowance leaves before the waiter can end, so `biased` reports it first. A retry
        // timer armed instead is run, so the create behind it is seen at the transport and not guessed.
        let first = {
            let waiter = database.confirmed(accepted, false);
            tokio::pin!(waiter);
            let first = async {
                loop {
                    tokio::select! {
                        biased;
                        _ = transport.excess.notified() => break "excess create at the transport",
                        ended = &mut waiter => break match ended {
                            Err(DbError::Rejected { kept: true, .. }) => "kept failure",
                            _ => "another outcome",
                        },
                        _ = clock.await_armed(armed) => {
                            assert_eq!(transport.active.load(Ordering::SeqCst), 0, "setup: the clock would move over an active send before the outcome");
                            armed = clock.armed();
                            clock.advance(37_000);
                        }
                    }
                }
            };
            tokio::time::timeout(Duration::from_secs(2), first).await.expect("inconclusive, not a product verdict: no outcome and no excess create")
        };
        // Read at the end of the waiter, before any later clock step can change the status.
        let at_end = shown_queue(&database, operation).await;
        // A corrected send put behind a timer of the parked operation gets its time, as in V760.
        let mut settled = first;
        if settled == "kept failure" {
            settled = session_marker(&database, &transport, "after the failure").await;
            assert_eq!(transport.active.load(Ordering::SeqCst), 0, "setup: the clock would move over an active send after the outcome");
            clock.advance(60_000);
            if settled == "refused" { settled = session_marker(&database, &transport, "after the clock step").await; }
            if settled == "refused" { settled = session_marker(&database, &transport, "after the timer turn").await; }
        }
        let shown = shown_queue(&database, operation).await;
        assert_eq!(close_outcome(database).await, "closed", "setup: close after the refused cycle");

        // Counted after close, so a late create cannot escape the count.
        let creates = transport.mutations.load(Ordering::SeqCst);
        let others = (transport.sends.load(Ordering::SeqCst) - creates, http.attempts.load(Ordering::SeqCst), http.handoffs.lock().unwrap().len());
        assert_eq!(others, (1, 1, 0), "setup: (other sends, sends at the peer, GraphQL handoffs): only the sign-in reached the peer");
        let stamps = transport.stamps.lock().unwrap().clone();
        let foreign: Vec<usize> = stamps.iter().enumerate().filter(|(_, (line, audience, _, _))| line != "POST https://peer.test/graphql" || *audience != json!("https://peer.test")).map(|(at, _)| at + 1).collect();
        let changed: Vec<(usize, Vec<&str>)> = stamps.iter().enumerate().filter(|(_, (_, _, _, fields))| !fields.is_empty()).map(|(at, (_, _, _, fields))| (at + 1, fields.clone())).collect();
        // Fields are judged before the count, so an excess create does not hide a changed one.
        assert_eq!((foreign, changed, transport.one_identity()), (Vec::<usize>::new(), Vec::<(usize, Vec<&str>)>::new(), true),
            "outcome: (calls to another origin, calls with changed logical fields, one request identity)");
        // (number, issue time) of the calls issued with the time of the refusal.
        let corrected: Vec<(usize, i64)> = stamps.iter().enumerate().filter_map(|(at, (_, _, issued, _))| issued.as_i64().filter(|issued| *issued >= REFUSAL_SECONDS).map(|issued| (at + 1, issued))).collect();
        // The basis lasts until settlement: every later call of the allowance carries it. At the ceiling none may
        // follow. The clock stands still unless the corrected call waited, so the time is exact.
        let expected: Vec<(usize, i64)> = (refused + 1..=DURABLE_SENDS).map(|call| (call, REFUSAL_SECONDS + waited)).collect();
        let kept = vec![(true, "Draft".to_owned(), "create".to_owned(), crate::ffi::OperationQueueStatus::Failed, DURABLE_SENDS)];
        assert_eq!((first, at_end, settled, shown, creates, corrected), ("kept failure", kept.clone(), "refused", kept, DURABLE_SENDS, expected),
            "outcome: (first event, queue at the waiter end, last marker, queue at the end, creates through close, calls issued with the refusal time), with no resume");
    }).await;
}

/// V762: the last send of the allowance is refused for time, so no corrected copy may leave.
#[tokio::test(flavor = "multi_thread")]
async fn time_refusal_of_the_last_allowed_create_sends_no_corrected_copy() { create_refused_for_time(DURABLE_SENDS).await }

/// V763: one send earlier a corrected copy is allowed. It takes the last send, and nothing may follow it.
#[tokio::test(flavor = "multi_thread")]
async fn time_refusal_below_the_ceiling_is_corrected_inside_the_allowance() { create_refused_for_time(DURABLE_SENDS - 1).await }

/// V768: after an explicit reset the successor login finds no old account row, by ID or in the full selection.
/// The device row keeps its ID and cells after reset, after reopen before login and after login.
/// After reset and after reopen before login no account or identity is active and the credential store is empty.
/// Same input, peer and slot only: no proof of one server account or of physical erasure.
#[tokio::test(flavor = "multi_thread")]
async fn signed_account_reset_hides_the_local_account_row_from_the_successor_and_keeps_the_device_row() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let models: Vec<_> = [("DeviceNote", "device"), ("AccountNote", "account")].into_iter().map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let schema = json!({ "models": models }).to_string();
        let directory = tempfile::tempdir().unwrap();
        let config = || Config { path: Some(directory.path().join("mixed.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let vault = Arc::new(Vault::default());
        let ports = || signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
        let clock = TestClock::new(1_000);
        let open = || async { OpenDatabase::new().open_with_clock(config(), schema.clone(), ports(), clock.clone(), OpenOptions::default(), None).await.expect("setup: signed open refused") };
        let sign_in = |database: Arc<Database>| async move {
            database.set_online(true).await.expect("setup: online switch refused");
            database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        };
        let row = |row: Option<WireRow>| row.map(|row| (row.id, row.cells));
        // The variant name only: a detail string may carry more than the verdict needs.
        let kind = |error: DbError| format!("{error:?}").split([' ', '(']).next().unwrap_or_default().to_owned();
        // A direct lookup by ID in the current epoch. Ok(None) is a miss, Err is a refusal.
        let read = |database: Arc<Database>, model: &str, id: &str| { let (model, id) = (model.to_owned(), id.to_owned()); async move { database.read_row(database.session_epoch(), model, id).await.map(row).map_err(kind) } };
        let text = |value: &str| vec![Cell::Text { value: value.into() }];
        let account_query = || QuerySpec { model: "AccountNote".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
        let selected = |rows: Vec<WireRow>| rows.into_iter().map(|row| (row.id, row.cells)).collect::<Vec<_>>();

        let database = open().await;
        sign_in(database.clone()).await;
        let mut ids = Vec::new();
        for (model, value) in [("DeviceNote", "device held"), ("AccountNote", "account held")] {
            let written = database.create(database.session_epoch(), model.into(), json!({"text":value}).to_string(), "{}".into()).await.expect("setup: local row refused");
            ids.push(written.optimistic_value.expect("setup: local create returned no row").id);
        }
        let [device, account]: [String; 2] = ids.try_into().unwrap();
        database.close_database().await.expect("setup: first close refused");
        drop(database);

        let database = open().await;
        let status = database.session_status().expect("setup: status refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the reopen has no verified access");
        let kept_device = read(database.clone(), "DeviceNote", &device).await;
        assert_eq!(kept_device, Ok(Some((device.clone(), text("device held")))), "setup: the device row before reset");
        let held = database.read_query(database.session_epoch(), account_query()).await.expect("setup: account selection refused");
        assert_eq!(selected(held), [(account.clone(), text("account held"))], "setup: the account selection before reset");
        assert_eq!(read(database.clone(), "AccountNote", &account).await, Ok(Some((account.clone(), text("account held")))), "setup: the account row by ID before reset");
        database.session_reset().await.expect("setup: reset refused");
        // Booleans only, so no identity or credential reaches the output: (not active and no identity, empty vault).
        let signed_out = |database: &Database| (
            matches!(database.session_status(), Ok(status) if status.phase != SessionStanding::Active && status.identity.is_none()),
            matches!(vault.get(), Ok(None)),
        );
        let out_after_reset = signed_out(&database);
        eprintln!("(signed out, empty vault) after reset: {out_after_reset:?}");
        // Each device observation is also printed at once, so a later refused setup step cannot hide it.
        let after_reset = read(database.clone(), "DeviceNote", &device).await;
        eprintln!("device after reset: {after_reset:?}");
        database.close_database().await.expect("setup: close after reset refused");
        drop(database);

        let database = open().await;
        let out_before_login = signed_out(&database);
        eprintln!("(signed out, empty vault) after reopen, before login: {out_before_login:?}");
        let before_login = read(database.clone(), "DeviceNote", &device).await;
        eprintln!("device after reopen, before login: {before_login:?}");
        sign_in(database.clone()).await;
        let status = database.session_status().expect("setup: status refused after the second login");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the second login gave no verified access");
        let after_login = read(database.clone(), "DeviceNote", &device).await;
        let direct = read(database.clone(), "AccountNote", &account).await;
        let epoch = database.session_epoch();
        let before = database.read_query(epoch, account_query()).await.map(selected).map_err(kind);
        let created = database.create(epoch, "AccountNote".into(), json!({"text":"account fresh"}).to_string(), "{}".into()).await
            .map(|receipt| receipt.optimistic_value.map(|value| value.id)).map_err(kind);
        let after = database.read_query(epoch, account_query()).await.map(selected).map_err(kind);
        let closed = database.close_database().await.map_err(kind);

        let mut failures = Vec::new();
        for (stage, seen) in [("after reset", out_after_reset), ("after reopen, before login", out_before_login)] {
            if seen != (true, true) { failures.push(format!("(signed out, empty vault) {stage}: {seen:?}")); }
        }
        for (stage, seen) in [("after reset", after_reset), ("after reopen, before login", before_login), ("after login", after_login)] {
            if seen != kept_device { failures.push(format!("device {stage}: expected {kept_device:?}, got {seen:?}")); }
        }
        if direct != Ok(None) { failures.push(format!("old account row by ID before the new record: expected a miss, got {direct:?}")); }
        if before != Ok(Vec::new()) { failures.push(format!("account before the new record: expected an empty selection, got {before:?}")); }
        let fresh = created.clone().ok().flatten().map(|id| (id, text("account fresh")));
        if fresh.is_none() { failures.push(format!("account access: the new record was refused: {created:?}")); }
        if !matches!(&after, Ok(rows) if rows.iter().eq(fresh.iter())) { failures.push(format!("account after the new record: expected only {fresh:?}, got {after:?}")); }
        if closed.is_err() { failures.push(format!("last close: {closed:?}")); }
        let peer_seen = (http.faults.lock().unwrap().len(), http.retired.lock().unwrap().len(), http.peer.lock().unwrap().contract.last());
        if peer_seen != (0, 1, 1) { failures.push(format!("setup: (unexpected requests, replaced logins, successor cursor) = {peer_seen:?}")); }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}

/// V842: `peek_row` of a populated device model gives the same row before and after a completed signed reset, with the
/// ports still installed and no new login. A device miss succeeds; an account peek of an unused key gives `NoSession`.
/// Not covered: a populated account row, subject models, missing ports, reopen, the Swift and Kotlin wrappers.
#[tokio::test(flavor = "multi_thread")]
async fn signed_reset_without_a_new_login_keeps_the_device_peek_and_refuses_an_account_peek_miss() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let models: Vec<_> = [("DeviceNote", "device"), ("AccountNote", "account")].into_iter().map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let schema = json!({ "models": models }).to_string();
        let directory = tempfile::tempdir().unwrap();
        let config = Config { path: Some(directory.path().join("peek.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let ports = signed_ports(http.clone(), server_key, pin, Arc::new(Vault::default()));
        let database = OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), OpenOptions::default(), None).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let epoch = database.session_epoch();
        let mut ids = Vec::new();
        for text in ["device held", "device other"] {
            let written = database.create(epoch, "DeviceNote".into(), json!({"text":text}).to_string(), "{}".into()).await.expect("setup: device row refused");
            ids.push(written.optimistic_value.expect("setup: local create returned no row").id);
        }
        let [held, other]: [String; 2] = ids.try_into().unwrap();
        assert_ne!(held, other, "setup: the two device keys are not distinct");
        let stored = |row: Option<WireRow>| row.map(|row| (row.id, row.revision, row.cells));
        let mut before = Vec::new();
        for (id, text) in [(&held, "device held"), (&other, "device other")] {
            let row = stored(database.read_row(epoch, "DeviceNote".into(), id.clone()).await.expect("setup: device read refused"));
            assert!(matches!(&row, Some((found, _, cells)) if found == id && *cells == [Cell::Text { value: text.into() }]), "setup: the stored device row is {row:?}");
            before.push(row);
        }

        let mut failures = Vec::new();
        match database.peek_row(epoch, "DeviceNote".into(), held.clone()).await.map(stored) {
            Ok(seen) if seen == before[0] => {}
            seen => failures.push(format!("device peek, signed in: expected {:?}, got {seen:?}", before[0])),
        }
        match database.peek_row(epoch, "AccountNote".into(), "absent".into()).await {
            Ok(None) => {}
            seen => failures.push(format!("account peek miss, signed in: expected a successful miss, got {:?}", seen.map(stored))),
        }
        let status = database.session_status().expect("setup: status refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: no verified access before the reset");
        database.session_reset().await.expect("setup: reset refused");
        let out = matches!(database.session_status(), Ok(status) if status.phase != SessionStanding::Active && status.identity.is_none());
        assert!(out, "setup: the reset did not leave the database signed out");
        let later = database.session_epoch();
        assert_ne!(later, epoch, "setup: the reset did not change the epoch");

        match database.peek_row(later, "DeviceNote".into(), held).await.map(stored) {
            Ok(seen) if seen == before[0] => {}
            seen => failures.push(format!("device peek, after reset: expected {:?}, got {seen:?}", before[0])),
        }
        match database.peek_row(later, "AccountNote".into(), "absent".into()).await {
            Err(DbError::NoSession { .. }) => {}
            seen => failures.push(format!("account peek miss, after reset: expected NoSession, got {:?}", seen.map(stored))),
        }
        match database.peek_row(later, "DeviceNote".into(), other).await.map(stored) {
            Ok(seen) if seen == before[1] => {}
            seen => failures.push(format!("second device peek, after the refusal: expected {:?}, got {seen:?}", before[1])),
        }
        match database.peek_row(later, "DeviceNote".into(), "absent".into()).await {
            Ok(None) => {}
            seen => failures.push(format!("device peek miss, after the refusal: expected a successful miss, got {:?}", seen.map(stored))),
        }
        if let Err(error) = database.close_database().await { failures.push(format!("close: {error:?}")); }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}

/// V812: on the handle that completed an explicit reset, with the signed ports installed and no new login, a
/// device-local create at the current epoch is accepted and a new device list shows exactly its row, there and after a
/// reopen of the file. An account-scoped create asked with the current epoch gives `NoSession`. No login appears.
/// No keyed read is used: V768 owns it.
/// Not covered: commit timing, a create after the reopen, other device writes, a reader opened before the reset, and
/// account rows left by the refused create.
#[tokio::test(flavor = "multi_thread")]
async fn signed_reset_without_a_new_login_commits_a_device_create_and_refuses_an_account_create() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let models: Vec<_> = [("DeviceNote", "device"), ("AccountNote", "account")].into_iter().map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let schema = json!({ "models": models }).to_string();
        let directory = tempfile::tempdir().unwrap();
        let config = || Config { path: Some(directory.path().join("sessionless.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let vault = Arc::new(Vault::default());
        let ports = || signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
        let clock = TestClock::new(1_000);
        let open = || async { OpenDatabase::new().open_with_clock(config(), schema.clone(), ports(), clock.clone(), OpenOptions::default(), None).await };
        // The first value of a new device list in the current epoch. It never panics, so earlier observations survive.
        let listed = |database: Arc<Database>| async move {
            let query = QuerySpec { model: "DeviceNote".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
            let stream = database.subscribe_values(database.session_epoch(), ReadRequest::List { query });
            let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await;
            let Ok(ReadClaim::Claimed { reader }) = claim else { return Err(format!("claim: {claim:?}")) };
            match bounded("device list", stream.pull(reader)).await {
                Ok(Some(ReadValue::Snapshot { rows, state, .. })) if state.error.is_none() => Ok(rows.into_iter().map(|row| (row.id, row.cells)).collect::<Vec<_>>()),
                other => Err(format!("{other:?}")),
            }
        };
        // (no account or identity, empty store, replaced logins, login cursor, unexpected requests)
        let login_state = |database: &Database| (
            matches!(database.session_status(), Ok(status) if status.phase != SessionStanding::Active && status.identity.is_none()),
            matches!(vault.get(), Ok(None)),
            http.retired.lock().unwrap().len(), http.peer.lock().unwrap().contract.last(), http.faults.lock().unwrap().len(),
        );
        let signed_out = (true, true, 0, 1, 0);
        // Printed at once and kept in order, so a later step cannot hide the first divergence.
        let diverged = |failures: &mut Vec<String>, what: String| { eprintln!("{what}"); failures.push(what); };

        let database = open().await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let status = database.session_status().expect("setup: status refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the login gave no verified access");
        assert_eq!(listed(database.clone()).await, Ok(Vec::new()), "setup: a device row exists before the reset");
        database.session_reset().await.expect("setup: reset refused");
        assert_eq!(login_state(&database), signed_out, "setup: the reset did not leave the database signed out");
        // Every call that entered the transport, so also every authentication attempt, and every store write.
        let port_use = || (http.attempts.load(Ordering::SeqCst), vault.1.load(Ordering::SeqCst));
        let after_reset = port_use();

        let mut failures = Vec::new();
        let epoch = database.session_epoch();
        let device = database.create(epoch, "DeviceNote".into(), json!({"text":"device fresh"}).to_string(), "{}".into()).await;
        let current = database.session_epoch();
        if epoch != current { diverged(&mut failures, format!("device create: asked with epoch {epoch}, current {current}")); }
        let here = listed(database.clone()).await;
        // Without a receipt row there is no ID to expect: the create is the divergence, the lists are only shown.
        let expected = match device.map(|receipt| receipt.optimistic_value) {
            Ok(Some(row)) => {
                let expected = Ok(vec![(row.id, vec![Cell::Text { value: "device fresh".into() }])]);
                if here != expected { diverged(&mut failures, format!("device list on the same handle: expected {expected:?}, got {here:?}")); }
                Some(expected)
            }
            Ok(None) => { diverged(&mut failures, format!("device create: a receipt without a row; device list {here:?}")); None }
            Err(error) => { diverged(&mut failures, format!("device create refused: {error:?}; device list {here:?}")); None }
        };
        let asked = database.session_epoch();
        let account = database.create(asked, "AccountNote".into(), json!({"text":"account refused"}).to_string(), "{}".into()).await;
        let current = database.session_epoch();
        if asked != current { diverged(&mut failures, format!("account create: asked with epoch {asked}, current {current}")); }
        if !matches!(account, Err(DbError::NoSession { .. })) { diverged(&mut failures, format!("account create: expected NoSession, got {:?}", account.map(|_| "a receipt"))); }
        let seen = login_state(&database);
        if seen != signed_out { diverged(&mut failures, format!("login state after the creates: {seen:?}")); }
        if let Err(error) = database.close_database().await { diverged(&mut failures, format!("close after the creates: {error:?}")); }
        drop(database);
        match open().await {
            Ok(database) => {
                let at_open = login_state(&database);
                let reopened = listed(database.clone()).await;
                match &expected {
                    Some(expected) if reopened != *expected => diverged(&mut failures, format!("device list after reopen: expected {expected:?}, got {reopened:?}")),
                    Some(_) => {}
                    None => eprintln!("device list after reopen, not judged: {reopened:?}"),
                }
                for (stage, seen) in [("at reopen", at_open), ("after the reopened list", login_state(&database))] {
                    if seen != signed_out { diverged(&mut failures, format!("login state {stage}: {seen:?}")); }
                }
                if let Err(error) = database.close_database().await { diverged(&mut failures, format!("last close: {error:?}")); }
            }
            Err(error) => diverged(&mut failures, format!("reopen refused: {error:?}")),
        }
        let used = port_use();
        if used != after_reset { diverged(&mut failures, format!("(transport attempts, store writes) from the reset through the last close: {after_reset:?} became {used:?}")); }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}

/// V818: a signed `account` local row is not widened by an explicit `device` target without mapping or ports, on two
/// consecutive opens of one opener. Before them the unchanged `account` file opens without ports and gives `NoSession`.
/// An account file on its own opener, from creation to recovery, refuses the same declaration over its original ports,
/// also on two consecutive opens. After an accepted open the next one starts from a possibly changed file: it then
/// proves nothing about a retry after a refusal.
/// A signed `device` history keeps its row without ports; with ports it is Active with its identity before and after.
/// Not covered: nullable addition, subject scope, another account, erasure.
#[tokio::test(flavor = "multi_thread")]
async fn unmapped_account_rows_refuse_a_device_declaration_on_each_retry() {
    let (control_keys, source_keys, ported_keys) = (Peer::new(), Peer::new(), Peer::new());
    within(async {
        let schema = |partition: &str| {
            let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = partition.into();
            json!({ "models": [declared] }).to_string()
        };
        let directory = tempfile::tempdir().unwrap();
        let config = |name: &str| Config { path: Some(directory.path().join(name).to_str().unwrap().to_owned()) };
        let stand = |(peer, server_key, pin): (Peer, String, String)| (Arc::new(SignedPeer::new(peer)), server_key, pin, Arc::new(Vault::default()));
        let (control_stand, source_stand, ported_stand) = (stand(control_keys), stand(source_keys), stand(ported_keys));
        let clock = TestClock::new(1_000);
        let (owner, ported_owner) = (OpenDatabase::new(), OpenDatabase::new());
        let signed = |name: &str, partition: &str, (http, server_key, pin, vault): &(Arc<SignedPeer>, String, String, Arc<Vault>)| {
            let ports = signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
            let opener = if name == "ported.sqlite" { &ported_owner } else { &owner };
            opener.open_with_clock(config(name), schema(partition), ports, clock.clone(), OpenOptions::default(), None)
        };
        let bare = |name: &str, partition: &str| owner.open(config(name), schema(partition), OpenOptions::default(), OpenPorts::default(), None);
        let stored = |row: Option<WireRow>| row.map(|row| (row.id, row.revision, row.cells));

        let mut histories = Vec::new();
        for (name, partition, stand) in [("control.sqlite", "device", &control_stand), ("source.sqlite", "account", &source_stand), ("ported.sqlite", "account", &ported_stand)] {
            let source = signed(name, partition, stand).await.expect("setup: signed open refused");
            source.set_online(true).await.expect("setup: online switch refused");
            source.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
            let epoch = source.session_epoch();
            let written = source.create(epoch, "Note".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: local row refused");
            let id = written.optimistic_value.expect("setup: local create returned no row").id;
            let kept = stored(source.read_row(epoch, "Note".into(), id.clone()).await.expect("setup: local read refused"));
            assert!(matches!(&kept, Some((found, _, cells)) if *found == id && cells == &[Cell::Text { value: "held".into() }]), "setup: {name}: stored identity or cells");
            let original = source.session_status().expect("setup: status refused");
            assert!(original.phase == SessionStanding::Active && original.identity.is_some(), "setup: {name}: the login gave no verified access");
            source.close_database().await.expect("setup: source close refused");
            histories.push((id, kept, original.identity));
        }
        let (ported_id, ported_kept, ported_identity) = histories.pop().expect("setup: no ported account history");
        let (id, kept, identity) = histories.pop().expect("setup: no account history");
        let (control_id, control_kept, control_identity) = histories.pop().expect("setup: no device history");

        // Setup, before any scope change: the account file itself opens without ports, then keeps its session and row.
        let unported = bare("source.sqlite", "account").await.expect("setup: unchanged account declaration refused without ports");
        let seen = unported.read_row(unported.session_epoch(), "Note".into(), id.clone()).await;
        assert!(matches!(seen, Err(DbError::NoSession { .. })), "setup: the account row without ports did not give NoSession");
        unported.close_database().await.expect("setup: unported account close refused");
        let originals = [
            ("control.sqlite", "device", &control_stand, &control_id, &control_kept, &control_identity),
            ("source.sqlite", "account", &source_stand, &id, &kept, &identity),
            ("ported.sqlite", "account", &ported_stand, &ported_id, &ported_kept, &ported_identity),
        ];
        for (name, partition, stand, id, kept, identity) in originals {
            let revalidated = signed(name, partition, stand).await.expect("setup: signed revalidation open refused");
            revalidated.set_online(false).await.expect("setup: revalidation offline switch refused");
            let status = revalidated.session_status().expect("setup: revalidation status refused");
            assert!(status.phase == SessionStanding::Active && status.identity == *identity, "setup: {name}: the original session did not return");
            let seen = revalidated.read_row(revalidated.session_epoch(), "Note".into(), id.clone()).await;
            assert!(matches!(seen.map(stored), Ok(ref row) if row == kept), "setup: {name}: the original row did not return");
            revalidated.close_database().await.expect("setup: revalidation close refused");
        }

        for attempt in 1..=2 {
            let control = bare("control.sqlite", "device").await.unwrap_or_else(|error| panic!("control: signed device history, open {attempt} without ports: {error:?}"));
            let seen = control.read_row(control.session_epoch(), "Note".into(), control_id.clone()).await;
            assert!(matches!(seen.map(stored), Ok(ref row) if *row == control_kept), "control: device row on open {attempt}");
            control.close_database().await.expect("control: close refused");
        }

        // Every target open runs. An unexpected success is recorded, observed and closed; with ports its session too.
        let judged = async |opened: Result<Arc<Database>, DbError>, id: &str, kept: &Option<(String, i64, Vec<Cell>)>, ported: Option<Option<u64>>| match opened {
            Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => None,
            Err(error) => Some(format!("expected Config(InvalidFormat), got {error:?}")),
            Ok(database) => {
                let session = match ported {
                    Some(identity) => {
                        let offline = database.set_online(false).await.err();
                        let matching = matches!(database.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity == identity);
                        format!("; session Active and matching: {matching}; offline switch error: {offline:?}")
                    }
                    None => String::new(),
                };
                let seen = database.read_row(database.session_epoch(), "Note".into(), id.to_owned()).await;
                let exposed = matches!(seen.map(stored), Ok(ref row) if row == kept);
                let closed = database.close_database().await.err();
                Some(format!("accepted the widening; original account row readable: {exposed}{session}; close error: {closed:?}"))
            }
        };
        let mut failures = Vec::new();
        for attempt in 1..=2 {
            let outcome = judged(bare("source.sqlite", "device").await, &id, &kept, None).await;
            eprintln!("target open {attempt}: {}", outcome.as_deref().unwrap_or("Config(InvalidFormat)"));
            failures.extend(outcome.map(|what| format!("target open {attempt}: {what}")));
        }
        for attempt in 1..=2 {
            let outcome = judged(signed("ported.sqlite", "device", &ported_stand).await, &ported_id, &ported_kept, Some(ported_identity)).await;
            eprintln!("signed target open {attempt}: {}", outcome.as_deref().unwrap_or("Config(InvalidFormat)"));
            failures.extend(outcome.map(|what| format!("signed target open {attempt}: {what}")));
        }

        for (name, partition, stand, id, kept, identity) in originals {
            match signed(name, partition, stand).await {
                Err(error) => failures.push(format!("{name}: signed reopen refused: {error:?}")),
                Ok(restored) => {
                    if let Err(error) = restored.set_online(false).await { failures.push(format!("{name}: offline switch refused: {error:?}")); }
                    if !matches!(restored.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity == *identity) {
                        failures.push(format!("{name}: the original session is not active"));
                    }
                    let seen = restored.read_row(restored.session_epoch(), "Note".into(), id.clone()).await;
                    if !matches!(seen.map(stored), Ok(ref row) if row == kept) { failures.push(format!("{name}: the original row ID, cells or revision changed")); }
                    if let Err(error) = restored.close_database().await { failures.push(format!("{name}: close refused: {error:?}")); }
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}

const NOTE_EVENTS: &str = "subscription NoteEvents { noteChanged { __typename id text rank } }";
const TAG_EVENTS: &str = "subscription TagEvents { tagChanged { __typename id } }";

fn drafted_note(text: &str, rank: i64, draft: Cell) -> Vec<(String, Vec<Cell>)> {
    vec![("1".into(), vec![Cell::Text { value: text.into() }, Cell::Int { value: rank }, draft])]
}

/// A claimed reader of Note 1 and the rows of its first snapshot.
async fn note_reader(database: &Database, fetch: ReadFetch) -> (Arc<ReadStream>, u64, Vec<WireRow>) {
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Entity { model: "Note".into(), id: "1".into(), fetch });
    let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("setup: claim refused") };
    let first = bounded("first value", stream.pull(reader)).await;
    let Ok(Some(ReadValue::Snapshot { rows, .. })) = first else { panic!("setup: no first snapshot: {first:?}") };
    (stream, reader, rows)
}

/// Applies the next values of one reader to its rows until they are `wanted`.
async fn read_until(stream: &ReadStream, reader: u64, rows: &mut Vec<WireRow>, wanted: &[(String, Vec<Cell>)]) {
    while row_contents(rows) != wanted {
        match bounded("next value", stream.pull(reader)).await {
            Ok(Some(ReadValue::Snapshot { rows: next, .. })) => *rows = next,
            Ok(Some(ReadValue::Delta { edits, .. })) => *rows = apply(std::mem::take(rows), &edits).expect("edits that do not apply"),
            Ok(Some(ReadValue::State { .. })) => {}
            other => panic!("no rows {wanted:?}: got {other:?}, holding {rows:?}"),
        }
    }
}

async fn held_channels(database: &Database) -> u64 { database.subscription_census().await.expect("census refused").subscriptions }

fn subscribes(frame: &Value, document: &str) -> bool { frame["t"] == "subscribe" && frame["query"] == document }

fn shared_note_model() -> ModelSpec { serde_json::from_value(serde_json::from_str::<Value>(&schema()).unwrap()["models"][0].clone()).unwrap() }

/// A signed database over the cable with note 1 stored and a registered events reader of `Tag`.
struct CableStand { http: Arc<SignedPeer>, cable: CableTransport, database: Arc<Database>, tags: Arc<ReadStream>, tags_reader: u64, control_socket: usize, control: Value, directory: tempfile::TempDir }

async fn cable_stand(keys: (Peer, String, String), model: ModelSpec) -> CableStand { cable_stand_on(keys, model, TestClock::new(1_000)).await }

/// `cable_stand` over a clock that the test keeps.
async fn cable_stand_on(keys: (Peer, String, String), model: ModelSpec, clock: Arc<TestClock>) -> CableStand { cable_stand_with(keys, model, None, clock).await }

/// `cable_stand_on` with one more declared model and the operation of its channel, which no reader holds yet.
async fn cable_stand_with(keys: (Peer, String, String), model: ModelSpec, also: Option<(ModelSpec, OperationDefinition)>, clock: Arc<TestClock>) -> CableStand {
    let (http, cable, database, directory) = cable_database(keys, model, also, clock).await;
    let tags = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
    let ReadClaim::Claimed { reader: tags_reader } = tags.claim_reader().await else { panic!("setup: the control claim was refused") };
    // `Ready` is the registration signal of this reader. It is not proof of a server acknowledgement.
    let ready = bounded("control registration", tags.pull(tags_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the control reader is not ready: {ready:?}");
    let (control_socket, control) = cable.sent(|frame| subscribes(frame, TAG_EVENTS)).await.expect("setup: no control subscribe");
    CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory }
}

/// The signed-in database with note 1 stored and the channel of `Tag` declared, before any reader asks for a channel.
/// `cable_stand_with` and V791 start from it.
async fn cable_database(keys: (Peer, String, String), model: ModelSpec, also: Option<(ModelSpec, OperationDefinition)>, clock: Arc<TestClock>) -> (Arc<SignedPeer>, CableTransport, Arc<Database>, tempfile::TempDir) { cable_database_in(keys, model, also, clock, Arc::new(Vault::default())).await }

/// The schema and the operations of a cable database, so that a reopen declares the same ones.
fn cable_declaration(model: ModelSpec, also: Option<(ModelSpec, OperationDefinition)>) -> (String, OpenOptions) {
    // In `cable_stand_with` `Tag` is the control: another channel on the same socket, held to the end, so a lost connection cannot pass as a channel that was withdrawn or never granted. V791 claims `Tag` as its only channel.
    let mut control = ModelSpec::new("Tag", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    control.listens = vec![serde_json::from_value(json!({"subscription":"TagEvents"})).unwrap()];
    let mut options = operations();
    options.operations.push(OperationDefinition { name: "NoteEvents".into(), document: NOTE_EVENTS.into() });
    options.operations.push(OperationDefinition { name: "TagEvents".into(), document: TAG_EVENTS.into() });
    let mut models = vec![model, control];
    if let Some((model, operation)) = also {
        models.push(model);
        options.operations.push(operation);
    }
    (json!({"models":models,"operations":[]}).to_string(), options)
}

/// `cable_database` over a credential store that the test keeps.
async fn cable_database_in((peer, server_key, pin): (Peer, String, String), model: ModelSpec, also: Option<(ModelSpec, OperationDefinition)>, clock: Arc<TestClock>, credentials: Arc<dyn CredentialStore>) -> (Arc<SignedPeer>, CableTransport, Arc<Database>, tempfile::TempDir) {
    let http = Arc::new(SignedPeer::new(peer));
    http.generation.store(7, Ordering::SeqCst);
    let cable = CableTransport::new(http.clone(), pin.clone());
    let mut ports = signed_ports(http.clone(), server_key, pin, credentials);
    ports.executor = Some(Arc::new(cable.clone()));
    let (schema, options) = cable_declaration(model, also);
    let directory = tempfile::tempdir().unwrap();
    let database = OpenDatabase::new().open_with_clock(Config { path: Some(directory.path().join("cable.sqlite").to_str().unwrap().to_owned()) }, schema, ports, clock, options, None).await.expect("database open refused");
    database.set_online(true).await.unwrap();
    database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
    database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), vec!["1".into()]).await.expect("setup: seed refused");
    (http, cable, database, directory)
}

/// A shared id would hide which channel a later frame names.
fn assert_distinct_channel_ids(control: &Value, target: &Value) {
    let ids = [&control["id"], &target["id"]];
    let valid = |id: &&Value| id.as_str().is_some_and(|id| (1..=64).contains(&id.len()) && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')));
    assert!(ids.iter().all(valid) && ids[0] != ids[1], "the control and target subscriptions need distinct valid ids: {ids:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_entity_reader_does_not_hold_the_channel_of_a_cancelled_active_reader() {
    let keys = Peer::new();
    within(async {
        let mut model = shared_note_model();
        let mut draft = FieldSpec::scalar("draft", ScalarKind::Str);
        (draft.nullable, draft.optional, draft.merge) = (true, true, Some(crate::schema::MergeRule::Local));
        model.fields.push(draft);
        model.changes = vec![serde_json::from_value(json!({"area":"notes","relation":"byId","parameter":null})).unwrap()]; // What a Never reader follows.
        model.relations[0].updates = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = cable_stand(keys, model).await;
        let baseline = held_channels(&database).await;
        let (passive, passive_reader, mut passive_rows) = note_reader(&database, ReadFetch::Never).await;
        assert_eq!(row_contents(&passive_rows), drafted_note("1-7", 7, Cell::Null), "setup: passive snapshot");
        let passive_only = held_channels(&database).await;
        // A frame before this journal index cannot be an effect of the action after it.
        let before_active = cable.journal().entries.len();
        let (active, active_reader, mut active_rows) = note_reader(&database, ReadFetch::Stale).await;
        assert_eq!(row_contents(&active_rows), drafted_note("1-7", 7, Cell::Null), "setup: active snapshot");
        let (target_socket, target) = cable.sent(|frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no target subscribe");
        assert_distinct_channel_ids(&control, &target);
        // The peer queues `subscribed` before it journals a subscribe, so this `next` follows it on the socket.
        // Its arrival does not prove that the client processed the acknowledgement.
        cable.push(target_socket, json!({"t":"next","id":target["id"],"result":{"data":{"noteChanged":{"__typename":"Note","id":"1","text":"live","rank":8}}}}));
        read_until(&active, active_reader, &mut active_rows, &drafted_note("live", 8, Cell::Null)).await;
        let with_active = held_channels(&database).await;
        let before_cancel = cable.journal().entries.len();
        tokio::time::timeout(Duration::from_secs(1), active.cancel()).await.expect("the cancellation was not acknowledged");
        let after_release = held_channels(&database).await;
        let counts = (baseline, passive_only, with_active, after_release);
        // Required before the local write, so that write cannot be what withdraws. Failed counts skip to their own assert.
        if counts == (1, 1, 2, 1) {
            let withdrawn = cable.sent(|frame| frame["t"] == "unsubscribe" && frame["id"] == target["id"]).await;
            assert!(withdrawn.is_some(), "no unsubscribe of the target before the local write");
        }
        database.set_local(database.session_epoch(), "Note".into(), "1".into(), "draft".into(), json!("kept").to_string()).await.expect("local write refused");
        read_until(&passive, passive_reader, &mut passive_rows, &drafted_note("live", 8, Cell::Text { value: "kept".into() })).await;
        cable.push(control_socket, json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t1"}}}}));
        let control_event = bounded("control after release", tags.pull(tags_reader)).await;
        let cut = cable.journal(); // Before the close, which withdraws on its own.
        // Handed to the peer up to the cut. A listed read is no proof that the client applied its reply.
        let reads = http.exchanges.lock().unwrap().iter().map(|read| (read.operation.clone(), read.variables.clone(), read.generation)).collect::<Vec<_>>();
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert_eq!(counts, (1, 1, 2, 1), "channels with the control (before the target, passive only, with the active reader, after its release); reads up to the cut: {reads:?}");
        assert!(matches!(&control_event, Ok(Some(ReadValue::Event { id, .. })) if id == "t1"), "no control delivery after the release: {control_event:?}");
        assert!(!cut.dropped, "the journal dropped evidence");
        let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>();
        assert_eq!(lifecycle, [&Entry::Opened(0)], "one socket, open up to the cut");
        let (at, frames): (Vec<_>, Vec<_>) = cut.entries.iter().enumerate().filter_map(|(at, entry)| match entry { Entry::Sent(socket, frame) => Some((at, (*socket, frame["t"].clone(), frame["id"].clone()))), _ => None }).unzip();
        let expected = [(0, json!("subscribe"), control["id"].clone()), (0, json!("subscribe"), target["id"].clone()), (0, json!("unsubscribe"), target["id"].clone())];
        assert_eq!(frames, expected, "the client frames up to the cut");
        assert!(at[1] >= before_active && at[2] >= before_cancel, "a frame was sent before the action it answers: frames at {at:?}, active reader at {before_active}, cancel at {before_cancel}");
    }).await;
}

/// V775: an update of a released subscription, still on the wire when an equal one starts on the same socket, reaches
/// neither the new reader nor the stored row. The peer keeps its order: that update leaves before the peer processes
/// the unsubscribe, ahead of the new confirmation. A later control event shows that the client received both. The change
/// log, up to the commit of a second control row, lists every commit of the Note, also one a later value covers.
#[tokio::test(flavor = "multi_thread")]
async fn reacquired_channel_rejects_the_update_in_flight_from_its_released_subscription() {
    let keys = Peer::new();
    within(async {
        let mut model = shared_note_model();
        model.relations[0].updates = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = cable_stand(keys, model).await;
        let stored = || { let database = database.clone(); async move {
            database.read_row(database.session_epoch(), "Note".into(), "1".into()).await.expect("stored read refused").expect("Note 1 is not stored")
        } };
        let update = |id: &Value, text: &str, rank: i64| json!({"t":"next","id":id,"result":{"data":{"noteChanged":{"__typename":"Note","id":"1","text":text,"rank":rank}}}});
        let shows = |text: &str, rank: i64| vec![("1".to_string(), vec![Cell::Text { value: text.into() }, Cell::Int { value: rank }])];
        let tagged = |id: &str| json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":id}}}});
        let (seed_exchanges, seed_handoffs) = (http.exchanges.lock().unwrap().len(), http.handoffs.lock().unwrap().len());

        // Each lease is an events reader of Note: it holds the channel and reads nothing over HTTP.
        let note_events = || { let database = database.clone(); async move {
            let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Note".into() });
            let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("setup: the Note events claim was refused") };
            (stream, reader)
        } };
        // The id and the rows before and after of one event. Any other result of a pull is kept as text.
        type Change = Result<(String, Option<Note>, Option<Note>), String>;
        let event = |stream: Arc<ReadStream>, reader: u64| async move { match bounded("Note event", stream.pull(reader)).await {
            Ok(Some(ReadValue::Event { id, before, after, .. })) => Change::Ok((id, before.map(|row| (row.id, row.cells)), after.map(|row| (row.id, row.cells)))),
            other => Change::Err(format!("{other:?}")),
        } };
        let changed = |before: Note, after: Note| Change::Ok(("1".into(), Some(before), Some(after)));
        let (live, current) = (shows("live", 8).remove(0), shows("current", 10).remove(0));

        let (old, old_reader) = note_events().await;
        let ready = bounded("first lease", old.pull(old_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the first reader is not ready: {ready:?}");
        let (socket, target) = cable.sent(|frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no target subscribe");
        assert_distinct_channel_ids(&control, &target);
        assert_eq!(socket, control_socket, "setup: one socket for both channels");
        assert_eq!(held_channels(&database).await, 2, "setup: the first lease is not held");
        cable.push(socket, update(&target["id"], "live", 8));
        assert_eq!(event(old.clone(), old_reader).await, changed(note("1", 7), live.clone()), "setup: the first live delivery");
        let prior = stored().await;

        // Valid when the peer sends it: the subscription is still held on both sides.
        let before_hold = cable.journal().entries.len();
        let release = cable.hold(socket);
        cable.push(socket, update(&target["id"], "stale", 9));
        tokio::time::timeout(Duration::from_secs(1), old.cancel()).await.expect("the cancellation was not acknowledged");
        assert_eq!(held_channels(&database).await, 1, "setup: the target lease is not released");
        cable.sent_after(before_hold, |frame| frame["t"] == "unsubscribe" && frame["id"] == target["id"]).await.expect("setup: no unsubscribe of the target behind the hold");

        let before_new = cable.journal().entries.len();
        let (new, new_reader) = note_events().await;
        let (new_socket, renewed) = cable.sent_after(before_new, |frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no new target subscribe");
        assert_eq!(new_socket, socket, "setup: the new subscription left the socket");
        assert_eq!(held_channels(&database).await, 2, "setup: the new lease is not held");

        // The change log takes no channel lease. It starts before the client can receive the old update.
        let log = database.subscribe_values(database.session_epoch(), ReadRequest::Changes);
        let ReadClaim::Claimed { reader: log_reader } = log.claim_reader().await else { panic!("setup: the changes claim was refused") };
        let ready = bounded("changes registration", log.pull(log_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the change log is not ready: {ready:?}");
        assert_eq!(held_channels(&database).await, 2, "setup: the change log changed the channel rights");

        // The wire now holds the old update, then the new confirmation, then the control event.
        cable.push(control_socket, tagged("t1"));
        release.send(()).expect("setup: the delivery ended while held");
        let control_event = bounded("control after the old update", tags.pull(tags_reader)).await;
        let row_after_control = stored().await;
        let old_end = (bounded("retired reader", old.pull(old_reader)).await, bounded("retired reader again", old.pull(old_reader)).await);
        // Printed before any assertion, so a repeated id or a missing later value keeps what was seen.
        eprintln!("V775 ids: control {}, retired {}, renewed {}; prior {prior:?}; row after the first control {row_after_control:?}; control {control_event:?}; retired reader {old_end:?}; journal {:?}", control["id"], target["id"], renewed["id"], cable.journal().entries);

        cable.push(socket, update(&renewed["id"], "current", 10));
        let new_ready = bounded("second lease", new.pull(new_reader)).await;
        // Every event of the second lease up to the current value, in order. An earlier one is kept.
        let mut events: Vec<Change> = Vec::new();
        loop {
            let next = event(new.clone(), new_reader).await;
            let done = !matches!(&next, Ok((_, _, after)) if after.as_ref() != Some(&current)); // A failed pull ends it too.
            events.push(next);
            if done { break; }
        }
        // A new control row, pushed after the current value was seen, ends the observed part of the change log.
        cable.push(control_socket, tagged("t2"));
        let marker = ("Tag".to_string(), "t2".to_string());
        let mut commits: Vec<(i64, Vec<(String, String)>)> = Vec::new();
        while !commits.iter().any(|(_, rows)| rows.contains(&marker)) {
            match bounded("change up to the marker", log.pull(log_reader)).await {
                Ok(Some(ReadValue::Changes { revision, rows })) => commits.push((revision, rows.into_iter().map(|row| (row.model, row.id)).collect())),
                other => panic!("no marker in the change log: got {other:?} after {commits:?}; row after the first control {row_after_control:?}; new reader {new_ready:?} {events:?}"),
            }
        }
        let landed = stored().await;
        let cut = cable.journal(); // Before the close, which withdraws on its own.
        database.close_database().await.unwrap();

        // Read after the close, so a later request cannot escape.
        let later_exchanges = http.exchanges.lock().unwrap().split_off(seed_exchanges);
        let later_handoffs = http.handoffs.lock().unwrap().split_off(seed_handoffs);
        eprintln!("V775 after: new reader {new_ready:?} {events:?}; commits {commits:?}; landed {landed:?}; exchanges {later_exchanges:?}; handoffs {later_handoffs:?}; journal {:?}", cut.entries);

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence");
        assert!(matches!(&control_event, Ok(Some(ReadValue::Event { id, .. })) if id == "t1"), "no control delivery behind the old update: {control_event:?}");
        assert_eq!(row_after_control, prior, "the update of the released subscription wrote the stored row");
        assert!(commits.iter().all(|(_, rows)| !rows.is_empty()), "a commit with unknown rows: {commits:?}");
        let note_commits = commits.iter().filter(|(_, rows)| rows.iter().any(|(model, id)| model == "Note" && id == "1")).map(|(revision, _)| *revision).collect::<Vec<_>>();
        assert_eq!(note_commits, [landed.revision], "the commits of Note 1 up to the marker are not the stored current value alone: {commits:?}");
        assert!(matches!(new_ready, Ok(Some(ReadValue::Ready))), "the second reader is not ready: {new_ready:?}");
        assert_eq!(events, [changed(live.clone(), current.clone())], "the events of the second lease up to the current value");
        assert_eq!((landed.id.clone(), landed.cells.clone()), current, "the stored current value");
        assert_eq!(old_end, (Ok(Some(ReadValue::Ended { cause: EndCause::Cancelled })), Ok(None)), "the retired reader after its cancellation");
        // A read could repair a stale write before it is seen.
        assert_eq!((later_exchanges, later_handoffs), (Vec::<Exchange>::new(), Vec::<&str>::new()), "a request left after the seed");
        let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>();
        assert_eq!(lifecycle, [&Entry::Opened(0)], "one socket, open up to the cut");
        let frames = cut.entries.iter().filter_map(|entry| match entry { Entry::Sent(_, frame) => Some((frame["t"].clone(), frame["id"].clone())), _ => None }).collect::<Vec<_>>();
        let expected = [(json!("subscribe"), control["id"].clone()), (json!("subscribe"), target["id"].clone()), (json!("unsubscribe"), target["id"].clone()), (json!("subscribe"), renewed["id"].clone())];
        assert_eq!(frames, expected, "the client frames up to the cut");
        // Last: a repeated id must not hide what it did to the data.
        assert_distinct_channel_ids(&control, &renewed);
        assert_ne!(renewed["id"], target["id"], "the new subscription repeats the id of the released one");
    }).await;
}

const CHANGE_FEED: &str = "subscription ChangeFeed { changes { area id kind } }";

/// The stored Notes 1 and 2 before any later lookup, their later node reads, and every exchange of the run.
type Routed = ([Option<Note>; 2], [Option<Note>; 2], Vec<Exchange>);

/// Note and Tag, both named by the change records of one feed, which only Tag declares.
fn feed_models() -> [ModelSpec; 2] {
    let mut model = shared_note_model();
    model.changes = vec![serde_json::from_value(json!({"area":"notes","relation":"byId","parameter":null})).unwrap()];
    // Tag shares no association and no area with Note. Its declared change names a remote read that nothing opens.
    let mut tag = ModelSpec::new("Tag", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    let mut all = RelationSpec::global("all");
    all.remote = Some(serde_json::from_value(json!({"operation":"Tags","shape":{"type":"list","coverage":"complete"},"stale_time":"1.hour","empty_stale_time":null,"selects_page_info":false,"page_size":null,"root":null,"variables":{}})).unwrap());
    tag.relations.push(all);
    tag.changes = vec![serde_json::from_value(json!({"area":"tags","relation":"all","parameter":null})).unwrap()];
    tag.change_feed = Some(crate::schema::ChangeFeed { subscription: "ChangeFeed".into(), root: "changes".into(), area: "area".into(), kind: "kind".into(), id: "id".into() });
    [model, tag]
}

/// A signed database whose change feed is held by the registered events reader of one model.
struct HeldFeed { http: Arc<SignedPeer>, cable: CableTransport, database: Arc<Database>, clock: Arc<TestClock>, events: Arc<ReadStream>, events_reader: u64, socket: usize, feed: Value, directory: tempfile::TempDir }

async fn held_feed((peer, server_key, pin): (Peer, String, String), models: [ModelSpec; 2], document: &str, holder: &str) -> HeldFeed {
    let http = Arc::new(SignedPeer::new(peer));
    http.generation.store(7, Ordering::SeqCst);
    let cable = CableTransport::new(http.clone(), pin.clone());
    let mut ports = signed_ports(http.clone(), server_key, pin, Arc::new(Vault::default()));
    ports.executor = Some(Arc::new(cable.clone()));
    let mut options = operations();
    options.operations.push(OperationDefinition { name: "ChangeFeed".into(), document: document.into() });
    options.operations.push(OperationDefinition { name: "Tags".into(), document: "query Tags { tags { __typename id } }".into() });
    options.operations.push(OperationDefinition { name: "NoteEvents".into(), document: NOTE_EVENTS.into() });
    let directory = tempfile::tempdir().unwrap();
    let clock = TestClock::new(1_000);
    let database = OpenDatabase::new().open_with_clock(Config { path: Some(directory.path().join("routed.sqlite").to_str().unwrap().to_owned()) }, json!({"models":models,"operations":[]}).to_string(), ports, clock.clone(), options, None).await.expect("database open refused");
    database.set_online(true).await.unwrap();
    database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");

    let events = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: holder.into() });
    let ReadClaim::Claimed { reader: events_reader } = events.claim_reader().await else { panic!("setup: the {holder} claim was refused") };
    let ready = bounded("holder registration", events.pull(events_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the {holder} reader is not ready: {ready:?}");
    let (socket, feed) = cable.sent(|frame| subscribes(frame, document)).await.expect("setup: no change feed subscribe");
    HeldFeed { http, cable, database, clock, events, events_reader, socket, feed, directory }
}

/// The run used one socket and sent nothing on it but the subscribe of the feed.
fn assert_only_the_feed(http: &SignedPeer, cut: &super::cable_peer::Journal, feed: &Value) {
    assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
    assert!(!cut.dropped, "the journal dropped evidence");
    let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>();
    assert_eq!(lifecycle, [&Entry::Opened(0)], "setup: one socket and no gap");
    let sent = cut.entries.iter().filter_map(|entry| match entry { Entry::Sent(_, frame) => Some((frame["t"].clone(), frame["id"].clone())), _ => None }).collect::<Vec<_>>();
    assert_eq!(sent, [(json!("subscribe"), feed["id"].clone())], "setup: one subscription for the whole run");
}

/// Stores Notes 1 and 2, then delivers the change frames, each a list of (area, id), on the feed that only the events
/// reader of `holder` keeps. The first record of the holder is observed before anything else is read. With the holder
/// `Tag`, Note has no reader of any kind and does not declare the feed.
async fn routed_over_the_held_channel(keys: (Peer, String, String), holder: &str, frames: &[&[(&str, &str)]]) -> Routed {
    let HeldFeed { http, cable, database, clock, events, events_reader, socket, feed, directory: _directory } = held_feed(keys, feed_models(), CHANGE_FEED, holder).await;
    let lookup = |id: &'static str| { let database = database.clone(); async move {
        database.node(database.session_epoch(), "Note".into(), "byId".into(), id.into(), false).await.expect("node read refused").map(|row| (row.id, row.cells))
    } };
    let stored = |id: &'static str| { let database = database.clone(); async move {
        database.read_row(database.session_epoch(), "Note".into(), id.into()).await.expect("stored read refused").map(|row| (row.id, row.cells))
    } };
    assert_eq!((lookup("1").await, lookup("2").await), (Some(note("1", 7)), Some(note("2", 7))), "setup: the stored Notes");

    // Request records are kept as evidence for the log. Their reasons do not tell when a request was scheduled.
    let requests = database.requests();
    let ReadClaim::Claimed { reader: requests_reader } = requests.claim_reader().await else { panic!("setup: the requests claim was refused") };
    let ready = bounded("request watch", requests.pull(requests_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the requests reader is not ready: {ready:?}");

    // Past the one second reuse of a node read, far inside its stale time of one hour.
    clock.advance(2_000);
    http.generation.store(8, Ordering::SeqCst);
    for records in frames {
        let changes: Vec<Value> = records.iter().map(|(area, id)| json!({"area":area,"id":id,"kind":"updated"})).collect();
        cable.push(socket, json!({"t":"next","id":feed["id"],"result":{"data":{"changes":changes}}}));
    }
    let held_area = if holder == "Tag" { "tags" } else { "notes" };
    let (_, held_id) = *frames.iter().flat_map(|records| records.iter()).find(|record| record.0 == held_area).expect("setup: no record of the holder");
    let witness = bounded("change of the holder", events.pull(events_reader)).await;
    assert!(matches!(&witness, Ok(Some(ReadValue::Event { area, id, .. })) if area == held_area && id == held_id), "the first {holder} event is not its own change, from a misrouted or unprocessed record: {witness:?}");

    let prior = [stored("1").await, stored("2").await];
    let later = [lookup("1").await, lookup("2").await];
    lookup("3").await; // An uncached Note closes the request list.
    loop {
        let next = bounded("request record", requests.pull(requests_reader)).await;
        let Ok(Some(ReadValue::Request { operation, variables_json, reason })) = next else { panic!("setup: no request record: {next:?}") };
        eprintln!("{holder} holds, frames {frames:?}: request {operation} {variables_json} {reason:?}");
        if operation == "NoteNode" && serde_json::from_str::<Value>(&variables_json).unwrap() == json!({"id":"3"}) { break; }
    }
    let cut = cable.journal(); // Before the close, which withdraws on its own.
    database.close_database().await.unwrap();

    assert_only_the_feed(&http, &cut, &feed);
    // Read after the close, so a later request cannot escape.
    let exchanges = http.exchanges.lock().unwrap().clone();
    (prior, later, exchanges)
}

/// V771: a change without values reaches the matching key of a model that nothing reads, and no other key. The channel
/// is held for another model that declares the feed, and the Tag ids repeat Note ids. The frame with only the Tag change
/// is the negative control, both record orders run, and a frame with only the change of Note 2 precedes its Tag witness.
#[tokio::test(flavor = "multi_thread")]
async fn shared_feed_change_invalidates_only_its_key_of_a_model_without_a_reader() {
    let (control, note_first, tag_first, note_alone, own_reader) = (Peer::new(), Peer::new(), Peer::new(), Peer::new(), Peer::new()); // Key generation stays outside the work bound.
    within(async {
        let read = |id: &str, generation: i64| Exchange { line: "POST https://peer.test/graphql".into(), signed: true, operation: json!("NoteNode"), document: json!(SINGLE_DOCUMENT), variables: json!({ "id": id }), generation, answered: None, moved: Vec::new() };
        let seeded = [Some(note("1", 7)), Some(note("2", 7))];
        // The read of the uncached Note 3 comes last in every run.
        let kept: Routed = (seeded.clone(), seeded.clone(), vec![read("1", 7), read("2", 7), read("3", 8)]);
        let first: Routed = (seeded.clone(), [Some(note("1", 8)), Some(note("2", 7))], vec![read("1", 7), read("2", 7), read("1", 8), read("3", 8)]);
        let second: Routed = (seeded.clone(), [Some(note("1", 7)), Some(note("2", 8))], vec![read("1", 7), read("2", 7), read("2", 8), read("3", 8)]);
        let seen = (
            routed_over_the_held_channel(control, "Tag", &[&[("tags", "2")]]).await,
            routed_over_the_held_channel(note_first, "Tag", &[&[("notes", "1"), ("tags", "2")]]).await,
            routed_over_the_held_channel(tag_first, "Tag", &[&[("tags", "2"), ("notes", "1")]]).await,
            routed_over_the_held_channel(note_alone, "Tag", &[&[("notes", "2")], &[("tags", "1")]]).await,
        );
        // Diagnostic only, never part of the oracle: shows whether the same change leads to a new read when Note itself holds the channel.
        let diagnostic = routed_over_the_held_channel(own_reader, "Note", &[&[("notes", "1")]]).await;
        eprintln!("diagnostic, Note Events holds: {diagnostic:?}");
        assert_eq!(seen, (kept, first.clone(), first, second), "(Tag change only; Note 1 then Tag in one frame; Tag then Note 1 in one frame; Note 2 frame then Tag frame), each (stored Notes 1 and 2, their later reads, every exchange)");
    }).await;
}

const VALUE_FEED: &str = "subscription ChangeFeed { changes { area id kind note { __typename id text rank } tag { __typename id label } } }";

/// What one run shows at its first public event.
#[derive(Debug, PartialEq)]
struct SiblingCut {
    /// The area, kind, id and row after of the first event. Any other result of the pull is kept as text.
    event: Result<(String, String, String, Option<Note>), String>,
    holder: Option<Note>,
    target: Option<Note>,
    /// Both rows carry one committed revision.
    one_revision: bool,
    /// The holder carries a later revision than the seeded Note.
    holder_after_seed: bool,
    later_exchanges: Vec<Exchange>,
    later_handoffs: Vec<&'static str>,
}

/// One shared frame, the holder first. Note declares `NoteEvents` with this debounce, and nothing requests it.
async fn sibling_cut(keys: (Peer, String, String), debounce: Option<&str>) -> SiblingCut {
    let [mut model, mut tag] = feed_models();
    model.listens = vec![serde_json::from_value(json!({"subscription":"NoteEvents","debounce":debounce})).unwrap()];
    model.changes[0].payload = Some("note".into());
    tag.fields.push(FieldSpec::scalar("label", ScalarKind::Str));
    tag.storage = Storage::Disk;
    tag.changes[0].payload = Some("tag".into());
    let HeldFeed { http, cable, database, clock: _clock, events, events_reader, socket, feed, directory: _directory } = held_feed(keys, [model, tag], VALUE_FEED, "Tag").await;
    let stored = |model: &'static str, id: &'static str| { let database = database.clone(); async move {
        database.read_row(database.session_epoch(), model.into(), id.into()).await.expect("stored read refused")
    } };
    database.node(database.session_epoch(), "Note".into(), "byId".into(), "1".into(), false).await.expect("setup: seed refused");
    let prior = stored("Note", "1").await.expect("setup: Note 1 is not stored");
    assert_eq!((prior.id.clone(), prior.cells.clone()), note("1", 7), "setup: the stored Note");
    assert_eq!(stored("Tag", "t1").await, None, "setup: the stored Tag");
    let (seed_exchanges, seed_handoffs) = (http.exchanges.lock().unwrap().len(), http.handoffs.lock().unwrap().len());

    // No read of the peer answers with these values.
    let changes = json!([
        {"area":"tags","id":"t1","kind":"updated","note":null,"tag":{"__typename":"Tag","id":"t1","label":"first"}},
        {"area":"notes","id":"1","kind":"updated","note":{"__typename":"Note","id":"1","text":"pushed","rank":90},"tag":null},
    ]);
    cable.push(socket, json!({"t":"next","id":feed["id"],"result":{"data":{"changes":changes}}}));
    let first = bounded("change of the holder", events.pull(events_reader)).await;
    // The first calls after the event: the public observation cut.
    let target = stored("Note", "1").await;
    let holder = stored("Tag", "t1").await;
    let cut = cable.journal(); // Before the close, which withdraws on its own.
    database.close_database().await.unwrap();

    assert_only_the_feed(&http, &cut, &feed);
    let event = match first {
        Ok(Some(ReadValue::Event { area, kind, id, after, .. })) => Ok((area, kind, id, after.map(|row| (row.id, row.cells)))),
        other => Err(format!("{other:?}")),
    };
    let one_revision = matches!((&target, &holder), (Some(target), Some(holder)) if target.revision == holder.revision);
    let holder_after_seed = holder.as_ref().is_some_and(|holder| holder.revision > prior.revision);
    // Read after the close, so a later request cannot escape.
    let later_exchanges = http.exchanges.lock().unwrap().split_off(seed_exchanges);
    let later_handoffs = http.handoffs.lock().unwrap().split_off(seed_handoffs);
    SiblingCut { event, holder: holder.map(|row| (row.id, row.cells)), target: target.map(|row| (row.id, row.cells)), one_revision, holder_after_seed, later_exchanges, later_handoffs }
}

/// V773: at the first event of a shared frame, a later sibling already has its values, from the commit of the holder.
/// The target has no reader. A debounce on its own subscription, never requested, changes nothing. The clock does not
/// move. The event carries no revision, so this does not fix the instant of its publication.
#[tokio::test(flavor = "multi_thread")]
async fn shared_feed_frame_commits_every_sibling_value_before_the_first_event() {
    let keys = [Peer::new(), Peer::new()];
    within(async {
        let [delayed_keys, undelayed_keys] = keys;
        let delayed = sibling_cut(delayed_keys, Some("1.second")).await;
        let undelayed = sibling_cut(undelayed_keys, None).await;

        let tag = ("t1".to_string(), vec![Cell::Text { value: "first".into() }]);
        let expected = || SiblingCut {
            event: Ok(("tags".into(), "updated".into(), "t1".into(), Some(tag.clone()))),
            holder: Some(tag.clone()),
            target: Some(("1".into(), vec![Cell::Text { value: "pushed".into() }, Cell::Int { value: 90 }])),
            one_revision: true,
            holder_after_seed: true,
            later_exchanges: Vec::new(),
            later_handoffs: Vec::new(),
        };
        assert_eq!([delayed, undelayed], [expected(), expected()], "(Note declares a 1 s debounce, Note declares none), each at the first event of one frame");
    }).await;
}

/// V774: each record of a shared frame has its own event, in receive order, and a repeated key chains through its
/// intermediate value. The whole frame is one commit, seen at the first event. The next frame's event follows the chain.
/// The frames alone supply these values. Event rows carry no revision, so this does not fix the instant of publication.
#[tokio::test(flavor = "multi_thread")]
async fn shared_feed_frame_keeps_the_values_of_each_record_of_one_row_in_order() {
    /// The position, area, kind, id and rows before and after of one event. Any other result of a pull is kept as text.
    type Change = Result<(u64, String, String, String, Note, Note), String>;
    #[derive(Debug, PartialEq)]
    struct Seen {
        /// Three records of the first frame, then the one record of the next frame.
        changes: [Change; 4],
        /// Stored Notes 1 and 2 right after the first event.
        first_cut: [Option<Note>; 2],
        /// At that cut both rows carry one revision.
        one_revision: bool,
        /// At that cut each row carries a later revision than its seed.
        after_seed: bool,
        next_stored: Option<Note>,
        later_exchanges: Vec<Exchange>,
        later_handoffs: Vec<&'static str>,
    }

    let keys = Peer::new();
    within(async {
        let [mut model, tag] = feed_models();
        model.changes[0].payload = Some("note".into());
        let HeldFeed { http, cable, database, clock: _clock, events, events_reader, socket, feed, directory: _directory } = held_feed(keys, [model, tag], VALUE_FEED, "Note").await;
        let stored = |id: &'static str| { let database = database.clone(); async move {
            database.read_row(database.session_epoch(), "Note".into(), id.into()).await.expect("stored read refused")
        } };
        let mut seed_revisions = Vec::new();
        for id in ["1", "2"] {
            database.node(database.session_epoch(), "Note".into(), "byId".into(), id.into(), false).await.expect("setup: seed refused");
            let row = stored(id).await.expect("setup: the Note is not stored");
            assert_eq!((row.id.clone(), row.cells.clone()), note(id, 7), "setup: the stored Note");
            seed_revisions.push(row.revision);
        }
        let (seed_exchanges, seed_handoffs) = (http.exchanges.lock().unwrap().len(), http.handoffs.lock().unwrap().len());

        // No read of the peer answers with these values. The ranks of the first frame neither rise nor fall.
        let change = |id: &str, generation: i64| json!({"area":"notes","id":id,"kind":"updated","note":{"__typename":"Note","id":id,"text":format!("{id}-{generation}"),"rank":generation},"tag":null});
        let push = |changes: Value| cable.push(socket, json!({"t":"next","id":feed["id"],"result":{"data":{"changes":changes}}}));
        let pull = || { let events = events.clone(); async move {
            match bounded("change", events.pull(events_reader)).await {
                Ok(Some(ReadValue::Event { position, area, kind, id, before: Some(before), after: Some(after) })) => Ok((position, area, kind, id, (before.id, before.cells), (after.id, after.cells))),
                other => Err(format!("{other:?}")),
            }
        } };
        push(json!([change("1", 91), change("2", 40), change("1", 90)]));
        let first = pull().await;
        // The first calls after the first event: the public observation cut.
        let cut_rows = [stored("1").await, stored("2").await];
        let second = pull().await;
        let third = pull().await;
        push(json!([change("1", 92)]));
        let fourth = pull().await;
        let next_stored = stored("1").await;
        let cut = cable.journal(); // Before the close, which withdraws on its own.
        database.close_database().await.unwrap();

        assert_only_the_feed(&http, &cut, &feed);
        let one_revision = matches!(&cut_rows, [Some(one), Some(two)] if one.revision == two.revision);
        let after_seed = cut_rows.iter().zip(&seed_revisions).all(|(row, seed)| row.as_ref().is_some_and(|row| row.revision > *seed));
        let public = |row: Option<WireRow>| row.map(|row| (row.id, row.cells));
        // Read after the close, so a later request cannot escape.
        let later_exchanges = http.exchanges.lock().unwrap().split_off(seed_exchanges);
        let later_handoffs = http.handoffs.lock().unwrap().split_off(seed_handoffs);
        let seen = Seen { changes: [first, second, third, fourth], first_cut: cut_rows.map(public), one_revision, after_seed, next_stored: public(next_stored), later_exchanges, later_handoffs };

        let start = seen.changes[0].as_ref().map_or(1, |first| first.0);
        let event = |offset: u64, id: &str, before: i64, after: i64| -> Change { Ok((start + offset, "notes".into(), "updated".into(), id.into(), note(id, before), note(id, after))) };
        let expected = Seen {
            changes: [event(0, "1", 7, 91), event(1, "2", 7, 40), event(2, "1", 91, 90), event(3, "1", 90, 92)],
            first_cut: [Some(note("1", 90)), Some(note("2", 40))],
            one_revision: true,
            after_seed: true,
            next_stored: Some(note("1", 92)),
            later_exchanges: Vec::new(),
            later_handoffs: Vec::new(),
        };
        assert_eq!(seen, expected, "one event per record in receive order, over one commit of the frame");
    }).await;
}

/// One pull of a Note events reader. The wording of an invalid end is not compared.
#[derive(Debug, PartialEq)]
enum Pulled { Ready, Changed(String, Option<Note>, Option<Note>), Invalid, Cancelled, Over, Other(String) }

#[derive(Debug, PartialEq)]
struct Refusal {
    /// The unrelated channel, behind the refusal on the same socket.
    control: Result<String, String>,
    /// The pulls of the reader that must answer for the refusal: the refused one, or the successor of the retired one.
    targeted: Vec<Pulled>,
    /// Two pulls of the reader cancelled before a successor, after the client received what was held.
    released: Option<[Pulled; 2]>,
    stored: Option<Note>,
    /// Channels held after the successor of the retired attempt received its update.
    successor_channels: Option<u64>,
    /// Every client frame up to the cut as (type, first known attempt with its id). A withdrawal of the refused
    /// attempt after its refusal is left out: the specification neither requires nor forbids it.
    frames: Vec<(String, &'static str)>,
    lifecycle: Vec<Entry>,
    /// HTTP exchanges and handoffs after the seed, read after close.
    later_requests: (Vec<Exchange>, Vec<&'static str>),
}

#[derive(Clone, Copy, PartialEq)]
enum RefusedAttempt {
    /// The confirmed attempt of the only reader.
    Live,
    /// The released attempt: sent before the peer processes its unsubscribe, received before the successor's confirmation.
    Retired,
    /// The successor, by its own id, while its confirmation is withheld.
    Pending,
}

/// One permanent scoped refusal of a Note events subscription.
async fn permanent_refusal(keys: (Peer, String, String), case: RefusedAttempt) -> Refusal {
    let mut model = shared_note_model();
    model.relations[0].updates = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
    let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = cable_stand(keys, model).await;
    let (seed_exchanges, seed_handoffs) = (http.exchanges.lock().unwrap().len(), http.handoffs.lock().unwrap().len());
    let note_events = || { let database = database.clone(); async move {
        let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Note".into() });
        let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("setup: the Note events claim was refused") };
        (stream, reader)
    } };
    let pull = |stream: Arc<ReadStream>, reader: u64| async move { match bounded("Note event", stream.pull(reader)).await {
        Ok(Some(ReadValue::Ready)) => Pulled::Ready,
        Ok(Some(ReadValue::Event { id, before, after, .. })) => Pulled::Changed(id, before.map(|row| (row.id, row.cells)), after.map(|row| (row.id, row.cells))),
        Ok(Some(ReadValue::Ended { cause: EndCause::Invalid { .. } })) => Pulled::Invalid,
        Ok(Some(ReadValue::Ended { cause: EndCause::Cancelled })) => Pulled::Cancelled,
        Ok(None) => Pulled::Over,
        other => Pulled::Other(format!("{other:?}")),
    } };
    let update = |id: &Value, text: &str, rank: i64| json!({"t":"next","id":id,"result":{"data":{"noteChanged":{"__typename":"Note","id":"1","text":text,"rank":rank}}}});
    let tagged = json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t1"}}}});
    let shows = |text: &str, rank: i64| -> Note { ("1".into(), vec![Cell::Text { value: text.into() }, Cell::Int { value: rank }]) };

    let (first, first_reader) = note_events().await;
    assert_eq!(pull(first.clone(), first_reader).await, Pulled::Ready, "setup: the first reader");
    let (socket, target) = cable.sent(|frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no target subscribe");
    assert_distinct_channel_ids(&control, &target);
    assert_eq!(socket, control_socket, "setup: one socket for both channels");
    cable.push(socket, update(&target["id"], "live", 8));
    assert_eq!(pull(first.clone(), first_reader).await, Pulled::Changed("1".into(), Some(note("1", 7)), Some(shows("live", 8))), "setup: the target attempt is not live");

    let refusal = |id: &Value| json!({"t":"error","id":id,"code":"REFUSED","retryable":false});
    let release = (case != RefusedAttempt::Live).then(|| cable.hold(socket));
    let before_release = cable.journal().entries.len();
    // The refused id of an attempt still wanted, and the journal index of its refusal.
    let mut refused = (case == RefusedAttempt::Live).then(|| (target["id"].clone(), before_release));
    if case != RefusedAttempt::Pending { cable.push(socket, refusal(&target["id"])); }
    let successor = match release {
        None => None,
        Some(release) => {
            tokio::time::timeout(Duration::from_secs(1), first.cancel()).await.expect("the cancellation was not acknowledged");
            cable.sent_after(before_release, |frame| frame["t"] == "unsubscribe" && frame["id"] == target["id"]).await.expect("setup: no unsubscribe of the target behind the hold");
            if case == RefusedAttempt::Pending { cable.withhold_confirmation(NOTE_EVENTS); }
            let before_successor = cable.journal().entries.len();
            let (stream, reader) = note_events().await;
            let (successor_socket, renewed) = cable.sent_after(before_successor, |frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no successor subscribe");
            assert_eq!(successor_socket, socket, "setup: the successor left the socket");
            // The subscribe on the wire shows its registration. Its reader is first pulled behind the control event.
            if case == RefusedAttempt::Pending {
                refused = Some((renewed["id"].clone(), cable.journal().entries.len()));
                cable.push(socket, refusal(&renewed["id"]));
            }
            Some((stream, reader, renewed, release))
        }
    };
    // The wire holds the refusal, the successor's confirmation unless it is withheld, then this control event.
    cable.push(control_socket, tagged);
    let (targeted_stream, targeted_reader, renewed, released) = match successor {
        None => (first.clone(), first_reader, None, None),
        Some((stream, reader, renewed, release)) => {
            release.send(()).expect("setup: the delivery ended while held");
            (stream, reader, Some(renewed), Some((first.clone(), first_reader)))
        }
    };
    let control_event = match bounded("control behind the refusal", tags.pull(tags_reader)).await {
        Ok(Some(ReadValue::Event { id, .. })) => Ok(id),
        other => Err(format!("{other:?}")),
    };
    let released = match released { Some((stream, reader)) => Some([pull(stream.clone(), reader).await, pull(stream, reader).await]), None => None };
    let mut targeted = Vec::new();
    let mut successor_channels = None;
    if let (RefusedAttempt::Retired, Some(renewed)) = (case, &renewed) {
        cable.push(socket, update(&renewed["id"], "current", 10));
        for _ in 0..2 { targeted.push(pull(targeted_stream.clone(), targeted_reader).await); }
        successor_channels = Some(held_channels(&database).await);
    } else {
        let mut next = pull(targeted_stream.clone(), targeted_reader).await;
        // A registration acknowledgement still unaccepted may precede the terminal once. The terminal may also outrank it.
        if case == RefusedAttempt::Pending && next == Pulled::Ready { next = pull(targeted_stream.clone(), targeted_reader).await; }
        targeted.extend([next, pull(targeted_stream.clone(), targeted_reader).await]);
    }
    let stored = database.read_row(database.session_epoch(), "Note".into(), "1".into()).await.expect("stored read refused").map(|row| (row.id, row.cells));
    let cut = cable.journal(); // Before the close, which withdraws on its own.
    database.close_database().await.unwrap();

    assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
    assert!(!cut.dropped, "the journal dropped evidence");
    let attempts = [("control", Some(&control)), ("target", Some(&target)), ("renewed", renewed.as_ref())];
    let frames = cut.entries.iter().enumerate().filter_map(|(at, entry)| {
        let Entry::Sent(_, frame) = entry else { return None };
        if refused.as_ref().is_some_and(|(id, from)| at >= *from && frame["t"] == "unsubscribe" && frame["id"] == *id) { return None; }
        let name = attempts.iter().find(|(_, attempt)| attempt.is_some_and(|attempt| attempt["id"] == frame["id"])).map_or("unknown", |(name, _)| *name);
        Some((frame["t"].as_str().unwrap_or("untyped").to_owned(), name))
    }).collect();
    let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).cloned().collect();
    // Read after the close, so a later request cannot escape.
    let later_requests = (http.exchanges.lock().unwrap().split_off(seed_exchanges), http.handoffs.lock().unwrap().split_off(seed_handoffs));
    Refusal { control: control_event, targeted, released, stored, successor_channels, frames, lifecycle, later_requests }
}

/// V777: a permanent refusal ends the reader of the attempt it names, confirmed or still awaiting confirmation. A
/// refusal of a released attempt leaves the equal successor subscribed and delivering on the same socket.
#[tokio::test(flavor = "multi_thread")]
async fn delayed_permanent_refusal_of_a_released_subscription_leaves_its_successor_usable() {
    let keys = [Peer::new(), Peer::new(), Peer::new()];
    within(async {
        let [live_keys, pending_keys, retired_keys] = keys;
        let live = permanent_refusal(live_keys, RefusedAttempt::Live).await;
        let pending = permanent_refusal(pending_keys, RefusedAttempt::Pending).await;
        let retired = permanent_refusal(retired_keys, RefusedAttempt::Retired).await;
        let shows = |text: &str, rank: i64| -> Note { ("1".into(), vec![Cell::Text { value: text.into() }, Cell::Int { value: rank }]) };
        let frames: Vec<(String, &'static str)> = [("subscribe", "control"), ("subscribe", "target"), ("unsubscribe", "target"), ("subscribe", "renewed")].map(|(kind, name)| (kind.to_string(), name)).to_vec();
        let ended = |released: Option<[Pulled; 2]>, frames: &[(String, &'static str)]| Refusal {
            control: Ok("t1".into()),
            targeted: vec![Pulled::Invalid, Pulled::Over],
            released,
            stored: Some(shows("live", 8)),
            successor_channels: None,
            frames: frames.to_vec(),
            lifecycle: vec![Entry::Opened(0)],
            later_requests: (Vec::new(), Vec::new()),
        };
        let expected_live = ended(None, &frames[..2]);
        let expected_pending = ended(Some([Pulled::Cancelled, Pulled::Over]), &frames);
        let expected_retired = Refusal {
            targeted: vec![Pulled::Ready, Pulled::Changed("1".into(), Some(shows("live", 8)), Some(shows("current", 10)))],
            stored: Some(shows("current", 10)),
            successor_channels: Some(2),
            ..ended(Some([Pulled::Cancelled, Pulled::Over]), &frames)
        };
        assert_eq!([live, pending, retired], [expected_live, expected_pending, expected_retired], "(refusal of the confirmed attempt, of the awaiting successor, delayed refusal of the released attempt)");
    }).await;
}

/// One change that the client receives while its subscription has no confirmation. Then either that attempt is confirmed,
/// or it is released and a fresh, confirmed attempt delivers its own change.
async fn change_received_before_confirmation(keys: (Peer, String, String), release: bool) {
    let mut model = shared_note_model();
    let mut draft = FieldSpec::scalar("draft", ScalarKind::Str);
    (draft.nullable, draft.optional, draft.merge) = (true, true, Some(crate::schema::MergeRule::Local));
    model.fields.push(draft);
    model.relations[0].updates = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
    let CableStand { http, cable, database, tags: _tags, tags_reader: _, control_socket, control, directory: _directory } = cable_stand(keys, model).await;
    let stored = || { let database = database.clone(); async move {
        database.read_row(database.session_epoch(), "Note".into(), "1".into()).await.expect("stored read refused").expect("Note 1 is not stored")
    } };
    let update = |id: &Value, text: &str, rank: i64| json!({"t":"next","id":id,"result":{"data":{"noteChanged":{"__typename":"Note","id":"1","text":text,"rank":rank}}}});
    let row = |text: &str, rank: i64, draft: &str| drafted_note(text, rank, Cell::Text { value: draft.into() }).remove(0);
    let (seed_exchanges, seed_handoffs) = (http.exchanges.lock().unwrap().len(), http.handoffs.lock().unwrap().len());

    // The change log takes no channel lease. It starts before the client can receive any change.
    let log = database.subscribe_values(database.session_epoch(), ReadRequest::Changes);
    let ReadClaim::Claimed { reader: log_reader } = log.claim_reader().await else { panic!("setup: the changes claim was refused") };
    let ready = bounded("changes registration", log.pull(log_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the change log is not ready: {ready:?}");

    // The first pull waits: nothing here depends on when a reader of an unconfirmed channel becomes ready.
    let note_events = || { let database = database.clone(); async move {
        let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Note".into() });
        let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("setup: the Note events claim was refused") };
        (stream, reader)
    } };
    // A read cut: a local write of its own, then the stored row. A change the store took before that write shows in it.
    let cut_at = |draft: &'static str| { let database = database.clone(); async move {
        database.set_local(database.session_epoch(), "Note".into(), "1".into(), "draft".into(), json!(draft).to_string()).await.expect("local write refused");
        database.read_row(database.session_epoch(), "Note".into(), "1".into()).await.expect("stored read refused").expect("Note 1 is not stored")
    } };

    cable.withhold_confirmation(NOTE_EVENTS);
    let before_first = cable.journal().entries.len();
    let (first, first_reader) = note_events().await;
    let (socket, target) = cable.sent_after(before_first, |frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no target subscribe");
    assert_distinct_channel_ids(&control, &target);
    assert_eq!(socket, control_socket, "setup: one socket for both channels");

    cable.push(socket, update(&target["id"], "early", 8));
    // The ping follows every frame queued before it. Its echo shows that the client received past them, and needs no commit.
    cable.push(socket, json!({"t":"ping","ts":778}));
    cable.sent_after(before_first, |frame| frame["t"] == "pong" && frame["ts"] == 778).await.expect("setup: no pong behind the early change");
    // Each cut is judged after the close, so a failing run still shows between which cuts the change landed.
    let mut holds = vec![("kept", cut_at("kept").await)];

    let (stream, reader, live, wanted, renewed) = if release {
        let before_cancel = cable.journal().entries.len();
        tokio::time::timeout(Duration::from_secs(1), first.cancel()).await.expect("the cancellation was not acknowledged");
        assert_eq!(held_channels(&database).await, 1, "setup: the target lease is not released");
        cable.sent_after(before_cancel, |frame| frame["t"] == "unsubscribe" && frame["id"] == target["id"]).await.expect("setup: no unsubscribe of the target");
        holds.push(("released", cut_at("released").await));
        cable.withhold_confirmation(NOTE_EVENTS);
        let before_new = cable.journal().entries.len();
        let (new, new_reader) = note_events().await;
        let (_, renewed) = cable.sent_after(before_new, |frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no new target subscribe");
        assert_eq!(held_channels(&database).await, 2, "setup: the new lease is not held");
        cable.push(socket, json!({"t":"ping","ts":779}));
        cable.sent_after(before_new, |frame| frame["t"] == "pong" && frame["ts"] == 779).await.expect("setup: no pong behind the new subscribe");
        holds.push(("reacquired", cut_at("reacquired").await));
        // Required before the confirmation: under the withdrawn id it would confirm the old attempt as well.
        assert_ne!(renewed["id"], target["id"], "the new attempt repeats the id of the withdrawn unconfirmed one");
        cable.push(socket, json!({"t":"subscribed","id":renewed["id"]}));
        cable.push(socket, update(&renewed["id"], "current", 10));
        (new, new_reader, renewed["id"].clone(), row("current", 10, "reacquired"), Some(renewed))
    } else {
        cable.push(socket, json!({"t":"subscribed","id":target["id"]}));
        (first, first_reader, target["id"].clone(), row("early", 8, "kept"), None)
    };

    let ready = bounded("Note reader", stream.pull(reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "release {release}: the Note reader is not ready: {ready:?}; holds {holds:?}; journal {:?}", cable.journal().entries);
    // Every event up to the wanted change, then up to a later marker change of the same stream, so a repeat or a late
    // one between them is read. Position, area, kind, id, and the rows before and after.
    type Seen = (u64, String, String, String, Option<Note>, Option<Note>);
    let mut events: Vec<Seen> = Vec::new();
    let marked = row("marker", 11, holds.last().map(|(draft, _)| *draft).unwrap());
    let mut landings = Vec::new();
    for goal in [&wanted, &marked] {
        if *goal == marked { cable.push(socket, update(&live, "marker", 11)); }
        while events.last().and_then(|event| event.5.as_ref()).is_none_or(|after| after.1[0] != goal.1[0]) {
            match bounded("Note event", stream.pull(reader)).await {
                Ok(Some(ReadValue::Event { position, area, kind, id, before, after })) => events.push((position, area, kind, id, before.map(|row| (row.id, row.cells)), after.map(|row| (row.id, row.cells)))),
                other => panic!("release {release}: no event of {goal:?}: got {other:?} after {events:?}; holds {holds:?}; journal {:?}", cable.journal().entries),
            }
        }
        landings.push(stored().await);
    }
    // A new control row, pushed after the marker change was seen, ends the observed part of the change log.
    cable.push(control_socket, json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"end"}}}}));
    let marker = ("Tag".to_string(), "end".to_string());
    let mut commits: Vec<(i64, Vec<(String, String)>)> = Vec::new();
    while !commits.iter().any(|(_, rows)| rows.contains(&marker)) {
        match bounded("change up to the marker", log.pull(log_reader)).await {
            Ok(Some(ReadValue::Changes { revision, rows })) => commits.push((revision, rows.into_iter().map(|row| (row.model, row.id)).collect())),
            other => panic!("release {release}: no marker in the change log: got {other:?} after {commits:?}; events {events:?}; holds {holds:?}; journal {:?}", cable.journal().entries),
        }
    }
    let cut = cable.journal(); // Before the close, which withdraws on its own.
    database.close_database().await.unwrap();

    // Read after the close, so a later request cannot escape.
    let later_exchanges = http.exchanges.lock().unwrap().split_off(seed_exchanges);
    let later_handoffs = http.handoffs.lock().unwrap().split_off(seed_handoffs);
    let evidence = format!("release {release}; events {events:?}; commits {commits:?}; holds {holds:?}; landings {landings:?}; exchanges {later_exchanges:?}; handoffs {later_handoffs:?}; journal {:?}", cut.entries);

    assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request; {evidence}");
    assert!(!cut.dropped, "the journal dropped evidence; {evidence}");
    for (draft, held) in &holds {
        assert_eq!((held.id.clone(), held.cells.clone()), row("1-7", 7, draft), "the change is stored at the cut {draft}; {evidence}");
    }
    // The marker row is the last commit. Every commit before it is of Note 1 alone: the local writes of the cuts, the
    // wanted change and the marker change.
    let Some(((_, last), before_marker)) = commits.split_last() else { panic!("no commit; {evidence}") };
    assert_eq!(*last, [marker], "the marker commit; {evidence}");
    let note = vec![("Note".to_string(), "1".to_string())];
    let written = holds.iter().map(|(_, held)| held).chain(&landings).map(|stored| (stored.revision, note.clone())).collect::<Vec<_>>();
    assert_eq!(before_marker, written, "the commits up to the marker; {evidence}");
    let landed = landings.iter().map(|stored| (stored.id.clone(), stored.cells.clone())).collect::<Vec<_>>();
    assert_eq!(landed, [wanted.clone(), marked.clone()], "the stored values; {evidence}");
    // A local write makes no event. The two changes follow each other on the stream, with nothing between them.
    let before_wanted = row("1-7", 7, holds.last().map(|(draft, _)| *draft).unwrap());
    let delivered = events.iter().map(|event| (event.1.as_str(), event.2.as_str(), event.3.as_str(), event.4.clone(), event.5.clone())).collect::<Vec<_>>();
    assert_eq!(delivered, [("", "", "1", Some(before_wanted), Some(wanted.clone())), ("", "", "1", Some(wanted), Some(marked))], "the events of the Note reader; {evidence}");
    assert_eq!(events[1].0, events[0].0 + 1, "the positions of the two events; {evidence}");
    assert_eq!((later_exchanges, later_handoffs), (Vec::<Exchange>::new(), Vec::<&str>::new()), "a request left after the seed; {evidence}");
    let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>();
    assert_eq!(lifecycle, [&Entry::Opened(0)], "one socket, open up to the cut; {evidence}");
    // Every client frame of the observed part: its socket, type and channel.
    let frames = cut.entries.iter().filter_map(|entry| match entry { Entry::Sent(socket, frame) => Some((*socket, frame["t"].as_str().unwrap_or_default().to_owned(), frame["id"].clone())), _ => None }).collect::<Vec<_>>();
    let sent = |kind: &str, id: &Value| (control_socket, kind.to_owned(), id.clone());
    let mut expected = vec![sent("subscribe", &control["id"]), sent("subscribe", &target["id"]), sent("pong", &Value::Null)];
    if let Some(renewed) = &renewed {
        assert_distinct_channel_ids(&control, renewed);
        expected.extend([sent("unsubscribe", &target["id"]), sent("subscribe", &renewed["id"]), sent("pong", &Value::Null)]);
    }
    assert_eq!(frames, expected, "the client frames up to the cut; {evidence}");
}

/// V778: a change received before its subscription is confirmed is not stored at the read cuts. Confirmation of that
/// attempt stores it. After release it is not stored at the cuts before and behind a fresh attempt, and the confirmation
/// of that attempt does not store it either. Each cut reads the store at one instant: a change absent at a cut and present
/// later landed after that read, and the cuts do not tell what made it land then. Nothing is claimed about the instants
/// between cuts, about events queued for a reader before a confirmation, or past the marker change.
#[tokio::test(flavor = "multi_thread")]
async fn change_received_before_confirmation_is_published_by_it_and_discarded_by_release() {
    for release in [false, true] {
        let keys = Peer::new();
        within(change_received_before_confirmation(keys, release)).await;
    }
}

/// V779: while a channel awaits confirmation and has sent no data, a change of a confirmed channel on the same socket is
/// committed. Once that channel has data held, a later change of the confirmed channel is not visible earlier than it:
/// absent at a cut before the confirmation, then in the same commit or a later one. One direction only. The pong shows
/// receipt, not what the client did with the changes. A change held back by scheduling alone, past the cut and the
/// earlier commit, would also pass. Nothing is claimed about the instant of admission or of route capture, about the
/// order inside one commit, about events queued before the confirmation or past the end marker, about the order between
/// the two event readers, or about an expired or retired attempt.
#[tokio::test(flavor = "multi_thread")]
async fn confirmed_change_commits_after_an_earlier_change_that_awaits_confirmation_on_the_same_socket() {
    let keys = Peer::new();
    within(async {
        let mut model = shared_note_model();
        let mut draft = FieldSpec::scalar("draft", ScalarKind::Str);
        (draft.nullable, draft.optional, draft.merge) = (true, true, Some(crate::schema::MergeRule::Local));
        model.fields.push(draft);
        model.relations[0].updates = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = cable_stand(keys, model).await;
        // A stored row with the revision of the commit that wrote it.
        let stored = |model: &'static str, id: &'static str| { let database = database.clone(); async move {
            database.read_row(database.session_epoch(), model.into(), id.into()).await.expect("stored read refused").map(|row| (row.revision, (row.id, row.cells)))
        } };
        let update = |id: &Value, text: &str, rank: i64| json!({"t":"next","id":id,"result":{"data":{"noteChanged":{"__typename":"Note","id":"1","text":text,"rank":rank}}}});
        let tagged = |id: &str| json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":id}}}});
        let row = |text: &str, rank: i64| drafted_note(text, rank, Cell::Text { value: "kept".into() }).remove(0);
        let (seed_exchanges, seed_handoffs) = (http.exchanges.lock().unwrap().len(), http.handoffs.lock().unwrap().len());

        let log = database.subscribe_values(database.session_epoch(), ReadRequest::Changes);
        let ReadClaim::Claimed { reader: log_reader } = log.claim_reader().await else { panic!("setup: the changes claim was refused") };
        let ready = bounded("changes registration", log.pull(log_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the change log is not ready: {ready:?}");

        cable.withhold_confirmation(NOTE_EVENTS);
        let before_target = cable.journal().entries.len();
        let notes = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Note".into() });
        let ReadClaim::Claimed { reader: notes_reader } = notes.claim_reader().await else { panic!("setup: the Note events claim was refused") };
        let (socket, target) = cable.sent_after(before_target, |frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no target subscribe");
        assert_distinct_channel_ids(&control, &target);
        assert_eq!(socket, control_socket, "setup: one socket for both channels");
        assert_eq!(held_channels(&database).await, 2, "setup: both channel leases are held");

        // One commit of the change log, its rows sorted: nothing is claimed about their order inside it.
        let commit = || { let log = log.clone(); async move {
            match bounded("change commit", log.pull(log_reader)).await {
                Ok(Some(ReadValue::Changes { revision, rows })) => {
                    let mut rows = rows.into_iter().map(|row| (row.model, row.id)).collect::<Vec<_>>();
                    rows.sort();
                    eprintln!("V779 commit {revision}: {rows:?}");
                    (revision, rows)
                }
                other => panic!("no change commit: {other:?}"),
            }
        } };
        let key = |model: &str, id: &str| (model.to_string(), id.to_string());
        let tag = |id: &str| (id.to_string(), Vec::<Cell>::new());

        // The channel of Note awaits confirmation and nothing was sent on it: the confirmed channel is not held back.
        cable.push(socket, tagged("t1"));
        let first = commit().await;
        assert_eq!((&first.1, stored("Tag", "t1").await), (&vec![key("Tag", "t1")], Some((first.0, tag("t1")))), "the confirmed change before any held data");

        cable.push(socket, update(&target["id"], "early", 8));
        cable.push(socket, tagged("t2"));
        cable.push(socket, json!({"t":"ping","ts":779}));
        cable.sent_after(before_target, |frame| frame["t"] == "pong" && frame["ts"] == 779).await.expect("setup: no pong behind the two changes");
        database.set_local(database.session_epoch(), "Note".into(), "1".into(), "draft".into(), json!("kept").to_string()).await.expect("local write refused");
        // The later change first: present here while the Note read behind it is still old, it was visible earlier.
        let held_tag = stored("Tag", "t2").await;
        let held = stored("Note", "1").await.expect("Note 1 is not stored");
        assert_eq!((&held_tag, &held.1), (&None, &row("1-7", 7)), "Tag t2 and Note 1 at the cut before confirmation; local write at revision {}; journal {:?}", held.0, cable.journal().entries);

        cable.push(socket, json!({"t":"subscribed","id":target["id"]}));
        let local = commit().await;
        assert_eq!(local, (held.0, vec![key("Note", "1")]), "the commit of the local write of the cut");
        // Both changes, in one commit or in two. Nothing else is pushed until their stored revisions are read.
        let mut landed: Vec<(i64, Vec<(String, String)>)> = Vec::new();
        while !["Note", "Tag"].iter().all(|model| landed.iter().any(|(_, rows)| rows.iter().any(|row| row.0 == *model))) {
            landed.push(commit().await);
        }
        let early = stored("Note", "1").await.expect("Note 1 is not stored");
        let later = stored("Tag", "t2").await.expect("Tag t2 is not stored");
        assert_eq!((&early.1, &later.1), (&row("early", 8), &tag("t2")), "the rows after confirmation; commits {landed:?}");
        let revisions = [first.0, local.0].into_iter().chain(landed.iter().map(|commit| commit.0)).collect::<Vec<_>>();
        assert!(revisions.windows(2).all(|pair| pair[0] < pair[1]), "the change log is not in strict revision order: {revisions:?}");
        let (note, t2) = (key("Note", "1"), key("Tag", "t2"));
        match landed.as_slice() {
            [(both, rows)] => assert_eq!((rows, early.0, later.0), (&vec![note, t2], *both, *both), "one shared commit"),
            [(one, former), (two, latter)] => assert_eq!((former, latter, early.0, later.0), (&vec![note], &vec![t2], *one, *two), "the held change, then the later one"),
            other => panic!("more than one commit for each change: {other:?}"),
        }

        // A new key, so it overwrites no evidence. Its commit ends the observed part without a wait for silence.
        cable.push(socket, tagged("end"));
        let end = commit().await;
        assert!(end.0 > revisions[revisions.len() - 1], "the end marker is not a later commit: {end:?} after {revisions:?}");
        assert_eq!((&end.1, stored("Tag", "end").await), (&vec![key("Tag", "end")], Some((end.0, tag("end")))), "the end marker");

        let ready = bounded("Note reader", notes.pull(notes_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "the Note reader is not ready: {ready:?}");
        type Seen = (String, Option<Note>, Option<Note>);
        let pulled = |stream: Arc<ReadStream>, reader: u64| async move {
            match bounded("reader event", stream.pull(reader)).await {
                Ok(Some(ReadValue::Event { id, before, after, .. })) => Ok::<Seen, String>((id, before.map(|row| (row.id, row.cells)), after.map(|row| (row.id, row.cells)))),
                other => Err(format!("{other:?}")),
            }
        };
        let note_event = pulled(notes.clone(), notes_reader).await;
        let tag_events = [pulled(tags.clone(), tags_reader).await, pulled(tags.clone(), tags_reader).await, pulled(tags.clone(), tags_reader).await];
        let retained = [stored("Note", "1").await, stored("Tag", "t1").await, stored("Tag", "t2").await];
        let cut = cable.journal(); // Before the close, which withdraws on its own.
        database.close_database().await.unwrap();

        assert_eq!(note_event, Ok(("1".into(), Some(row("1-7", 7)), Some(row("early", 8)))), "the event of the Note reader");
        assert_eq!(tag_events, ["t1", "t2", "end"].map(|id| Ok::<Seen, String>((id.into(), None, Some(tag(id))))), "the events of the Tag reader");
        assert_eq!(retained, [Some(early), Some((first.0, tag("t1"))), Some(later)], "the retained rows");

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence");
        // Read after the close, so a later request cannot escape.
        let later_exchanges = http.exchanges.lock().unwrap().split_off(seed_exchanges);
        let later_handoffs = http.handoffs.lock().unwrap().split_off(seed_handoffs);
        assert_eq!((later_exchanges, later_handoffs), (Vec::<Exchange>::new(), Vec::<&str>::new()), "a request left after the seed");
        let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>();
        assert_eq!(lifecycle, [&Entry::Opened(0)], "one socket, open up to the cut");
        let frames = cut.entries.iter().filter_map(|entry| match entry { Entry::Sent(socket, frame) => Some((*socket, frame["t"].as_str().unwrap_or_default().to_owned(), frame["id"].clone())), _ => None }).collect::<Vec<_>>();
        let sent = |kind: &str, id: &Value| (control_socket, kind.to_owned(), id.clone());
        assert_eq!(frames, [sent("subscribe", &control["id"]), sent("subscribe", &target["id"]), sent("pong", &Value::Null)], "the client frames up to the cut");
    }).await;
}

/// A Note events subscribe that the peer left unconfirmed, sent 5 s after the socket opened on a clock that now stands.
struct WithheldAttempt { stand: CableStand, clock: Arc<TestClock>, events: Arc<ReadStream>, events_reader: u64, target: Value }

async fn withheld_attempt(keys: (Peer, String, String)) -> WithheldAttempt {
    let mut model = shared_note_model();
    model.relations[0].updates = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
    let clock = TestClock::new(1_000);
    let stand = cable_stand_on(keys, model, clock.clone()).await;
    let cable = &stand.cable;
    clock.advance(5_000);
    cable.withhold_confirmation(NOTE_EVENTS);
    let from = cable.journal().entries.len();
    let events = stand.database.subscribe_values(stand.database.session_epoch(), ReadRequest::Events { model: "Note".into() });
    let ReadClaim::Claimed { reader: events_reader } = events.claim_reader().await else { panic!("setup: the Note events claim was refused") };
    // No pull here: when the local Ready arrives is a separate obligation, and the dispatch cut does not wait for it.
    let (socket, target) = cable.sent_after(from, |frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no target subscribe");
    assert_distinct_channel_ids(&stand.control, &target);
    assert_eq!(socket, stand.control_socket, "setup: one socket for both channels");
    // An earlier subscribe of the same document would be a confirmed channel that the new reader shares, with no deadline left.
    let entries = cable.journal().entries;
    assert!(!entries[..from].iter().any(|entry| matches!(entry, Entry::Sent(_, frame) if subscribes(frame, NOTE_EVENTS))), "setup: a Note subscribe left before the demand; {entries:?}");
    assert_eq!(cable.unconfirmed(), Some(target["id"].clone()), "setup: the peer confirmed the target; {entries:?}");
    // The pong follows a later input of the feed: the step that sent the subscribe, and armed its timers, is over.
    ping_round_trip(cable, socket, 1).await;
    assert_eq!(held_channels(&stand.database).await, 2, "setup: the target lease is not held");
    WithheldAttempt { stand, clock, events, events_reader, target }
}

async fn ping_round_trip(cable: &CableTransport, socket: usize, ts: u64) {
    let from = cable.journal().entries.len();
    cable.push(socket, json!({"t":"ping","ts":ts}));
    let pong = cable.sent_after(from, |frame| frame["t"] == "pong" && frame["ts"] == ts).await;
    assert!(pong.is_some(), "setup: no pong {ts}; journal {:?}", cable.journal().entries);
}

/// V780: an attempt left without confirmation on a healthy socket expires 10 s after its dispatch. Two runs, each with its
/// own database, because a silent journal does not show that an attempt is still live.
///
/// Expiry: no unsubscribe is journaled 1 ms before the limit, and at the limit the exact id is withdrawn with no further
/// input from the peer or the app. The confirmed control keeps its channel and delivers on the same socket, with the
/// journal read through that delivery.
///
/// On-time confirmation: 1 ms before the limit the peer confirms the withheld id and sends a Note change, which the Note
/// reader receives. Past the limit no unsubscribe of that id is journaled and a second change is received. An attempt
/// retired early, with its unsubscribe sent later, passes the silent cut of the expiry run and drops both frames here.
/// The Note reader is pulled only after that confirmation, `Ready` first. Nothing is claimed about `Ready` before it.
/// This run is awaited first, so a failure of the expiry run stands behind a passed control.
///
/// The socket opens 5 s before the dispatch on this clock, so a 10 s term counted from the open ends early. Each cut is
/// two ping round trips behind the clock step and rests on the scheduling of this runtime for scheduled inputs of the
/// feed, not on schedulers in general: `advance` queues a wake to each owner before it returns (`runtime/threaded.rs`,
/// `on_advance`), and an owner takes a batch, appends every due input behind it and drains both before it takes the next
/// batch. So the first ping may share that batch and pass a due input, the second cannot, and the one ordered writer puts
/// every frame sealed earlier before its pong. A deadline kept outside the schedule of the owner, or a retirement that
/// waits for a later input, is not ordered by this.
///
/// Clock evidence: a client ping carries the clock value that sent it. A subscribe carries none, and a retry that left
/// with no timer after the journal length was read looks the same as a timed one. So a Note subscribe counts in the 25 s
/// step only after the withdrawal at the limit, which itself followed a clock step. It is accepted there because a retry
/// that leaves first restarts the keepalive term. Without that withdrawal only the stamped ping counts.
///
/// Not covered: native send time, a stuck sender, the gap mark, the backoff and its retry, a confirmation after the limit,
/// a term armed by the demand instead of the dispatch, since both share one clock value here.
#[tokio::test(flavor = "multi_thread")]
async fn unconfirmed_subscription_is_withdrawn_ten_seconds_after_its_dispatch() {
    let (expiry, confirmation) = (Peer::new(), Peer::new());
    // Not started here: a future does nothing until it is awaited, at the end.
    let expiry_run = within(async {
        let WithheldAttempt { stand, clock, events: _events, events_reader: _, target } = withheld_attempt(expiry).await;
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = stand;
        let round_trip = |ts: u64| ping_round_trip(&cable, control_socket, ts);
        let withdraws = |frame: &Value| frame["t"] == "unsubscribe" && frame["id"] == target["id"];

        clock.advance(9_999);
        round_trip(2).await;
        round_trip(3).await;
        let before_limit = cable.journal();

        clock.advance(1);
        // Awaited before any other input, so that no later frame can be what makes the feed look at its deadline.
        let withdrawn = cable.sent_after(before_limit.entries.len(), withdraws).await;
        round_trip(4).await;
        round_trip(5).await;
        let at_limit = cable.journal(); // Before the close, which withdraws on its own.
        cable.push(control_socket, json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t1"}}}}));
        let control_event = bounded("control after the limit", tags.pull(tags_reader)).await;
        // The peer sends on a channel that the client may have withdrawn, so the delivery alone does not show that the
        // control is held. This pong follows every frame sealed up to the handling of that delivery.
        round_trip(6).await;
        let through_control = cable.journal();
        let channels = held_channels(&database).await;

        // The keepalive term of the socket, counted from the last pong, ends at 41 s of this clock.
        let before_timer = cable.journal().entries.len();
        clock.advance(25_000);
        let timed = cable.sent_after(before_timer, |frame| (frame["t"] == "ping" && frame["ts"] == 41_000) || (withdrawn.is_some() && subscribes(frame, NOTE_EVENTS))).await;
        let trace = cable.journal();
        database.close_database().await.unwrap();

        let evidence = format!("channels {channels}; control {control_event:?}; timed {timed:?}; cut at the limit {:?}; whole journal {:?}", at_limit.entries, trace.entries);
        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request; {evidence}");
        assert!(!trace.dropped, "the journal dropped evidence; {evidence}");
        assert!(timed.as_ref().is_some_and(|(socket, _)| *socket == control_socket), "setup: the clock does not drive a timer of the feed on the first socket; {evidence}");
        let early = before_limit.entries.iter().any(|entry| matches!(entry, Entry::Sent(_, frame) if withdraws(frame)));
        assert!(!early, "an unsubscribe of the attempt was sent before 10 s; {evidence}");
        assert!(withdrawn.is_some(), "no unsubscribe of the unconfirmed attempt at 10 s; {evidence}");
        let lifecycle = |cut: &super::cable_peer::Journal| cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).cloned().collect::<Vec<_>>();
        let frames = |cut: &super::cable_peer::Journal| cut.entries.iter().filter_map(|entry| match entry { Entry::Sent(socket, frame) => Some((*socket, frame["t"].as_str().unwrap_or_default().to_owned(), frame["id"].clone())), _ => None }).collect::<Vec<_>>();
        let sent = |kind: &str, id: &Value| (control_socket, kind.to_owned(), id.clone());
        let pong = sent("pong", &Value::Null);
        let mut expected = vec![sent("subscribe", &control["id"]), sent("subscribe", &target["id"]), pong.clone(), pong.clone(), pong.clone(), sent("unsubscribe", &target["id"]), pong.clone(), pong.clone()];
        assert_eq!(lifecycle(&at_limit), [Entry::Opened(control_socket)], "one socket, open up to the cut; {evidence}");
        assert_eq!(frames(&at_limit), expected, "the client frames up to the cut; {evidence}");
        expected.push(pong);
        assert_eq!(lifecycle(&through_control), [Entry::Opened(control_socket)], "the first socket, open through the control delivery; {evidence}");
        assert_eq!(frames(&through_control), expected, "the client frames through the control delivery; {evidence}");
        assert_eq!(lifecycle(&trace), [Entry::Opened(control_socket)], "setup: the timer step stays on the first socket; {evidence}");
        assert!(matches!(&control_event, Ok(Some(ReadValue::Event { id, .. })) if id == "t1"), "no control delivery after the limit; {evidence}");
        assert_eq!(channels, 2, "the demand of both readers after the expiry; {evidence}");
    });

    within(async {
        let WithheldAttempt { stand, clock, events, events_reader, target } = withheld_attempt(confirmation).await;
        let CableStand { http, cable, database, control_socket, control, directory: _directory, .. } = stand;
        let round_trip = |ts: u64| ping_round_trip(&cable, control_socket, ts);
        let change = |text: &str, rank: i64| json!({"t":"next","id":target["id"],"result":{"data":{"noteChanged":{"__typename":"Note","id":"1","text":text,"rank":rank}}}});
        let received = || { let events = events.clone(); async move {
            match bounded("Note event", events.pull(events_reader)).await {
                Ok(Some(ReadValue::Event { id, after, .. })) => Ok((id, after.map(|row| row.cells))),
                other => Err(format!("{other:?}")),
            }
        } };
        let event = |text: &str, rank: i64| Ok::<_, String>(("1".to_owned(), Some(vec![Cell::Text { value: text.into() }, Cell::Int { value: rank }])));

        clock.advance(9_999);
        round_trip(2).await;
        round_trip(3).await;
        cable.push(control_socket, json!({"t":"subscribed","id":target["id"]}));
        cable.push(control_socket, change("on time", 8));
        let ready = bounded("Note events registration", events.pull(events_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "the Note events reader is not ready after the confirmation: {ready:?}; {:?}", cable.journal().entries);
        let on_time = received().await;
        assert_eq!(on_time, event("on time", 8), "no delivery for a confirmation 1 ms before the limit; {:?}", cable.journal().entries);

        // 1 s and 1 ms past the term of the dispatch.
        clock.advance(1_001);
        round_trip(4).await;
        round_trip(5).await;
        cable.push(control_socket, change("survived", 9));
        let survived = received().await;
        round_trip(6).await;
        let channels = held_channels(&database).await;
        // 25 s behind the last pong, sent at 17 s of this clock: the clock drives a timer of the feed while the channel lives.
        let before_timer = cable.journal().entries.len();
        clock.advance(25_000);
        let timed = cable.sent_after(before_timer, |frame| frame["t"] == "ping" && frame["ts"] == 42_000).await;
        let trace = cable.journal(); // Before the close, which withdraws on its own.
        database.close_database().await.unwrap();

        let evidence = format!("survived {survived:?}; channels {channels}; timed {timed:?}; whole journal {:?}", trace.entries);
        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request; {evidence}");
        assert!(!trace.dropped, "the journal dropped evidence; {evidence}");
        assert!(timed.as_ref().is_some_and(|(socket, _)| *socket == control_socket), "setup: the clock does not drive a timer of the feed on the first socket; {evidence}");
        assert_eq!(survived, event("survived", 9), "no delivery past the limit on the confirmed attempt; {evidence}");
        assert_eq!(channels, 2, "the demand of both readers past the limit; {evidence}");
        assert_eq!(trace.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>(), [&Entry::Opened(control_socket)], "one socket, open; {evidence}");
        let frames = trace.entries.iter().filter_map(|entry| match entry { Entry::Sent(socket, frame) => Some((*socket, frame["t"].as_str().unwrap_or_default().to_owned(), frame["id"].clone())), _ => None }).collect::<Vec<_>>();
        let sent = |kind: &str, id: &Value| (control_socket, kind.to_owned(), id.clone());
        let pong = sent("pong", &Value::Null);
        let mut expected = vec![sent("subscribe", &control["id"]), sent("subscribe", &target["id"])];
        expected.extend(vec![pong; 6]);
        expected.push(sent("ping", &Value::Null));
        assert_eq!(frames, expected, "the client frames: no withdrawal and no new attempt; {evidence}");
    }).await;
    expiry_run.await;
}

/// What one socket holds while the Note attempt has no confirmation.
#[derive(Clone, Copy, PartialEq)]
enum HeldFrames {
    /// 40 Note changes and 200 control changes behind them, then the confirmation. Then 255 changes are held twice on
    /// the same socket: by a third channel while the Note reader stays, and by a second Note attempt after its release.
    Confirmed,
    /// 40 Note changes, then control changes up to 256 data frames with 216 of them blocked, then one ping as frame 257.
    Skewed,
    /// 128 Note changes and 128 control changes, then the release of the Note reader with no frame behind them.
    Fits,
    /// 257 data frames: 128 Note changes, then 129 control changes behind them. Neither stage alone reaches 256.
    Mixed,
    /// 257 Note changes and no control change, so nothing can leave the socket by an early commit of the control.
    Provisional,
    /// The frames of `Mixed` up to 256, then one ping as frame 257.
    ControlFrame,
}

/// The first close or pong behind the last data frames, the same behind a late probe ping when neither came without
/// it, and every close of the socket and whether the probe ping was answered, up to the return of the database close.
type Crossing = (Option<Entry>, Option<Entry>, Vec<Entry>, bool);

const MEMO_EVENTS: &str = "subscription MemoEvents { memoChanged { __typename id } }";

/// Every frame names its own record, so no later frame covers the values of an earlier one.
async fn frames_behind_an_unconfirmed_subscription(keys: (Peer, String, String), case: HeldFrames) -> Option<Crossing> {
    let mut model = shared_note_model();
    model.relations[0].updates = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
    let mut memo = ModelSpec::new("Memo", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    memo.listens = vec![serde_json::from_value(json!({"subscription":"MemoEvents"})).unwrap()];
    let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = cable_stand_with(keys, model, Some((memo, OperationDefinition { name: "MemoEvents".into(), document: MEMO_EVENTS.into() })), TestClock::new(1_000)).await;
    cable.withhold_confirmation(NOTE_EVENTS);
    let before_target = cable.journal().entries.len();
    let notes =database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Note".into() });
    let ReadClaim::Claimed { reader: notes_reader } = notes.claim_reader().await else { panic!("setup: the Note events claim was refused") };
    let (socket, target) = cable.sent_after(before_target, |frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no target subscribe");
    assert_distinct_channel_ids(&control, &target);
    assert_eq!(socket, control_socket, "setup: one socket for both channels");

    let note = |id: &Value, at: i64| json!({"t":"next","id":id,"result":{"data":{"noteChanged":{"__typename":"Note","id":format!("n{at}"),"text":"held","rank":at}}}});
    let change = |at: i64| note(&target["id"], at);
    let tagged = |at: i64| json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":format!("b{at}")}}}});
    let ping = |ts: i64| json!({"t":"ping","ts":ts});
    let pong = |ts: i64| move |entry: &Entry| matches!(entry, Entry::Sent(_, frame) if frame["t"] == "pong" && frame["ts"] == ts);
    let mut pings = 0;
    // At most 15 frames and their ping are unread at any time, far below the mailbox of the socket. The pong shows that
    // the client received all of them before the next batch leaves.
    let mut received = async |frames: Vec<Value>| {
        for batch in frames.chunks(15) {
            pings += 1;
            let from = cable.journal().entries.len();
            for frame in batch { cable.push(socket, frame.clone()); }
            cable.push(socket, ping(pings));
            let answer = cable.entry_after(from, pong(pings)).await;
            assert!(answer.is_some(), "setup: no pong {pings} below the limit; journal {:?}", cable.journal().entries);
        }
    };

    // Held before the last frames: 240, or 255, which stays inside 256 together with its ping. The ping leaves the
    // count when its pong is queued, so no earlier ping is held here.
    let (provisional, blocked) = match case { HeldFrames::Confirmed => (40, 200), HeldFrames::Skewed => (40, 215), HeldFrames::Mixed | HeldFrames::ControlFrame | HeldFrames::Fits => (128, 127), HeldFrames::Provisional => (255, 0) };
    received((0..provisional).map(&change).chain((0..blocked).map(&tagged)).collect()).await;
    let tag_events = async |count: i64| {
        let mut ids = Vec::new();
        for _ in 0..count {
            match bounded("Tag change", tags.pull(tags_reader)).await {
                Ok(Some(ReadValue::Event { id, .. })) => ids.push(id),
                other => panic!("no Tag change after {} of them: {other:?}", ids.len()),
            }
        }
        ids
    };
    let tag_ids = |count: i64| (0..count).map(|at| format!("b{at}")).collect::<Vec<_>>();
    if case == HeldFrames::Fits {
        cable.push(socket, tagged(blocked)); // Data frame 256.
        // Its callback returned. That is no proof that the client admitted it before the release below.
        tokio::time::timeout(Duration::from_secs(2), cable.delivered(socket)).await.expect("setup: frame 256 was not delivered").expect("setup: the delivery ended");
        let before_release = cable.journal().entries.len();
        tokio::time::timeout(Duration::from_secs(1), notes.cancel()).await.expect("the cancellation was not acknowledged");
        cable.sent_after(before_release, |frame| frame["t"] == "unsubscribe" && frame["id"] == target["id"]).await.expect("no unsubscribe with 256 data frames on the socket");
        let drained = tag_events(128).await;
        let from = cable.journal().entries.len();
        cable.push(socket, ping(0));
        let answer = cable.entry_after(from, pong(0)).await;
        let cut = cable.journal(); // Before the close, which withdraws on its own.
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence");
        assert!(answer.is_some(), "no pong behind the drain; journal {:?}", cut.entries);
        assert_eq!(drained, tag_ids(128), "the control changes behind the released provisional ones");
        let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>();
        assert_eq!(lifecycle, [&Entry::Opened(0)], "one socket, open up to the cut");
        return None;
    }
    if case != HeldFrames::Confirmed {
        let before_crossing = cable.journal();
        assert!(!before_crossing.dropped, "the journal dropped evidence");
        assert_eq!(before_crossing.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>(), [&Entry::Opened(0)], "setup: the socket left below the limit");
        let from = before_crossing.entries.len();
        let answered = pong(0);
        let ended = |entry: &Entry| matches!(entry, Entry::Closed(..)) || answered(entry);
        let (first, late) = if matches!(case, HeldFrames::ControlFrame | HeldFrames::Skewed) {
            // Data frame 256, then the ping as frame 257 of the socket.
            cable.push(socket, tagged(blocked));
            cable.push(socket, ping(0));
            (cable.entry_after(from, ended).await, None)
        } else {
            // Held data frames 256 and 257, with no ping behind them: an end that needs one says nothing about them.
            for at in 0..2 { cable.push(socket, if case == HeldFrames::Mixed { tagged(blocked + at) } else { change(provisional + at) }); }
            match cable.entry_after(from, |entry| matches!(entry, Entry::Closed(..))).await {
                Some(close) => (Some(close), None),
                // The pong shows that the client received past frame 257 and kept the socket.
                None => { cable.push(socket, ping(0)); (None, cable.entry_after(from, ended).await) }
            }
        };
        // The cut for a single close: a second close up to here is in the journal.
        database.close_database().await.unwrap();
        let cut = cable.journal();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence");
        let probed = cut.entries.iter().any(|entry| answered(entry));
        let closes = cut.entries.into_iter().filter(|entry| matches!(entry, Entry::Closed(at, _) if *at == socket)).collect();
        return Some((first, late, closes, probed));
    }

    cable.push(socket, json!({"t":"subscribed","id":target["id"]}));
    let ready = bounded("Note reader", notes.pull(notes_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "the Note reader is not ready: {ready:?}");
    let note_events = async |stream: &ReadStream, reader: u64, count: usize| {
        let mut changes = Vec::new();
        for _ in 0..count {
            match bounded("held Note change", stream.pull(reader)).await {
                Ok(Some(ReadValue::Event { id, after: Some(row), .. })) => changes.push((id, row.id, row.cells[1].clone())),
                other => panic!("no held Note change after {} of them: {other:?}", changes.len()),
            }
        }
        changes
    };
    let first = note_events(&notes, notes_reader, 40).await;
    let drained = tag_events(200).await;

    // A third channel holds 255 while the Note reader stays: places returned by a release alone would not fit them.
    cable.withhold_confirmation(MEMO_EVENTS);
    let before_memo = cable.journal().entries.len();
    let memos = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Memo".into() });
    let ReadClaim::Claimed { reader: memos_reader } = memos.claim_reader().await else { panic!("setup: the Memo events claim was refused") };
    let (memo_socket, memo) = cable.sent_after(before_memo, |frame| subscribes(frame, MEMO_EVENTS)).await.expect("setup: no Memo subscribe");
    assert_eq!(memo_socket, socket, "setup: the third channel left the socket");
    received((0..255).map(|at| json!({"t":"next","id":memo["id"],"result":{"data":{"memoChanged":{"__typename":"Memo","id":format!("m{at}")}}}})).collect()).await;
    cable.push(socket, json!({"t":"subscribed","id":memo["id"]}));
    let ready = bounded("Memo reader", memos.pull(memos_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "the Memo reader is not ready: {ready:?}");
    let mut memo_ids = Vec::new();
    for _ in 0..255 {
        match bounded("held Memo change", memos.pull(memos_reader)).await {
            Ok(Some(ReadValue::Event { id, .. })) => memo_ids.push(id),
            other => panic!("no held Memo change after {} of them: {other:?}", memo_ids.len()),
        }
    }

    // The second Note attempt on the same socket, withheld again.
    let before_release = cable.journal().entries.len();
    tokio::time::timeout(Duration::from_secs(1), notes.cancel()).await.expect("the cancellation was not acknowledged");
    cable.sent_after(before_release, |frame| frame["t"] == "unsubscribe" && frame["id"] == target["id"]).await.expect("setup: no unsubscribe of the target");
    cable.withhold_confirmation(NOTE_EVENTS);
    let before_again = cable.journal().entries.len();
    let again = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Note".into() });
    let ReadClaim::Claimed { reader: again_reader } = again.claim_reader().await else { panic!("setup: the second Note events claim was refused") };
    let (again_socket, renewed) = cable.sent_after(before_again, |frame| subscribes(frame, NOTE_EVENTS)).await.expect("setup: no second target subscribe");
    assert_eq!(again_socket, socket, "setup: the second attempt left the socket");
    assert_distinct_channel_ids(&control, &renewed);
    assert_ne!(renewed["id"], target["id"], "setup: the second attempt repeats the id of the first");
    received((40..295).map(|at| note(&renewed["id"], at)).collect()).await;
    cable.push(socket, json!({"t":"subscribed","id":renewed["id"]}));
    let ready = bounded("second Note reader", again.pull(again_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "the second Note reader is not ready: {ready:?}");
    let second = note_events(&again, again_reader, 255).await;
    let stored = database.read_row(database.session_epoch(), "Note".into(), "n294".into()).await.expect("stored read refused").map(|row| (row.id, row.cells));
    let cut = cable.journal(); // Before the close, which withdraws on its own.
    database.close_database().await.unwrap();

    assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
    assert!(!cut.dropped, "the journal dropped evidence");
    let expected = |range: std::ops::Range<i64>| range.map(|value| (format!("n{value}"), format!("n{value}"), Cell::Int { value })).collect::<Vec<_>>();
    assert_eq!(first, expected(0..40), "the changes of the first attempt in receive order");
    assert_eq!(drained, tag_ids(200), "the control changes in receive order");
    assert_eq!(memo_ids, (0..255).map(|at| format!("m{at}")).collect::<Vec<_>>(), "the changes of the third channel in receive order");
    assert_eq!(second, expected(40..295), "the changes of the second attempt in receive order");
    assert_eq!(stored, Some(("n294".to_string(), vec![Cell::Text { value: "held".into() }, Cell::Int { value: 294 }])), "the stored last Note");
    let lifecycle = cut.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).collect::<Vec<_>>();
    assert_eq!(lifecycle, [&Entry::Opened(0)], "one socket, open up to the cut");
    None
}

/// V781: provisional and blocked frames of one socket share a capacity of 256, confirmation and drain return it, and
/// going past it ends the socket once with 1013. The share of unread data frames is not isolated. That the client
/// admitted data frame 256 before any later stimulus is not observed, so the crossing may end it at 256 or at 257.
#[tokio::test(flavor = "multi_thread")]
async fn unconfirmed_subscription_holding_past_the_socket_capacity_ends_it_with_1013() {
    let [mixed_keys, provisional_keys, ping_keys, skewed_keys] = [Peer::new(), Peer::new(), Peer::new(), Peer::new()];
    let [fits_keys, confirmed_keys] = [Peer::new(), Peer::new()];
    let mixed = within(frames_behind_an_unconfirmed_subscription(mixed_keys, HeldFrames::Mixed)).await;
    let provisional = within(frames_behind_an_unconfirmed_subscription(provisional_keys, HeldFrames::Provisional)).await;
    let control_frame = within(frames_behind_an_unconfirmed_subscription(ping_keys, HeldFrames::ControlFrame)).await;
    let skewed = within(frames_behind_an_unconfirmed_subscription(skewed_keys, HeldFrames::Skewed)).await;
    // Printed before the positive controls, so their failure keeps these observations.
    eprintln!("V781 (first end, end behind a late probe, closes, probe answered): mixed {mixed:?}; provisional only {provisional:?}; ping as frame 257 {control_frame:?}; 216 blocked {skewed:?}");
    within(frames_behind_an_unconfirmed_subscription(fits_keys, HeldFrames::Fits)).await;
    within(frames_behind_an_unconfirmed_subscription(confirmed_keys, HeldFrames::Confirmed)).await;
    let ended = Some((Some(Entry::Closed(0, 1013)), None, vec![Entry::Closed(0, 1013)], false));
    assert_eq!([mixed, provisional, control_frame, skewed], [ended.clone(), ended.clone(), ended.clone(), ended], "(mixed, provisional only, ping as frame 257, 216 blocked), one socket past 256 frames");
}

/// A Note events subscribe whose native send is pending, dispatched 5 s after the socket opened on a clock that now stands.
struct PendingSubscribe { stand: CableStand, clock: Arc<TestClock>, events: Arc<ReadStream>, release: tokio::sync::oneshot::Sender<()>, from: usize, target: Value }

async fn pending_subscribe(keys: (Peer, String, String)) -> PendingSubscribe {
    let mut model = shared_note_model();
    model.relations[0].updates = vec![serde_json::from_value(json!({"subscription":"NoteEvents"})).unwrap()];
    let clock = TestClock::new(1_000);
    let stand = cable_stand_on(keys, model, clock.clone()).await;
    let cable = &stand.cable;
    clock.advance(5_000);
    let release = cable.hold_send(NOTE_EVENTS);
    let from = cable.journal().entries.len();
    let events = stand.database.subscribe_values(stand.database.session_epoch(), ReadRequest::Events { model: "Note".into() });
    let ReadClaim::Claimed { .. } = events.claim_reader().await else { panic!("setup: the Note events claim was refused") };
    let socket = stand.control_socket;
    let held = cable.entry_after(from, |entry| matches!(entry, Entry::Held(on, frame) if *on == socket && subscribes(frame, NOTE_EVENTS))).await;
    let Some(Entry::Held(_, target)) = held else { panic!("setup: no pending target subscribe on the socket of the control; {:?}", cable.journal().entries) };
    assert_distinct_channel_ids(&stand.control, &target);
    assert_eq!(held_channels(&stand.database).await, 2, "setup: the target lease is not held");
    PendingSubscribe { stand, clock, events, release, from, target }
}

/// Returns behind every scheduled input that was due before the call, and every input queued before it.
async fn feed_settled(database: &Database) {
    held_channels(database).await;
    held_channels(database).await;
}

/// Whether the client answers a ping of the peer on this socket within the bound. A retired socket gives false, not a panic.
async fn answers_ping(cable: &CableTransport, socket: usize, ts: u64) -> bool {
    let from = cable.journal().entries.len();
    cable.push(socket, json!({"t":"ping","ts":ts}));
    tokio::time::timeout(Duration::from_millis(500), cable.sent_after(from, |frame| frame["t"] == "pong" && frame["ts"] == ts)).await.ok().flatten().is_some()
}

/// Whether the journal gets such an entry within 1 s, so that the failing waits of one run stay below its work bound.
async fn appears(cable: &CableTransport, from: usize, wanted: impl Fn(&Entry) -> bool) -> bool {
    tokio::time::timeout(Duration::from_secs(1), cable.entry_after(from, wanted)).await.ok().flatten().is_some()
}

/// V782: a subscribe whose native send makes no progress for 10 s from its dispatch retires its socket. Two runs, each
/// with its own database. Both are run to their end and judged together, so one failure does not hide the other.
///
/// Stalled: the send gets no release and the socket answers `close` with no terminal. Up to 1 ms before the limit the
/// socket delivers the control and nothing ends it. At the limit the client closes the socket, with no peer or app input
/// between the clock step and that close. The 2 s drain deadline runs from that expiry decision: no cancel 11999 ms after
/// the dispatch, one cancel at 12000, one close and one cancel up to the return of the database close. The pending send
/// ends, dropped by the client or returning false after the cancel. No frame leaves the peer behind it. No close code is
/// assumed. Without a close at the limit the drain and the counts are reported as not measured, not as failures.
///
/// Slow: the send returns 1 ms before the limit and the peer leaves the attempt unconfirmed. At 10 s from the dispatch,
/// not from the return, the client withdraws that id, with no input after the clock step, and up to a later pong on the
/// standing clock, before any retry is due, that is the one withdrawal. Past the drain the same socket answers a ping and
/// delivers the control.
///
/// A stalled socket that was not closed gets diagnostics before cleanup: a control delivery past limit and drain, then
/// the keepalive and pong terms of that socket on this clock, up to a close.
///
/// Evidence and its limits. The close and the withdrawal are awaited before any other input, so a term checked only on a
/// next input fails there. No timer is read as the drain: the journal carries no clock value and no public reading names
/// the owner of a timer. So the cut at 11999 rests on the feed scheduling named at V780, through two census calls that are
/// app inputs, and a shorter drain kept outside that schedule, or on the real clock, can pass both cuts. The socket opens
/// 5 s before the dispatch, so a term counted from the open ends before the first cut.
///
/// Not covered: a term armed by the demand, since both share one clock value; a send that returns, or a native terminal
/// that arrives, during the drain; a transport whose send returns before the frame left, which shows no pending send; a
/// confirmation while the send is pending; a stalled send of another frame or a subscribe queued behind one; a close of
/// the database during the stall; the gap mark, the reconnect and its resubscribe.
#[tokio::test(flavor = "multi_thread")]
async fn subscription_send_without_progress_for_ten_seconds_retires_its_socket() {
    let (stalled, slow) = (Peer::new(), Peer::new());
    let change = |control: &Value, id: &str| json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":id}}}});
    let delivered = |value: &Result<Option<ReadValue>, String>, wanted: &str| matches!(value, Ok(Some(ReadValue::Event { id, .. })) if id == wanted);

    let (slow_claims, slow_evidence) = within(async {
        let PendingSubscribe { stand, clock, events: _events, release, from, target } = pending_subscribe(slow).await;
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = stand;
        let withdraws = |frame: &Value| frame["t"] == "unsubscribe" && frame["id"] == target["id"];
        cable.withhold_confirmation(NOTE_EVENTS);

        clock.advance(9_999);
        feed_settled(&database).await;
        let released = release.send(()).is_ok();
        let returned = released && cable.sent_after(from, |frame| subscribes(frame, NOTE_EVENTS)).await.is_some();
        let unconfirmed = cable.unconfirmed() == Some(target["id"].clone());
        // The one writer sends this pong after the released send returned to it.
        let progressed = returned && answers_ping(&cable, control_socket, 1).await;
        feed_settled(&database).await;
        let before_limit = cable.journal();

        clock.advance(1);
        // No census or peer input before this wait.
        let withdrawn = appears(&cable, before_limit.entries.len(), |entry| matches!(entry, Entry::Sent(_, frame) if withdraws(frame))).await;
        feed_settled(&database).await;
        // The clock stands, so no retry is due. This pong follows every frame sealed up to here.
        let flushed = answers_ping(&cable, control_socket, 2).await;
        let withdrawals = cable.journal().entries.iter().filter_map(|entry| match entry { Entry::Sent(_, frame) if frame["t"] == "unsubscribe" => Some(frame["id"].clone()), _ => None }).collect::<Vec<_>>();
        clock.advance(2_000);
        feed_settled(&database).await;
        let answered = answers_ping(&cable, control_socket, 3).await;
        cable.push(control_socket, change(&control, "t1"));
        let control_event = bounded("control after a slow send", tags.pull(tags_reader)).await;
        let trace = cable.journal();
        let closed = close_outcome(database).await;

        let early = before_limit.entries.iter().any(|entry| matches!(entry, Entry::Sent(_, frame) if withdraws(frame)));
        let lifecycle = trace.entries.iter().filter(|entry| !matches!(entry, Entry::Sent(..))).cloned().collect::<Vec<_>>();
        let mut claims = vec![
            (http.faults.lock().unwrap().is_empty(), "slow: the peer received an unexpected request"),
            (!trace.dropped, "slow: the journal dropped evidence"),
            (released, "slow: the pending send was given up before 10 s"),
            (returned, "slow: the released send did not reach the peer"),
            (unconfirmed, "slow: the peer confirmed the target"),
            (progressed, "slow: no pong behind the released send"),
            (!early, "slow: the attempt was withdrawn before 10 s from its dispatch"),
            (withdrawn, "slow: no unsubscribe of the exact id at 10 s from the dispatch"),
            (answered, "slow: no pong past the limit and the drain"),
            (delivered(&control_event, "t1"), "slow: no control delivery past the limit"),
            (lifecycle == [Entry::Opened(control_socket), Entry::Held(control_socket, target.clone())], "slow: the socket was retired"),
            (closed == "closed", "slow: the database did not close"),
        ];
        if withdrawn { claims.push((flushed && withdrawals == [target["id"].clone()], "slow: not exactly one withdrawal of the original id before a retry is due")); }
        (claims, format!("control {control_event:?}; close {closed}; withdrawals {withdrawals:?}; journal {:?}", trace.entries))
    }).await;

    let (stalled_claims, stalled_evidence) = within(async {
        let PendingSubscribe { stand, clock, events: _events, release: _release, from, target: _ } = pending_subscribe(stalled).await;
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = stand;
        let closes = |entry: &Entry| matches!(entry, Entry::Closed(on, _) if *on == control_socket);
        let cancels = |entry: &Entry| *entry == Entry::Cancelled(control_socket);
        let send_ends = |entry: &Entry| matches!(entry, Entry::Abandoned(on) | Entry::Refused(on) if *on == control_socket);

        clock.advance(9_999);
        feed_settled(&database).await;
        cable.push(control_socket, change(&control, "t1"));
        let before_event = bounded("control before the limit", tags.pull(tags_reader)).await;
        let before_limit = cable.journal();

        clock.advance(1);
        // No census or peer input before this wait.
        let closed_at_limit = cable.entry_after(from, closes).await.is_some();
        // Cancelled before 12 s, cancelled at 12 s, send ended. None: not measured, there was no close to drain from.
        let drain = if !closed_at_limit { None } else {
            // The drain runs from the expiry decision, and the feed step that took it is over behind this.
            feed_settled(&database).await;
            clock.advance(1_999);
            feed_settled(&database).await;
            let early = cable.journal().entries.iter().any(cancels);
            clock.advance(1);
            let cancelled = appears(&cable, from, cancels).await;
            let send_ended = appears(&cable, from, send_ends).await;
            feed_settled(&database).await;
            Some((early, cancelled, send_ended))
        };

        let later = if closed_at_limit { None } else {
            // 2 s past the limit on this clock, then the keepalive term of the last dispatch and the pong term of its ping.
            clock.advance(2_000);
            feed_settled(&database).await;
            cable.push(control_socket, change(&control, "t2"));
            let live = bounded("control past the limit", tags.pull(tags_reader)).await;
            for step in [13_000, 10_000, 2_000] {
                clock.advance(step);
                feed_settled(&database).await;
            }
            let closed_then = appears(&cable, from, closes).await;
            Some(format!("control past limit and drain {live:?}; closed by the later terms {closed_then}"))
        };
        let closed = close_outcome(database).await;
        let trace = cable.journal();

        let ended_early = before_limit.entries.iter().any(|entry| closes(entry) || cancels(entry) || send_ends(entry));
        let left_behind = trace.entries.iter().skip(from).any(|entry| matches!(entry, Entry::Sent(on, _) if *on == control_socket));
        let mut claims = vec![
            (http.faults.lock().unwrap().is_empty(), "stalled: the peer received an unexpected request"),
            (!trace.dropped, "stalled: the journal dropped evidence"),
            (delivered(&before_event, "t1"), "stalled: no control delivery before the limit"),
            (!ended_early, "stalled: the socket or its send ended before 10 s"),
            (closed_at_limit, "stalled: no close at 10 s with no further input"),
            (!left_behind, "stalled: a frame left the peer behind the pending send"),
            (closed == "closed", "stalled: the database did not close"),
        ];
        if let Some((early, cancelled, send_ended)) = drain {
            claims.extend([
                (!early, "stalled: the socket was cancelled before the 2 s drain was over"),
                (cancelled, "stalled: no cancel at the end of the drain"),
                (send_ended, "stalled: the pending send was neither dropped nor ended with false"),
                (trace.entries.iter().filter(|entry| closes(entry)).count() == 1, "stalled: not exactly one close"),
                (trace.entries.iter().filter(|entry| cancels(entry)).count() == 1, "stalled: not exactly one cancel"),
            ]);
        }
        let measured = if drain.is_some() { "drain measured" } else { "drain and counts not measured: no close at the limit" };
        (claims, format!("control before {before_event:?}; close {closed}; {measured}; later {later:?}; journal {:?}", trace.entries))
    }).await;

    let failed = slow_claims.into_iter().chain(stalled_claims).filter_map(|(held, claim)| (!held).then_some(claim)).collect::<Vec<_>>();
    assert_eq!(failed, Vec::<&str>::new(), "slow: {slow_evidence}\nstalled: {stalled_evidence}");
}

/// Awaits a call that may need a drain on the test clock, from a moment that no public reading names: up to `steps` real
/// waits of 500 ms, each unanswered one followed by a 2 s step of the clock. None: still unanswered after the last step.
async fn driven<T>(clock: &TestClock, steps: usize, call: impl std::future::Future<Output = T>) -> Option<T> {
    let mut call = std::pin::pin!(call);
    for _ in 0..steps {
        if let Ok(value) = tokio::time::timeout(Duration::from_millis(500), call.as_mut()).await { return Some(value); }
        clock.advance(2_000);
    }
    tokio::time::timeout(Duration::from_millis(500), call).await.ok()
}

/// V785: a signed session is reset while the native send of a subscribe is pending, and the peer of that socket stays
/// silent. The database is then closed. A close that returns success leaves no platform work of the old socket
/// outstanding: its pending send has ended and it was cancelled. All clock steps stay below the 10 s attempt deadline of
/// V782.
///
/// Evidence is kept at four cuts: before the second login, with the successor delivering, at the return of the close and
/// after a further wait of at most 1 s for the end of the send, which returns at once when the journal already holds it.
/// Only the last two are judged, and only after a successful close without lost evidence. The cancel is required at the
/// return of the close, and a second one is refused only up to the last cut. The first two cuts show that the client went
/// on behind the reset.
///
/// Limits: no run without the pending send, so no failure here names it as the cause. Not judged: when before the return
/// of the close the old socket ends, its order against the successor, a close call or close code on it, and whether the
/// reset needs the clock.
#[tokio::test(flavor = "multi_thread")]
async fn database_close_after_a_session_reset_with_a_pending_subscribe_send_leaves_no_work_on_its_socket() {
    let keys = Peer::new();
    within(async {
        let PendingSubscribe { stand, clock, events: _events, release: _release, from, target: _ } = pending_subscribe(keys).await;
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control: _, directory: _directory } = stand;
        let cancels = |entry: &Entry| *entry == Entry::Cancelled(control_socket);
        let send_ends = |entry: &Entry| matches!(entry, Entry::Abandoned(on) | Entry::Refused(on) if *on == control_socket);
        let ended_socket = |entry: &Entry| cancels(entry) || send_ends(entry) || matches!(entry, Entry::Closed(on, _) if *on == control_socket);
        let seen = || { let journal = cable.journal(); format!("lost evidence {}; journal {:?}", journal.dropped, journal.entries) };
        let before_reset = cable.journal();
        assert!(!before_reset.entries.iter().any(ended_socket), "setup: the socket ended before the reset: {}", seen());
        let old = database.session_epoch();

        let reset = driven(&clock, 2, database.session_reset()).await;
        assert!(matches!(reset, Some(Ok(()))), "setup: the reset gave {reset:?}; {}", seen());
        let old_reader = bounded("old reader end", tags.pull(tags_reader)).await;
        assert_eq!(old_reader, Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded })), "setup: the older reader did not end; {}", seen());

        // A drain that was armed by the end of the epoch gets its 2 s on this clock.
        feed_settled(&database).await;
        clock.advance(2_000);
        feed_settled(&database).await;
        let _ = appears(&cable, from, send_ends).await;
        let pre_login = cable.journal();

        let login = tokio::time::timeout(Duration::from_secs(1), database.session_call("signIn".into(), json!({"value":"account"}).to_string())).await;
        assert!(matches!(login, Ok(Ok(_))), "setup: the second login failed; {}", seen());
        assert_ne!(database.session_epoch(), old, "setup: the epoch did not change");
        let successor_from = cable.journal().entries.len();
        let fresh = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
        let claim = tokio::time::timeout(Duration::from_secs(1), fresh.claim_reader()).await;
        let Ok(ReadClaim::Claimed { reader: fresh_reader }) = claim else { panic!("setup: the successor claim gave {claim:?}; {}", seen()) };
        let ready = bounded("successor registration", fresh.pull(fresh_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the successor reader is not ready: {ready:?}; {}", seen());
        let subscribed = cable.sent_after(successor_from, |frame| subscribes(frame, TAG_EVENTS)).await;
        let Some((successor, control)) = subscribed else { panic!("setup: no subscribe of the successor; {}", seen()) };
        assert_ne!(successor, control_socket, "setup: the successor subscribed on the socket of the ended session; {}", seen());
        cable.push(successor, json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t1"}}}}));
        let delivery = bounded("successor delivery", fresh.pull(fresh_reader)).await;
        assert!(matches!(&delivery, Ok(Some(ReadValue::Event { id, .. })) if id == "t1"), "setup: the successor delivery gave {delivery:?}; {}", seen());
        let with_successor = cable.journal();

        let closed = driven(&clock, 1, database.close_database()).await;
        let at_return = cable.journal();
        // For the evidence of a failure: whether the send ends behind the return.
        let _ = appears(&cable, from, send_ends).await;
        let later = cable.journal();

        let evidence = format!("before the second login {:?}; with the successor {:?}; at the return of the close {:?}; after the bounded wait behind it {:?}",pre_login.entries, with_successor.entries, at_return.entries, later.entries);
        assert!(!later.dropped, "lost evidence, no omission is judged: {evidence}");
        assert!(http.faults.lock().unwrap().is_empty(), "setup: the peer received an unexpected request: {evidence}");
        assert!(matches!(closed, Some(Ok(()))), "no successful close ({closed:?}), so outstanding work is not judged: {evidence}");

        let claims = [
            (at_return.entries.iter().any(send_ends), "the close succeeded with the pending send of the old socket outstanding"),
            (at_return.entries.iter().any(cancels), "the close succeeded without a cancel of the old socket"),
            (later.entries.iter().filter(|entry| cancels(entry)).count() <= 1, "the old socket was cancelled more than once up to the last cut"),
        ];
        let failed = claims.into_iter().filter_map(|(held, claim)| (!held).then_some(claim)).collect::<Vec<_>>();
        assert_eq!(failed, Vec::<&str>::new(), "{evidence}");
    }).await;
}

/// The step of the virtual clock at which the journal showed the replacement socket.
#[derive(Debug, PartialEq)]
enum Replaced { OnStandingClock, BeforeShortestDelay, WithinFirstDelay, NotByLongestDelay }

/// The peer closes the first socket with 4500. The clock stands, then moves to 1 ms below the shortest first delay (1 s
/// less 20% jitter), then to the longest (1 s, as jitter only subtracts). The client gets no call between the close and
/// the last of these observations. The report of the close is pulled behind them.
async fn replacement_after_close(cable: &CableTransport, clock: &TestClock, closes: &ReadStream, closes_reader: u64) -> Replaced {
    let from = cable.journal().entries.len();
    let opened = |entry: &Entry| *entry == Entry::Opened(1);
    cable.push_ended(0, 4500, "SERVER_ERROR");
    let replaced = 'observed: {
        if appears(cable, from, opened).await { break 'observed Replaced::OnStandingClock; }
        clock.advance(799);
        if appears(cable, from, opened).await { break 'observed Replaced::BeforeShortestDelay; }
        clock.advance(201);
        if appears(cable, from, opened).await { Replaced::WithinFirstDelay } else { Replaced::NotByLongestDelay }
    };
    let report = bounded("cable close", closes.pull(closes_reader)).await;
    assert!(matches!(&report, Ok(Some(ReadValue::CableClose { event, .. })) if event.code == Some(4500)), "setup: no report of the close of the first socket observed {replaced:?}: {report:?}; journal {:?}", cable.journal().entries);
    replaced
}

/// One first drop on its own database: a socket with one confirmed subscription, closed by the peer. With `change` the
/// socket first delivers one change of that subscription, which the `Tag` reader receives.
async fn first_drop(keys: (Peer, String, String), change: bool) -> Replaced {
    let clock = TestClock::new(1_000);
    let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = cable_stand_on(keys, shared_note_model(), clock.clone()).await;
    let closes = database.subscribe_values(database.session_epoch(), ReadRequest::CableCloses);
    let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the closes claim was refused") };
    let ready = bounded("closes registration", closes.pull(closes_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the closes reader is not ready: {ready:?}");
    assert_eq!((control_socket, held_channels(&database).await), (0, 1), "setup: one channel on the first socket");
    if change {
        cable.push(0, json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t1"}}}}));
        let admitted = bounded("admitted change", tags.pull(tags_reader)).await;
        assert!(matches!(&admitted, Ok(Some(ReadValue::Event { id, .. })) if id == "t1"), "setup: no admitted change: {admitted:?}; journal {:?}", cable.journal().entries);
    }
    ping_round_trip(&cable, 0, 1).await;

    let from = cable.journal().entries.len();
    let replaced = replacement_after_close(&cable, &clock, &closes, closes_reader).await;
    // Printed at once, so that a later setup failure keeps this observation.
    eprintln!("first drop, change delivered {change}: {replaced:?}; journal {:?}", cable.journal().entries);
    if replaced != Replaced::NotByLongestDelay {
        let resubscribed = cable.sent_after(from, |frame| subscribes(frame, TAG_EVENTS)).await.map(|(on, _)| on);
        assert_eq!(resubscribed, Some(1), "the replacement did not subscribe again, change delivered {change}; journal {:?}", cable.journal().entries);
    }
    let cut = cable.journal(); // Before the close of the database, which ends the socket on its own.
    database.close_database().await.unwrap();

    assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
    assert!(!cut.dropped, "the journal dropped evidence; {:?}", cut.entries);
    replaced
}

/// The first drop of a confirmed subscription that delivered no data is replaced after the first backoff delay. The first
/// drop of an equivalent one that delivered one admitted change is replaced with no step of the client clock.
///
/// Order: the pong follows every frame that the peer queued before it, the `subscribed` among them, so the client received
/// past the confirmation before the close. Each run has its own database. Both delays are judged together after both runs,
/// but a replacement that does not subscribe again fails its run at once, and in the first run the second does not start.
///
/// Limits of the clock: each step is named after a wait of at most 1 s of real time. An opening that was decided earlier
/// and that the scheduler delays past a cut is counted at a later step. A client that waits on the real clock is counted
/// with no clock step below about 1 s, and as within the first delay at about 2 to 3 s. Nothing shows that the client armed
/// its delay before the clock moves: a client that takes more than the first wait to do so fails the run. The journal
/// carries no clock value, and the order of the replacement against the peer close is not checked.
///
/// Limits of jitter: one sample of one session. A fixed delay of 800 to 1000 ms passes, and so does a wider jitter whose
/// sample falls inside.
///
/// Limits of the data rule: the runs differ by an admitted change and its reader pull. A client that counts any `next` as
/// data passes, also data that awaits confirmation, an unknown id or an empty or malformed result.
///
/// Not covered: any later drop, so neither the per-connection scope of the data rule nor the growth and reset of the delay
/// count, other close codes, an authenticated `closing`, a lost connection without a code.
#[tokio::test(flavor = "multi_thread")]
async fn first_drop_waits_without_a_change_and_not_after_an_admitted_one() {
    let [silent_keys, delivered_keys] = [Peer::new(), Peer::new()];
    let silent = within(first_drop(silent_keys, false)).await;
    let delivered = within(first_drop(delivered_keys, true)).await;
    assert_eq!((silent, delivered), (Replaced::WithinFirstDelay, Replaced::OnStandingClock), "(first drop with no data, first drop after an admitted change)");
}

/// The first observation at which the journal showed the replacement socket. The names give the advance of the test
/// clock behind the peer close, not the instant of the opening. `AtDemandStep` covers the cancellation and the new claim
/// together. `BeforeDemandStep` is the observation behind the first step of 1 s in every run, also in one that changes
/// no demand. V791 and V797 scan from the start of the journal, so an opening made before that step counts there too.
#[derive(Debug, PartialEq)]
enum Floored { BeforeDemandStep, AtDemandStep, ByDefaultFloor, BeforeLimit, AtLimit, NotByLimit }

/// The cuts behind a step of 1 s: to the default floor of 5 s, to 1 ms below the supplied limit of 8 s and to that limit.
/// The step to the limit is observed with no database or peer input behind it: such an input can wake a client that armed
/// no timer, so only the clock may bring the socket at the limit.
async fn limit_cuts(cable: &CableTransport, clock: &TestClock, database: &Database, from: usize) -> Floored {
    let opened = |entry: &Entry| *entry == Entry::Opened(1);
    for (step, cut) in [(4_000, Floored::ByDefaultFloor), (2_999, Floored::BeforeLimit)] {
        clock.advance(step);
        feed_settled(database).await;
        if appears(cable, from, opened).await { return cut; }
    }
    clock.advance(1);
    if appears(cable, from, opened).await { Floored::AtLimit } else { Floored::NotByLimit }
}

/// The replacement subscribes on the second socket and the reader receives one change sent on it.
async fn delivers_on_replacement(cable: &CableTransport, tags: &ReadStream, tags_reader: u64, from: usize, run: &str) {
    let Some((socket, target)) = cable.sent_after(from, |frame| subscribes(frame, TAG_EVENTS)).await else { panic!("no subscription on the replacement, {run}; journal {:?}", cable.journal().entries) };
    assert_eq!(socket, 1, "the replacement subscription left on another socket; journal {:?}", cable.journal().entries);
    cable.push(socket, json!({"t":"next","id":target["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t2"}}}}));
    let mut delivery = bounded("replacement delivery", tags.pull(tags_reader)).await;
    // Up to two `Ready` or `Gap` items are tolerated before the event. Their presence and order are not checked.
    for _ in 0..2 {
        if !matches!(delivery, Ok(Some(ReadValue::Ready | ReadValue::Gap))) { break; }
        delivery = bounded("replacement delivery", tags.pull(tags_reader)).await;
    }
    assert!(matches!(&delivery, Ok(Some(ReadValue::Event { id, .. })) if id == "t2"), "no delivery on the replacement, {run}: {delivery:?}; journal {:?}", cable.journal().entries);
}

/// One peer close with 4429 and `retryAfter` 8 on its own database. The `Tag` events reader is the only reader the test
/// holds on the socket. 1 s behind the close, with `reacquire`, that reader is cancelled and a new one of the same
/// model claims in the same session. Behind the replacement the current reader receives one change of the subscription
/// sent on the new socket. A setup or delivery failure panics at once, so nothing after it is observed.
async fn limited_replacement(keys: (Peer, String, String), reacquire: bool) -> Floored {
    const REASON: &str = r#"{"retryAfter":8}"#;
    let clock = TestClock::new(1_000);
    let CableStand { http, cable, database, mut tags, mut tags_reader, control_socket, control: _, directory: _directory } = cable_stand_on(keys, shared_note_model(), clock.clone()).await;
    let closes = database.subscribe_values(database.session_epoch(), ReadRequest::CableCloses);
    let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the closes claim was refused") };
    let ready = bounded("closes registration", closes.pull(closes_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the closes reader is not ready: {ready:?}");
    assert_eq!((control_socket, held_channels(&database).await), (0, 1), "setup: one channel on the first socket");
    ping_round_trip(&cable, 0, 1).await;

    let from = cable.journal().entries.len();
    let opened = |entry: &Entry| *entry == Entry::Opened(1);
    cable.push_ended(0, 4429, REASON);
    // The test does not step the clock before this report. It carries the code and the reason, not the limit in use.
    let report = bounded("cable close", closes.pull(closes_reader)).await;
    assert!(matches!(&report, Ok(Some(ReadValue::CableClose { event, .. })) if event.code == Some(4429) && event.reason.as_deref() == Some(REASON)), "setup: no report of the limit: {report:?}; journal {:?}", cable.journal().entries);
    feed_settled(&database).await;

    let replaced = 'observed: {
        clock.advance(1_000);
        feed_settled(&database).await;
        if appears(&cable, from, opened).await { break 'observed Floored::BeforeDemandStep; }
        if reacquire {
            tokio::time::timeout(Duration::from_secs(1), tags.cancel()).await.expect("setup: the cancellation was not acknowledged");
            feed_settled(&database).await;
            tags = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
            let ReadClaim::Claimed { reader } = tags.claim_reader().await else { panic!("setup: the successor claim was refused") };
            tags_reader = reader;
            // The new reader is not pulled here. Its first pull is behind the replacement.
            feed_settled(&database).await;
            if appears(&cable, from, opened).await { break 'observed Floored::AtDemandStep; }
        }
        limit_cuts(&cable, &clock, &database, from).await
    };
    // Printed at once, so that a later setup failure keeps this observation.
    eprintln!("limited close, demand reacquired {reacquire}: {replaced:?}; journal {:?}", cable.journal().entries);
    if replaced != Floored::NotByLimit {
        delivers_on_replacement(&cable, &tags, tags_reader, from, &format!("reacquired {reacquire}")).await;
    }
    let cut = cable.journal(); // Before the close of the database, which ends the socket on its own.
    database.close_database().await.unwrap();

    assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
    assert!(!cut.dropped, "the journal dropped evidence; {:?}", cut.entries);
    let sockets = cut.entries.iter().filter(|entry| matches!(entry, Entry::Opened(_))).count();
    assert_eq!(sockets, if replaced == Floored::NotByLimit { 1 } else { 2 }, "one replacement at most; {:?}", cut.entries);
    replaced
}

/// V790: after a 4429 close with `retryAfter` 8, cancelling the only `Tag` events reader and claiming the same read
/// again does not bring the next socket forward. Both runs take the same clock cuts. Their results are compared
/// together when both finish; a setup or delivery failure in the first run skips the second.
///
/// Limits of the clock: the test does not step the clock from the peer close to the report of it, so an opening below
/// 8 s of test clock behind the close is early. `NotByLimit` says only that no opening was seen up to the 8 s cut. Each
/// cut is observed for at most 1 s of real time: an opening delayed past a cut by the scheduler counts at a later one,
/// also one decided before 8 s and seen at `AtLimit`, so a loaded machine can hide an early opening. All steps stay
/// below the 25 s keepalive term.
///
/// Limits of demand: the run reads no public sign of the released demand or of the registration of the successor. It
/// assumes that the client takes the acknowledged cancellation and then the new claim in that order. A successor that
/// takes effect only behind a cut counts at a later one.
///
/// Not covered: a limit without `retryAfter`, whether the 8 s are read from the reason, one below the backoff, data
/// admitted before the close, another model or key, offline or session changes inside the limit, a reader that stays
/// absent past the expiry, several channels, a limit at startup, a real network.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limit_close_holds_the_next_socket_across_a_reacquired_reader() {
    let [held_keys, reacquired_keys] = [Peer::new(), Peer::new()];
    let held = within(limited_replacement(held_keys, false)).await;
    let reacquired = within(limited_replacement(reacquired_keys, true)).await;
    assert_eq!((held, reacquired), (Floored::AtLimit, Floored::AtLimit), "(reader held through the limit, reader reacquired inside it)");
}

/// V791: the socket opens and the peer closes it with 4429 and `retryAfter` 8 before the challenge, so before ready. The
/// same session holds the next socket until the limit, then delivers on it.
///
/// Order: the peer's close is the one callback queued for the first socket; it may arrive before or after the open call
/// returns. The test does not step the clock before the report of that close. The journal records only decrypted
/// application frames, so no `Sent` on the first socket does not show that no raw send was made there.
///
/// The `Tag` events reader is claimed and not pulled before the replacement. Its local `Ready` is independent of the wire
/// confirmation, and the test makes no claim about it.
///
/// Limits of the clock: each cut is observed for at most 1 s of real time, so on a loaded machine an opening can count at
/// a later cut, also one decided before 8 s and seen at `AtLimit`. A constant delay of 8 s passes: the test does not show
/// that the value is read from the reason.
///
/// Not covered: any later stage (a close after the challenge or after hello), a limit without `retryAfter`, an HTTP status
/// on the upgrade (4429 here is a native close code of the scripted transport), an authenticated `closing`, demand that
/// changes inside the limit, a session change, a real network.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limit_close_before_ready_holds_the_next_socket() {
    const REASON: &str = r#"{"retryAfter":8}"#;
    let keys = Peer::new();
    within(async {
        let clock = TestClock::new(1_000);
        let (http, cable, database, _directory) = cable_database(keys, shared_note_model(), None, clock.clone()).await;
        cable.end_next_open(4429, REASON);
        let closes = database.subscribe_values(database.session_epoch(), ReadRequest::CableCloses);
        let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the closes claim was refused") };
        let ready = bounded("closes registration", closes.pull(closes_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the closes reader is not ready: {ready:?}");
        let tags = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
        let ReadClaim::Claimed { reader: tags_reader } = tags.claim_reader().await else { panic!("setup: the claim was refused") };

        let ended = cable.entry_after(0, |entry| *entry == Entry::PeerEnded(0)).await;
        assert!(ended.is_some(), "setup: the peer did not close the first socket; journal {:?}", cable.journal().entries);
        let report = bounded("cable close", closes.pull(closes_reader)).await;
        let public = matches!(&report, Ok(Some(ReadValue::CableClose { event, .. })) if event.code == Some(4429) && event.reason.as_deref() == Some(REASON) && event.initiator == CableCloseInitiator::Server && event.failure.is_none());
        assert!(public, "no public report of the limit: {report:?}; journal {:?}", cable.journal().entries);
        feed_settled(&database).await;
        let first = cable.journal().entries;
        assert_eq!(first.iter().take(2).collect::<Vec<_>>(), [&Entry::Opened(0), &Entry::PeerEnded(0)], "setup: the journal does not begin with the open and the peer close; {first:?}");
        // From the start of the journal: an opening made before the first step is counted at that step.
        clock.advance(1_000);
        feed_settled(&database).await;
        let replaced = if appears(&cable, 0, |entry| *entry == Entry::Opened(1)).await { Floored::BeforeDemandStep } else { limit_cuts(&cable, &clock, &database, 0).await };
        eprintln!("limited close before ready: {replaced:?}; journal {:?}", cable.journal().entries);
        if replaced != Floored::NotByLimit { delivers_on_replacement(&cable, &tags, tags_reader, 0, "limit before ready").await; }
        let cut = cable.journal(); // Before the close of the database, which ends the socket on its own.
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence; {:?}", cut.entries);
        assert!(!cut.entries.iter().any(|entry| matches!(entry, Entry::Sent(0, _))), "a decrypted frame is journaled for the first socket; {:?}", cut.entries);
        let sockets = cut.entries.iter().filter(|entry| matches!(entry, Entry::Opened(_))).count();
        assert_eq!(sockets, if replaced == Floored::NotByLimit { 1 } else { 2 }, "one replacement at most; {:?}", cut.entries);
        assert_eq!(replaced, Floored::AtLimit, "the next socket after a limit before ready; {:?}", cut.entries);
    })
    .await;
}

/// The first observation at which the journal showed the replacement socket behind an authenticated `closing`.
#[derive(Debug, PartialEq)]
enum Paused { OnStandingClock, BeforePause, AtPause, NotByPause }

/// V792: an established signed socket delivers one admitted change, then the peer sends the authenticated `closing` with
/// 4429 and `RATE_LIMITED`. That reason carries no JSON delay, so the next socket waits the default pause of 5 s, also
/// after admitted data. It then subscribes and delivers.
///
/// Order: the pull of the change precedes the `closing`. The test does not step the clock before the report of the close.
/// No database call follows the step to the expiry, so only the clock may bring the socket there.
///
/// The report is required to come from the server without a failure, which a refused frame does not give. Its `code` and
/// `reason` must be those of the `closing`. They are judged together with the delay, behind the delivery, so that neither
/// failure hides the other.
///
/// Limits of the clock: each cut is observed for at most 1 s of real time, so an opening can count at a later cut. A
/// constant delay of 5 s passes.
///
/// Not covered: a `closing` before the confirmation, a native close with its own code or reason behind the `closing` (the
/// peer only acknowledges the close of the client, and the test does not order that against the report), a second report,
/// demand or session changes inside the pause, another code or reason, a real network.
#[tokio::test(flavor = "multi_thread")]
async fn authenticated_rate_limit_closing_holds_the_next_socket_after_admitted_data() {
    let keys = Peer::new();
    within(async {
        let clock = TestClock::new(1_000);
        let CableStand { http, cable, database, tags, tags_reader, control_socket, control, directory: _directory } = cable_stand_on(keys, shared_note_model(), clock.clone()).await;
        let closes = database.subscribe_values(database.session_epoch(), ReadRequest::CableCloses);
        let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the closes claim was refused") };
        let ready = bounded("closes registration", closes.pull(closes_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the closes reader is not ready: {ready:?}");
        assert_eq!((control_socket, held_channels(&database).await), (0, 1), "setup: one channel on the first socket");
        cable.push(0, json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t1"}}}}));
        let admitted = bounded("admitted change", tags.pull(tags_reader)).await;
        assert!(matches!(&admitted, Ok(Some(ReadValue::Event { id, .. })) if id == "t1"), "setup: no admitted change: {admitted:?}; journal {:?}", cable.journal().entries);
        ping_round_trip(&cable, 0, 1).await;

        let from = cable.journal().entries.len();
        let opened = |entry: &Entry| *entry == Entry::Opened(1);
        cable.push(0, json!({"t":"closing","code":4429,"reason":"RATE_LIMITED"}));
        let report = bounded("cable close", closes.pull(closes_reader)).await;
        let Ok(Some(ReadValue::CableClose { event, .. })) = &report else { panic!("setup: no report of the closing: {report:?}; journal {:?}", cable.journal().entries) };
        assert!(event.initiator == CableCloseInitiator::Server && event.failure.is_none(), "setup: the closing was not taken from the server: {report:?}; journal {:?}", cable.journal().entries);
        // Printed at once, so that a later failure keeps this observation.
        eprintln!("V792 report of the authenticated closing: {report:?}");
        feed_settled(&database).await;

        let replaced = 'observed: {
            if appears(&cable, from, opened).await { break 'observed Paused::OnStandingClock; }
            clock.advance(4_999);
            feed_settled(&database).await;
            if appears(&cable, from, opened).await { break 'observed Paused::BeforePause; }
            clock.advance(1);
            if appears(&cable, from, opened).await { Paused::AtPause } else { Paused::NotByPause }
        };
        eprintln!("V792 {replaced:?}; journal {:?}", cable.journal().entries);
        if replaced != Paused::NotByPause { delivers_on_replacement(&cable, &tags, tags_reader, from, "authenticated limit").await; }
        let cut = cable.journal(); // Before the close of the database, which ends the socket on its own.
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence; {:?}", cut.entries);
        let sockets = cut.entries.iter().filter(|entry| matches!(entry, Entry::Opened(_))).count();
        assert_eq!(sockets, if replaced == Paused::NotByPause { 1 } else { 2 }, "one replacement at most; {:?}", cut.entries);
        assert_eq!((event.code, event.reason.as_deref(), replaced), (Some(4429), Some("RATE_LIMITED"), Paused::AtPause), "(reported code, reported reason, next socket) of an authenticated limit; {:?}", cut.entries);
    })
    .await;
}

/// The first observation at which the journal showed the replacement socket. The names are cuts of the test clock, not
/// timer sources.
#[derive(Debug, PartialEq)]
enum Drained { WithoutDemand, OnRenewedDemand, ByDrainDeadline, BeforePause, AtPause, NotByPause }

/// V794: the last reader leaves, then the peer's authenticated `closing` with 4429 and `RATE_LIMITED` is delivered. A new
/// reader claims 1 s of test clock behind the report. The replacement socket is expected first at 5000 ms behind the
/// report, then it subscribes and delivers.
///
/// Order: the peer holds its delivery before the release. Behind the hold are the `closing`, a marker and then its
/// acknowledgement of the client's close, in this order. The release follows the journaled close call of the client. The
/// test clock stands until the report. The first report of the close is the first item of the close reader.
///
/// Demand: before the release the journal shows the `unsubscribe` of the first subscription and the close call of the
/// client. This is wire withdrawal only. It does not show that the client keeps no interest in `Tag` internally. The order
/// of the two entries is not asserted.
///
/// The public channel count is 1 before the release and 1 behind the delivery on the replacement. It counts channels, not
/// readers.
///
/// Limits: the timing is observed only. No claim that a drain is still running at the renewed demand, of the timer that
/// opens the socket or of its expiry in real time. Each cut is observed for at most 1 s of real time, so an opening can
/// count at a later cut. A real timer or a constant pause can pass. `NotByPause` does not tell a late socket from none.
///
/// Not covered: a `closing` behind the acknowledgement or behind the drain deadline, a second report or retry, a close
/// reader claimed later, an epoch end or database close during the drain, a stale or misordered frame, a real network.
#[tokio::test(flavor = "multi_thread")]
async fn authenticated_rate_limit_closing_during_last_reader_drain_holds_the_next_socket() {
    let keys = Peer::new();
    within(async {
        let clock = TestClock::new(1_000);
        let CableStand { http, cable, database, mut tags, tags_reader: _, control_socket, control, directory: _directory } = cable_stand_on(keys, shared_note_model(), clock.clone()).await;
        let closes = database.subscribe_values(database.session_epoch(), ReadRequest::CableCloses);
        let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the closes claim was refused") };
        let ready = bounded("closes registration", closes.pull(closes_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the closes reader is not ready: {ready:?}");
        assert_eq!((control_socket, held_channels(&database).await), (0, 1), "setup: one channel on the first socket");
        ping_round_trip(&cable, 0, 1).await;

        let from = cable.journal().entries.len();
        let opened = |entry: &Entry| *entry == Entry::Opened(1);
        let withdrawn = |entry: &Entry| matches!(entry, Entry::Sent(0, frame) if frame["t"] == "unsubscribe" && frame["id"] == control["id"]);
        let release = cable.hold(0);
        cable.push(0, json!({"t":"closing","code":4429,"reason":"RATE_LIMITED"}));
        let closing_delivered = cable.delivered(0);
        tokio::time::timeout(Duration::from_secs(1), tags.cancel()).await.expect("setup: the cancellation was not acknowledged");
        assert!(appears(&cable, from, |entry| *entry == Entry::Closed(0, 1000)).await, "setup: the last release did not close the socket; journal {:?}", cable.journal().entries);
        let retired = cable.journal().entries;
        assert!(retired.iter().any(withdrawn), "setup: the last release did not withdraw the subscription; {retired:?}");
        assert!(!retired.contains(&Entry::Cancelled(0)), "setup: the drain ended before the closing; {retired:?}");
        release.send(()).expect("setup: the peer gave up its hold");
        tokio::time::timeout(Duration::from_secs(1), closing_delivered).await.expect("setup: the closing was not delivered").expect("setup: the delivery ended before the closing");

        let report = bounded("cable close", closes.pull(closes_reader)).await;
        let Ok(Some(ReadValue::CableClose { event, .. })) = &report else { panic!("setup: no report of the closing: {report:?}; journal {:?}", cable.journal().entries) };
        // Printed at once, so that a later failure keeps this observation.
        eprintln!("V794 first report: {report:?}; journal {:?}", cable.journal().entries);
        feed_settled(&database).await;

        let mut tags_reader = None;
        let replaced = 'observed: {
            // 1 s of test clock behind the report with no reader, then renewed demand.
            clock.advance(1_000);
            feed_settled(&database).await;
            if appears(&cable, from, opened).await { break 'observed Drained::WithoutDemand; }
            tags = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
            let ReadClaim::Claimed { reader } = tags.claim_reader().await else { panic!("setup: the successor claim was refused") };
            // The new reader is not pulled here. Its first pull is behind the replacement.
            tags_reader = Some(reader);
            feed_settled(&database).await;
            if appears(&cable, from, opened).await { break 'observed Drained::OnRenewedDemand; }
            clock.advance(1_000);
            feed_settled(&database).await;
            if appears(&cable, from, opened).await { break 'observed Drained::ByDrainDeadline; }
            clock.advance(2_999);
            feed_settled(&database).await;
            if appears(&cable, from, opened).await { break 'observed Drained::BeforePause; }
            clock.advance(1);
            if appears(&cable, from, opened).await { Drained::AtPause } else { Drained::NotByPause }
        };
        eprintln!("V794 {replaced:?}; journal {:?}", cable.journal().entries);
        // Without a new reader or a replacement there is nothing to deliver to.
        if let (Some(reader), true) = (tags_reader, replaced != Drained::NotByPause) {
            delivers_on_replacement(&cable, &tags, reader, from, "limit during a drain").await;
            assert_eq!(held_channels(&database).await, 1, "the new reader does not hold the channel on the replacement; {:?}", cable.journal().entries);
        }
        let cut = cable.journal(); // Before the close of the database, which ends the socket on its own.
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence; {:?}", cut.entries);
        let sockets = cut.entries.iter().filter(|entry| matches!(entry, Entry::Opened(_))).count();
        assert_eq!(sockets, if replaced == Drained::NotByPause { 1 } else { 2 }, "one replacement at most; {:?}", cut.entries);
        assert_eq!((event.initiator == CableCloseInitiator::Server && event.failure.is_none(), event.code, event.reason.as_deref(), replaced), (true, Some(4429), Some("RATE_LIMITED"), Drained::AtPause), "(server report, reported code, reported reason, next socket) of a limit during a drain; {:?}", cut.entries);
    })
    .await;
}

/// The public fields of one close report: code, reason, initiator and whether it carries no failure.
type CloseFields = (Option<u16>, Option<String>, CableCloseInitiator, bool);

/// What a client shows behind an authenticated revocation. `report` is the close report that the registered reader accepted,
/// `closes_end` and `reader` are the terminals of the closes reader and of the data reader, `reopened` the phase of a reopen
/// and whether it publishes no identity, `signed_in` the phase behind a sign-in on that reopen.
#[derive(Debug, PartialEq)]
struct Revoked { report: Option<CloseFields>, closes_end: Result<Option<ReadValue>, String>, reader: Result<Option<ReadValue>, String>, reopened_socket: bool, credential: bool, reopened: (SessionStanding, bool), signed_in: Result<SessionStanding, String> }

/// V793: an established signed socket delivers one admitted change, then the peer sends the authenticated `closing` with
/// 4401. The live session is revoked: the data reader ends with `SessionEnded`, no socket follows, the store holds no
/// credential, and a reopen of the same file and store shows no session and no identity and its public sign-in succeeds.
///
/// The peer echoes the code of a client close as the native end of that socket. A client that closed with 4401 would then
/// get a native 4401, a second revocation input, so the run requires a journal with no client close of that code. Other
/// close codes are not judged.
///
/// The closes reader belongs to the revoked epoch. It either accepts one report with the code and reason of the `closing`,
/// from the server and without a failure, and then gives `Ended(SessionEnded)`, or its first item is already that end. A run
/// by the direct end shows nothing about a report, neither that one was published nor what it held. The data reader is
/// pulled behind that first item: behind a direct end its first item must be the end too, because termination outranks
/// unaccepted data. Behind a report the end is not known yet, so `Ready` or `Gap` may come first.
///
/// The admitted change matters: a client that takes this `closing` for a drop reconnects at once, with no clock step. The
/// feed is read behind the ends of both readers and before the clock moves 30 s, the ceiling of the backoff.
///
/// Limits. Demand: no reader asks for a channel behind the revocation, so a client that would reconnect for renewed demand
/// passes. A second socket is watched for 1 s of real time behind the clock step. Disposal: the end of the first socket is
/// not judged, and the journal is read behind the close of the database, which ends sockets on its own. HTTP: the peer
/// records no fault for a path other than sign-in and GraphQL, so a logout request passes. Order: nothing is claimed between
/// the report, the reader ends, the removal of the credential and the socket close, and removal that waits for the close of
/// the database passes. Storage: the reopen is judged by its public status and sign-in only, so nothing is claimed about
/// erasure from the file; telling a saved login that an empty store hides from a removed one rests on V752, which is red.
/// Not read: other sessions, demand held over time, stored rows and a `closing` before the confirmation.
#[tokio::test(flavor = "multi_thread")]
async fn authenticated_revocation_closing_ends_the_session_and_opens_no_socket() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let vault = Arc::new(Vault::default());
        let clock = TestClock::new(1_000);
        let (http, cable, database, directory) = cable_database_in((peer, server_key.clone(), pin.clone()), shared_note_model(), None, clock.clone(), vault.clone()).await;
        let tags = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
        let ReadClaim::Claimed { reader: tags_reader } = tags.claim_reader().await else { panic!("setup: the control claim was refused") };
        let ready = bounded("control registration", tags.pull(tags_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the control reader is not ready: {ready:?}");
        let (socket, control) = cable.sent(|frame| subscribes(frame, TAG_EVENTS)).await.expect("setup: no control subscribe");
        let closes = database.subscribe_values(database.session_epoch(), ReadRequest::CableCloses);
        let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the closes claim was refused") };
        let ready = bounded("closes registration", closes.pull(closes_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the closes reader is not ready: {ready:?}");
        cable.push(socket, json!({"t":"next","id":control["id"],"result":{"data":{"tagChanged":{"__typename":"Tag","id":"t1"}}}}));
        let admitted = bounded("admitted change", tags.pull(tags_reader)).await;
        assert!(matches!(&admitted, Ok(Some(ReadValue::Event { id, .. })) if id == "t1"), "setup: no admitted change: {admitted:?}; journal {:?}", cable.journal().entries);
        ping_round_trip(&cable, socket, 1).await;
        assert!(socket == 0 && vault.get().expect("setup: store refused").is_some(), "setup: no first socket with a stored credential");

        let from = cable.journal().entries.len();
        cable.push(socket, json!({"t":"closing","code":4401,"reason":"REVOKED"}));
        let first = bounded("cable close", closes.pull(closes_reader)).await;
        // Printed at once, as each observation below, so that a later failure keeps it.
        eprintln!("V793 first item of the closes reader: {first:?}");
        let tolerated = if matches!(first, Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded }))) { 0 } else { 2 };
        let mut reader = bounded("reader end", tags.pull(tags_reader)).await;
        for _ in 0..tolerated {
            if !matches!(reader, Ok(Some(ReadValue::Ready | ReadValue::Gap))) { break; }
            reader = bounded("reader end", tags.pull(tags_reader)).await;
        }
        eprintln!("V793 end of the data reader: {reader:?}");
        let (report, closes_end) = match first {
            Ok(Some(ReadValue::CableClose { event, .. })) => (Some((event.code, event.reason, event.initiator, event.failure.is_none())), bounded("closes end", closes.pull(closes_reader)).await),
            other => (None, other),
        };
        eprintln!("V793 end of the closes reader: {closes_end:?}");

        feed_settled(&database).await; // The feed cut of the standing clock.
        clock.advance(30_000);
        feed_settled(&database).await;
        let replaced = appears(&cable, from, |entry| *entry == Entry::Opened(1)).await;
        database.close_database().await.expect("the database did not close behind the revocation");
        let credential = vault.get().expect("setup: store refused").is_some();
        let cut = cable.journal(); // Behind the close, so a late socket is in it.
        eprintln!("V793 credential kept: {credential}; journal {:?}", cut.entries);

        let (schema, options) = cable_declaration(shared_note_model(), None);
        let config = Config { path: Some(directory.path().join("cable.sqlite").to_str().unwrap().to_owned()) };
        let reopened = OpenDatabase::new().open_with_clock(config, schema, signed_ports(http.clone(), server_key, pin, vault.clone()), clock.clone(), options, None).await.expect("setup: reopen refused");
        reopened.set_online(true).await.expect("setup: online switch refused after the reopen");
        let status = reopened.session_status().expect("setup: status refused after the reopen");
        let standing = (status.phase, status.identity.is_none());
        eprintln!("V793 reopen (phase, no identity): {standing:?}");
        // The accepted body is dropped unread, so no secret or identity reaches the output.
        let signed_in = match tokio::time::timeout(Duration::from_secs(2), reopened.session_call("signIn".into(), json!({"value":"account"}).to_string())).await {
            Err(_) => Err("unanswered".into()),
            Ok(Ok(_)) => Ok(reopened.session_status().expect("setup: status refused behind the sign-in").phase),
            Ok(Err(DbError::Session { code, .. })) => Err(format!("{code:?}")),
            Ok(Err(_)) => Err("another error".into()),
        };
        eprintln!("V793 sign-in on the reopen: {signed_in:?}");
        reopened.close_database().await.expect("setup: the reopened database did not close");

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence; {:?}", cut.entries);
        assert!(!cut.entries.iter().any(|entry| matches!(entry, Entry::Closed(_, 4401))), "the client closed with 4401 and the peer echoes it as a native 4401, so the `closing` is not the only revocation input; {:?}", cut.entries);
        let reopened_socket = replaced || cut.entries.contains(&Entry::Opened(1));
        // With no report accepted, `closes_end` holds the first item of that reader, which must then be the end.
        let expected_report = report.as_ref().map(|_| (Some(4401), Some("REVOKED".to_owned()), CableCloseInitiator::Server, true));
        let ended = Ok(Some(ReadValue::Ended { cause: EndCause::SessionEnded }));
        let seen = Revoked { report, closes_end, reader, reopened_socket, credential, reopened: standing, signed_in };
        let expected = Revoked { report: expected_report, closes_end: ended.clone(), reader: ended, reopened_socket: false, credential: false, reopened: (SessionStanding::None, true), signed_in: Ok(SessionStanding::Active) };
        assert_eq!(seen, expected, "behind an authenticated closing with 4401; {:?}", cut.entries);
    })
    .await;
}

/// The place of the close of V795: in place of the challenge, or in place of the channel confirmation that follows it.
#[derive(Clone, Copy, Debug)]
enum Unbound { BeforeChallenge, BehindChallenge }

/// V795: the peer closes the first socket with a native 4401 and `REVOKED` before the client sends a hello, so no
/// credential is bound to that socket. Two inputs, each with its own database, with one verdict: the session status stays
/// the same, no refusal is published for the close and no login is made. The same reader receives a change on the next
/// socket and a signed read succeeds. A client that revokes on a challenge alone passes the first input only.
///
/// Order: before the challenge the peer's close is the one callback queued for the first socket. Behind the challenge it
/// is queued by the receipt of the channel subscribe, in place of the confirmation. The raw journal shows that subscribe
/// ahead of the close, no hello on the first socket and the hello of the next one. The next socket is looked for on the standing
/// clock, at 799 ms and at 1000 ms, and it must show first at the last cut. The session status is read behind that. The
/// refusal reader subscribes before the channel is demanded and is first pulled behind both controls. Each control is a
/// signed read that the peer answers with a sealed `UNAUTHENTICATED` (docs/server-sync.md): the first in the session of
/// the close, the second behind a local reset and a new sign-in, so with a later epoch. Each control asks one position and
/// must return `Unauthorized` to its caller (docs/server-sync.md, bridge.md). The refusal stream is ordered
/// (bridge.md) and survives the account change (account.md). Its items up to the first one with the later epoch must be
/// the two controls alone. A further item of the first session, also one equal to its control, stands among them.
/// Nothing is pulled before the reset, so a reset that drops unread refusals also drops the first control and fails.
///
/// The refusal reader is registered by the call that returns it, before the channel is demanded; a refusal published before
/// that call is not seen. Nothing is checked in durable storage: no reopen, and the saved credential is not read.
///
/// Limits: each cut of the clock is observed for at most 1 s of real time. Cannot be distinguished: a false item equal to
/// the first control when the true one is not published; a false item with the later epoch equal to the second control,
/// which is taken for it; anything published behind the first item with the later epoch. The session status of the first
/// session is not read behind its control. The raw journal is read before the reset, so a hello sent on the first socket
/// behind that cut is not seen. The 4401 is a native close code of the scripted transport. Both inputs run in turn under
/// the bound of one test: a failed setup or a hang of the first one hides the second. Its printed observations of each
/// phase stay.
///
/// Not covered: TLS verification itself, a 4401 behind the hello, a close behind the confirmation and ahead of the hello,
/// an authenticated `closing`, an HTTP status on the upgrade, later delays of the backoff, a profile without revocation,
/// a real network.
#[tokio::test(flavor = "multi_thread")]
async fn native_4401_before_the_hello_keeps_the_signed_session_for_the_same_reader() {
    let (first_keys, second_keys) = (Peer::new(), Peer::new());
    within(async {
        // Both outcomes are judged together, so a divergence of one input does not hide the other. A failed setup does.
        let first = unbound_close(first_keys, Unbound::BeforeChallenge).await;
        let second = unbound_close(second_keys, Unbound::BehindChallenge).await;
        assert_eq!((first.0, second.0), (first.1, second.1), "(before the challenge, behind the challenge): (session status, logins, next socket, signed read, refusals up to the later epoch) behind a 4401 that binds no credential");
    })
    .await;
}

/// Session status, logins, next socket, signed read and refusals up to the later epoch.
type UnboundOutcome = (crate::ffi::SessionStatus, usize, Replaced, Option<Vec<Note>>, Vec<crate::ffi::SessionRefusal>);

/// One input of V795 on its own database. Gives the observed and the expected outcome.
async fn unbound_close(keys: (Peer, String, String), input: Unbound) -> (UnboundOutcome, UnboundOutcome) {
        const REASON: &str = "REVOKED";
        let clock = TestClock::new(1_000);
        let (http, cable, database, _directory) = cable_database(keys, shared_note_model(), None, clock.clone()).await;
        let signed_in = database.session_status().expect("setup: no session status");
        assert_eq!(signed_in.phase, SessionStanding::Active, "setup: not signed in");
        let refusals = database.session_refusals().expect("setup: the refusal subscription was refused");
        cable.record_handshake();
        let prefix = match input {
            Unbound::BeforeChallenge => { cable.end_next_open(4401, REASON); vec![Entry::Opened(0), Entry::PeerEnded(0)] }
            Unbound::BehindChallenge => { cable.end_next_channel(4401, REASON); vec![Entry::Opened(0), Entry::Channel(0), Entry::PeerEnded(0)] }
        };
        let closes = database.subscribe_values(database.session_epoch(), ReadRequest::CableCloses);
        let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the closes claim was refused") };
        let ready = bounded("closes registration", closes.pull(closes_reader)).await;
        assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the closes reader is not ready: {ready:?}");
        let tags = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
        let ReadClaim::Claimed { reader: tags_reader } = tags.claim_reader().await else { panic!("setup: the claim was refused") };

        let ended = cable.entry_after(0, |entry| *entry == Entry::PeerEnded(0)).await;
        assert!(ended.is_some(), "setup: the peer did not close the first socket; journal {:?}", cable.journal().entries);
        let report = bounded("cable close", closes.pull(closes_reader)).await;
        let public = matches!(&report, Ok(Some(ReadValue::CableClose { event, .. })) if event.code == Some(4401) && event.reason.as_deref() == Some(REASON) && event.initiator == CableCloseInitiator::Server && event.failure.is_none());
        assert!(public, "setup: no public report of the native close: {report:?}; journal {:?}", cable.journal().entries);
        feed_settled(&database).await;
        let first = cable.journal().entries;
        assert!(first.starts_with(&prefix), "setup: {input:?}: the journal does not begin with {prefix:?}; {first:?}");

        let opened = |entry: &Entry| *entry == Entry::Opened(1);
        let replaced = 'observed: {
            if appears(&cable, 0, opened).await { break 'observed Replaced::OnStandingClock; }
            clock.advance(799);
            if appears(&cable, 0, opened).await { break 'observed Replaced::BeforeShortestDelay; }
            clock.advance(201);
            if appears(&cable, 0, opened).await { Replaced::WithinFirstDelay } else { Replaced::NotByLongestDelay }
        };
        let status = database.session_status().expect("no session status behind the close");
        eprintln!("V795 {input:?}: {replaced:?}; status {status:?}; journal {:?}", cable.journal().entries);
        if replaced != Replaced::NotByLongestDelay { delivers_on_replacement(&cable, &tags, tags_reader, 0, "native 4401 before the hello").await; }
        http.generation.store(7, Ordering::SeqCst);
        let read = database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), vec!["2".into()]).await.map(notes).ok();
        http.generation.store(20, Ordering::SeqCst);
        // The error detail can carry a response body, so only the kind of the result is kept.
        let first_unauthorized = matches!(database.nodes(database.session_epoch(), "Note".into(), "byIds".into(), vec!["3".into()]).await, Err(DbError::Unauthorized { .. }));
        // The sent requests hold keys, so they are only counted.
        let logins = http.sent.lock().unwrap().iter().filter(|request| request["path"] == "/sign-in").count();
        let cut = cable.journal(); // Before the reset, which ends the socket on its own.
        database.session_reset().await.expect("setup: reset refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: second login refused");
        let later = database.session_epoch();
        assert_ne!(later, signed_in.epoch, "setup: the epoch did not change");
        let second_unauthorized = matches!(database.nodes(later, "Note".into(), "byIds".into(), vec!["4".into()]).await, Err(DbError::Unauthorized { .. }));
        let mut published = Vec::new();
        while published.len() < 4 && published.last().is_none_or(|item: &crate::ffi::SessionRefusal| item.epoch != later) {
            // The bound only fails the run. It is never read as the absence of a refusal.
            let item = tokio::time::timeout(Duration::from_secs(1), refusals.next()).await.unwrap_or_else(|_| panic!("the refusal reader lost a control, behind {published:?}"));
            let Some(item) = item else { break };
            published.push(item);
        }
        eprintln!("V795 {input:?}: refusal stream up to the later epoch {later}: {published:?}");
        database.close_database().await.unwrap();

        assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
        assert!(!cut.dropped, "the journal dropped evidence; {:?}", cut.entries);
        assert!(!cut.entries.iter().any(|entry| matches!(entry, Entry::Sent(0, _))), "a decrypted frame is journaled for the first socket; {:?}", cut.entries);
        assert!(!cut.entries.contains(&Entry::Hello(0)), "setup: {input:?}: a hello left on the closed socket; {:?}", cut.entries);
        assert!(replaced == Replaced::NotByLongestDelay || cut.entries.contains(&Entry::Hello(1)), "setup: {input:?}: the record shows no hello of the next socket; {:?}", cut.entries);
        assert_eq!((first_unauthorized, second_unauthorized), (true, true), "setup: (first, second) control returned Unauthorized to its caller");
        let refused = http.exchanges.lock().unwrap().iter().filter(|sent| sent.generation == 20).cloned().collect::<Vec<_>>();
        assert_eq!(refused, ["3", "4"].map(|id| Exchange { answered: None, ..exchange(&[id], 20, &[]) }), "setup: the controls did not reach the peer as signed reads");
        let control = |epoch| crate::ffi::SessionRefusal { epoch, reason: crate::ffi::SessionRefusalReason::Unauthenticated };
        let controls = vec![control(signed_in.epoch), control(later)];
        let seen: UnboundOutcome = (status, logins, replaced, read, published);
        let expected: UnboundOutcome = (signed_in, 1, Replaced::WithinFirstDelay, Some(vec![note("2", 7)]), controls);
        eprintln!("V795 {input:?}: seen {seen:?}; expected {expected:?}; {:?}", cut.entries);
        (seen, expected)
}

/// V797: behind a real challenge and channel confirmation the hello send stays pending, the peer closes with 4429, and
/// the send returns false only behind the return of that close callback. The peer takes no hello. Two inputs, each with
/// its own database, `retryAfter` 8 and 12, with one verdict: the first close report carries the code, reason and server
/// origin of the peer and no failure, the next socket is first observed by the cut at the supplied delay, and the same
/// `Tag` events reader gets a change on it.
///
/// Limits: a real timer can reach the same numbered cut on both inputs, so neither a constant pause is excluded nor an
/// exact instant shown. The exact journal prefix rules out an interleaved local close. An abandoned send and a close
/// that rejects the hello before it reaches the port are other inputs. `intended`, the connection ID and later reports
/// are not judged. The V797 row of the selftest manifest holds the other limits.
#[tokio::test(flavor = "multi_thread")]
async fn rate_limit_close_during_a_refused_hello_holds_the_next_socket() {
    let (first_keys, second_keys) = (Peer::new(), Peer::new());
    within(async {
        // At once, so that both stay below the work bound.
        let (first, second) = tokio::join!(limited_hello(first_keys, r#"{"retryAfter":8}"#, 8_000), limited_hello(second_keys, r#"{"retryAfter":12}"#, 12_000));
        assert_eq!((first.0, second.0), (first.1, second.1), "(retryAfter 8, retryAfter 12): (public close, next socket)");
    })
    .await;
}

/// Code, reason, initiator and failure of the first public close, and the cut that showed the next socket.
type LimitedHello = ((Option<u16>, Option<String>, CableCloseInitiator, Option<RawFailure>), Floored);

/// One input of V797. Gives the observed and the expected outcome. A setup or delivery failure panics at once. The step
/// to the limit is observed with no database or peer input behind it.
async fn limited_hello(keys: (Peer, String, String), reason: &'static str, limit: u64) -> (LimitedHello, LimitedHello) {
    let clock = TestClock::new(1_000);
    let (http, cable, database, _directory) = cable_database(keys, shared_note_model(), None, clock.clone()).await;
    cable.record_handshake();
    cable.refuse_next_hello(4429, reason);
    let closes = database.subscribe_values(database.session_epoch(), ReadRequest::CableCloses);
    let ReadClaim::Claimed { reader: closes_reader } = closes.claim_reader().await else { panic!("setup: the closes claim was refused") };
    let ready = bounded("closes registration", closes.pull(closes_reader)).await;
    assert!(matches!(ready, Ok(Some(ReadValue::Ready))), "setup: the closes reader is not ready: {ready:?}");
    let tags = database.subscribe_values(database.session_epoch(), ReadRequest::Events { model: "Tag".into() });
    let ReadClaim::Claimed { reader: tags_reader } = tags.claim_reader().await else { panic!("setup: the claim was refused") };

    let refused = cable.entry_after(0, |entry| *entry == Entry::Rejected(0)).await;
    assert!(refused.is_some(), "setup: the hello send did not return behind the peer close; journal {:?}", cable.journal().entries);
    let report = bounded("cable close", closes.pull(closes_reader)).await;
    let Ok(Some(ReadValue::CableClose { event, .. })) = report else { panic!("no close report: {report:?}; journal {:?}", cable.journal().entries) };
    feed_settled(&database).await;
    let first = cable.journal().entries;
    assert!(first.starts_with(&[Entry::Opened(0), Entry::Channel(0), Entry::PeerEnded(0), Entry::Rejected(0)]), "setup: not the order of this input; {first:?}");
    let (mut elapsed, mut replaced) = (0, Floored::NotByLimit);
    for (at, cut) in [(1_000, Floored::BeforeDemandStep), (5_000, Floored::ByDefaultFloor), (limit - 1, Floored::BeforeLimit), (limit, Floored::AtLimit)] {
        clock.advance(at - elapsed);
        elapsed = at;
        if at < limit { feed_settled(&database).await; }
        if appears(&cable, 0, |entry| *entry == Entry::Opened(1)).await { replaced = cut; break; }
    }
    eprintln!("V797 {reason}: {replaced:?}; report {event:?}; journal {:?}", cable.journal().entries);
    if replaced != Floored::NotByLimit { delivers_on_replacement(&cable, &tags, tags_reader, 0, reason).await; }
    let cut = cable.journal(); // Before the close of the database, which ends the socket on its own.
    database.close_database().await.unwrap();

    assert_eq!(*http.faults.lock().unwrap(), Vec::<Value>::new(), "setup: the peer received an unexpected request");
    assert!(!cut.dropped, "the journal dropped evidence; {:?}", cut.entries);
    let sockets = cut.entries.iter().filter(|entry| matches!(entry, Entry::Opened(_))).count();
    assert_eq!(sockets, if replaced == Floored::NotByLimit { 1 } else { 2 }, "one replacement at most; {:?}", cut.entries);
    assert!(replaced == Floored::NotByLimit || cut.entries.contains(&Entry::Hello(1)), "setup: no hello on the replacement; {:?}", cut.entries);
    let seen = ((event.code, event.reason, event.initiator, event.failure), replaced);
    let expected = ((Some(4429), Some(reason.to_owned()), CableCloseInitiator::Server, None), Floored::AtLimit);
    eprintln!("V797 {reason}: seen {seen:?}; expected {expected:?}; {:?}", cut.entries);
    (seen, expected)
}

/// V826: signed reset keeps the device rows and files and hides the old account file. One device file is resolved by URL
/// before the reset, the other only after the successor login. Not covered: which account that login belongs to, physical
/// erasure, the lifetime of an old path, bytes before that login, credential-free ownership (V713).
#[tokio::test(flavor = "multi_thread")]
async fn signed_reset_keeps_device_attachment_bytes_and_hides_the_account_attachment() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let models: Vec<_> = [("DeviceNote", "device"), ("AccountNote", "account")].into_iter().map(|(name, scope)| {
            let mut file = FieldSpec::file("doc");
            file.nullable = true;
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), file]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let schema = json!({ "models": models }).to_string();
        let directory = tempfile::tempdir().unwrap();
        let config = || Config { path: Some(directory.path().join("mixed-files.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let vault = Arc::new(Vault::default());
        let clock = TestClock::new(1_000);
        let ports = || signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
        let open = || async { OpenDatabase::new().open_with_clock(config(), schema.clone(), ports(), clock.clone(), OpenOptions::default(), None).await.expect("setup: signed open refused") };
        let sign_in = |database: Arc<Database>| async move {
            database.set_online(true).await.expect("setup: online switch refused");
            database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
            assert!(matches!(database.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity.is_some()), "setup: the login gave no active session");
        };
        // Every 8-byte word names its file and position, so no two 4 KiB blocks are equal.
        let pattern = |seed: u64, length: usize| -> Vec<u8> { (0..length).map(|at| (seed << 32 | (at / 8) as u64).to_le_bytes()[at % 8]).collect() };
        let attach = |database: Arc<Database>, model: &'static str, bytes: Vec<u8>| {
            let source = directory.path().join(format!("{model}.source"));
            async move {
                let receipt = database.create(database.session_epoch(), model.into(), "{}".into(), "{}".into()).await.expect("row refused");
                let row = receipt.optimistic_value.expect("create returned no row").id;
                std::fs::write(&source, &bytes).unwrap();
                let file = database.attach_file(database.session_epoch(), model.into(), row.clone(), "doc".into(), source.to_str().unwrap().into(), model.into(), "application/octet-stream".into()).await.expect("attach refused");
                std::fs::remove_file(&source).unwrap();
                assert_eq!(file.size, bytes.len() as u64, "{model} attachment size");
                (row, file)
            }
        };
        let observe = |database: Arc<Database>, model: &'static str, id: String| async move {
            let row = database.read_row(database.session_epoch(), model.into(), id.clone()).await.map(|row| row.map(|row| (row.id, row.cells))).map_err(|error| format!("{error:?}"));
            (row, database.file(database.session_epoch(), model.into(), id, "doc".into()).await.map_err(|error| format!("{error:?}")))
        };
        let held = |database: Arc<Database>, model: &'static str, id: String| async move {
            let url = database.url(database.session_epoch(), model.into(), id, "doc".into()).await.map_err(|error| format!("{error:?}"))?;
            url.map(|path| std::fs::read(path).map_err(|error| error.kind().to_string())).transpose()
        };
        let warm_bytes = pattern(1, 2 * 1024 * 1024 + 17);
        let account_bytes = pattern(3, 3000);
        let cold_bytes = pattern(2, 2 * 1024 * 1024 + 19);
        let known = [("device-warm", warm_bytes.clone()), ("device-cold", cold_bytes.clone()), ("account", account_bytes.clone())];
        // Names the first differing byte and the file that owns that block.
        let describe = |seen: &Result<Option<Vec<u8>>, String>, expected: &[u8]| match seen {
            Ok(Some(read)) => {
                let first = read.iter().zip(expected).position(|(left, right)| left != right);
                let block = first.and_then(|at| read.chunks(4096).nth(at / 4096));
                let owner = block.and_then(|block| known.iter().find_map(|(label, bytes)| bytes.chunks(4096).position(|source| source == block).map(|number| (*label, number))));
                format!("read {} of {} bytes, first difference {first:?}, that 4 KiB block is (owner, block) {owner:?}", read.len(), expected.len())
            }
            other => format!("{other:?}"),
        };
        // Printed at once and kept in order, so a later panic cannot hide an earlier divergence.
        let diverged = |failures: &mut Vec<String>, what: String| { eprintln!("{what}"); failures.push(what); };
        let database = open().await;
        sign_in(database.clone()).await;
        let (warm, warm_file) = attach(database.clone(), "DeviceNote", warm_bytes.clone()).await;
        let (account, account_file) = attach(database.clone(), "AccountNote", account_bytes.clone()).await;
        // The cold file is never resolved by URL before the successor login: an earlier URL can leave a copy that hides lost bytes.
        let (cold, cold_file) = attach(database.clone(), "DeviceNote", cold_bytes.clone()).await;
        assert_ne!(warm, cold, "setup: the device attachments share a key");
        let original = database.session_status().expect("setup: status refused").identity;
        database.close_database().await.expect("setup: first close refused");
        drop(database);
        let database = open().await;
        assert!(matches!(database.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity == original), "setup: the clean reopen lost the saved login");
        let kept = observe(database.clone(), "DeviceNote", warm.clone()).await;
        assert!(matches!(&kept.0, Ok(Some((id, _))) if *id == warm) && kept.1 == Ok(Some(warm_file)), "setup: device row and metadata before reset: {kept:?}");
        assert!(held(database.clone(), "DeviceNote", warm.clone()).await == Ok(Some(warm_bytes.clone())), "setup: device bytes before reset");
        assert_eq!(observe(database.clone(), "AccountNote", account.clone()).await.1, Ok(Some(account_file)), "setup: account metadata before reset");
        assert!(held(database.clone(), "AccountNote", account.clone()).await == Ok(Some(account_bytes)), "setup: account bytes before reset");
        let kept_cold = observe(database.clone(), "DeviceNote", cold.clone()).await;
        assert!(matches!(&kept_cold.0, Ok(Some((id, _))) if *id == cold) && kept_cold.1 == Ok(Some(cold_file)), "setup: cold device row and metadata before reset: {kept_cold:?}");
        // Booleans only, so no identity or credential reaches the output: (not active and no identity, empty vault).
        let signed_out = |database: &Database| (
            matches!(database.session_status(), Ok(status) if status.phase != SessionStanding::Active && status.identity.is_none()),
            matches!(vault.get(), Ok(None)),
        );
        let devices = [("device-warm", warm.clone(), kept, warm_bytes), ("device-cold", cold.clone(), kept_cold, cold_bytes)];
        let mut failures = Vec::new();
        database.session_reset().await.expect("setup: reset refused");
        let seen = signed_out(&database);
        if seen != (true, true) { diverged(&mut failures, format!("(signed out, empty vault) after reset: {seen:?}")); }
        for (label, id, expected, _) in &devices {
            let seen = observe(database.clone(), "DeviceNote", id.clone()).await;
            if seen != *expected { diverged(&mut failures, format!("{label} after reset: {seen:?}")); }
        }
        database.close_database().await.expect("setup: close after reset refused");
        drop(database);
        let database = open().await;
        let seen = signed_out(&database);
        if seen != (true, true) { diverged(&mut failures, format!("(signed out, empty vault) after reopen, before login: {seen:?}")); }
        for (label, id, expected, _) in &devices {
            let seen = observe(database.clone(), "DeviceNote", id.clone()).await;
            if seen != *expected { diverged(&mut failures, format!("{label} after reopen, before login: {seen:?}")); }
        }
        sign_in(database.clone()).await;
        for (label, id, expected, bytes) in &devices {
            let seen = observe(database.clone(), "DeviceNote", id.clone()).await;
            if seen != *expected { diverged(&mut failures, format!("{label} after login: {seen:?}")); }
            let read = held(database.clone(), "DeviceNote", id.clone()).await;
            if !matches!(&read, Ok(Some(read)) if read == bytes) { diverged(&mut failures, format!("{label} bytes after login: {}", describe(&read, bytes))); }
        }
        for stage in ["before new writes", "after new attachments"] {
            if stage == "after new attachments" {
                // Keys are unique within a model only.
                for (model, old, bytes) in [("DeviceNote", vec![&warm, &cold], pattern(4, 3001)), ("AccountNote", vec![&account], pattern(5, 3002))] {
                    let (id, file) = attach(database.clone(), model, bytes.clone()).await;
                    if old.contains(&&id) { diverged(&mut failures, format!("{model}: the new attachment reuses the key {id}")); }
                    let seen = observe(database.clone(), model, id.clone()).await.1;
                    if seen != Ok(Some(file)) { diverged(&mut failures, format!("{model}: new metadata {seen:?}")); }
                    let read = held(database.clone(), model, id).await;
                    if !matches!(&read, Ok(Some(read)) if *read == bytes) { diverged(&mut failures, format!("{model}: new bytes: {}", describe(&read, &bytes))); }
                }
            }
            let file = observe(database.clone(), "AccountNote", account.clone()).await.1;
            if file != Ok(None) { diverged(&mut failures, format!("old account metadata {stage}: {file:?}")); }
            let bytes = held(database.clone(), "AccountNote", account.clone()).await;
            if bytes != Ok(None) { diverged(&mut failures, format!("old account URL {stage}: {:?}", bytes.map(|bytes| bytes.map(|bytes| bytes.len())))); }
        }
        database.close_database().await.expect("setup: last close refused");
        let peer_seen = (http.faults.lock().unwrap().len(), http.retired.lock().unwrap().len(), http.peer.lock().unwrap().contract.last());
        if peer_seen != (0, 1, 1) { diverged(&mut failures, format!("(unexpected requests, replaced logins, successor cursor) = {peer_seen:?}")); }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}

/// V827: signed disk data reopened without verification ports gives NoSession for account file metadata and URL, for a
/// stored and an absent key. The device file stays readable and the original ports restore the session and both files.
/// Not covered: reset, physical deletion, a concurrent session end, subject models, native wrappers.
#[tokio::test(flavor = "multi_thread")]
async fn account_file_reads_without_verification_ports_refuse_stored_and_absent_keys() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let models: Vec<_> = [("DeviceNote", "device"), ("AccountNote", "account")].into_iter().map(|(name, scope)| {
            let mut file = FieldSpec::file("doc");
            file.nullable = true;
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), file]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let schema = json!({ "models": models }).to_string();
        let Ok(directory) = tempfile::tempdir() else { panic!("setup: no temporary directory") };
        let http = Arc::new(SignedPeer::new(peer));
        let vault = Arc::new(Vault::default());
        let clock = TestClock::new(1_000);
        let ports = || signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
        let open = |ports: OpenPorts| {
            let config = Config { path: Some(directory.path().join("unverified-files.sqlite").to_str().unwrap().to_owned()) };
            let (schema, clock) = (schema.clone(), clock.clone());
            async move {
                let Ok(database) = OpenDatabase::new().open_with_clock(config, schema, ports, clock, OpenOptions::default(), None).await else { panic!("setup: open refused") };
                database
            }
        };
        // Authorized reads only: metadata and the bytes behind the URL. An error says whether it is NoSession.
        let observe = |database: Arc<Database>, model: &'static str, id: String| async move {
            let refused = |error: DbError| matches!(error, DbError::NoSession { .. });
            let file = database.file(database.session_epoch(), model.into(), id.clone(), "doc".into()).await.map_err(refused);
            let url = database.url(database.session_epoch(), model.into(), id, "doc".into()).await.map_err(refused);
            (file, url.map(|path| path.map(|path| std::fs::read(path).ok())))
        };
        // The result category only: a returned value is neither opened nor printed.
        fn category<T>(result: Result<Option<T>, DbError>) -> &'static str {
            match result { Err(DbError::NoSession { .. }) => "NoSession", Err(_) => "another error", Ok(Some(_)) => "a value", Ok(None) => "a miss" }
        }

        let database = open(ports()).await;
        assert!(database.set_online(true).await.is_ok(), "setup: online switch refused");
        assert!(database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.is_ok(), "setup: login refused");
        let mut written = Vec::new();
        for (model, seed) in [("DeviceNote", 0xD1_u8), ("AccountNote", 0xAC)] {
            let epoch = database.session_epoch();
            let Ok(receipt) = database.create(epoch, model.into(), "{}".into(), "{}".into()).await else { panic!("setup: row refused") };
            let Some(row) = receipt.optimistic_value.map(|row| row.id) else { panic!("setup: create returned no row") };
            let source = directory.path().join(format!("{model}.source"));
            assert!(std::fs::write(&source, vec![seed; 3000]).is_ok(), "setup: source not written");
            let Ok(file) = database.attach_file(epoch, model.into(), row.clone(), "doc".into(), source.to_str().unwrap().into(), model.into(), "application/octet-stream".into()).await else { panic!("setup: attach refused") };
            assert!(std::fs::remove_file(&source).is_ok(), "setup: source not removed");
            let seen = observe(database.clone(), model, row.clone()).await;
            assert!(seen == (Ok(Some(file)), Ok(Some(Some(vec![seed; 3000])))), "setup: {model} authorized file read");
            written.push((row, seen));
        }
        let Ok([(device, kept_device), (account, kept_account)]) = <[_; 2]>::try_from(written) else { panic!("setup: two files expected") };
        let absent = "no-such-row";
        assert!(account != absent && observe(database.clone(), "AccountNote", absent.to_owned()).await == (Ok(None), Ok(None)), "setup: the absent account key is no authorized miss");
        let Ok(status) = database.session_status() else { panic!("setup: status refused") };
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the original session is not active with an identity");
        let original = status.identity;
        let Ok(secret) = vault.get() else { panic!("setup: credential store refused") };
        assert!(secret.is_some(), "setup: the login left no credential");
        assert!(database.close_database().await.is_ok(), "setup: signed close refused");
        drop(database);
        let database = open(OpenPorts::default()).await;
        let inactive = matches!(database.session_status(), Ok(status) if status.phase != SessionStanding::Active && status.identity.is_none());
        let device_before = observe(database.clone(), "DeviceNote", device.clone()).await;
        let mut failures = Vec::new();
        for (key, id) in [("stored", account.clone()), ("absent", absent.to_owned())] {
            let metadata = category(database.file(database.session_epoch(), "AccountNote".into(), id.clone(), "doc".into()).await);
            let url = category(database.url(database.session_epoch(), "AccountNote".into(), id, "doc".into()).await);
            for (what, outcome) in [("metadata", metadata), ("URL", url)] {
                if outcome != "NoSession" { failures.push(format!("{what} of the {key} account key: expected NoSession, got {outcome}")); }
            }
        }
        let device_after = observe(database.clone(), "DeviceNote", device.clone()).await;
        if database.close_database().await.is_err() { failures.push("without ports: close refused".into()); }
        drop(database);

        let database = open(ports()).await;
        let restored = matches!(database.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity == original);
        let account_restored = observe(database.clone(), "AccountNote", account).await;
        let device_restored = observe(database.clone(), "DeviceNote", device).await;
        if database.close_database().await.is_err() { failures.push("restored: close refused".into()); }
        if !inactive { failures.push("without ports: an account or identity is published".into()); }
        if device_before != kept_device || device_after != kept_device { failures.push("without ports: the device file is unreadable or changed".into()); }
        if !restored { failures.push("restored: the original session is not active".into()); }
        if account_restored != kept_account || device_restored != kept_device { failures.push("restored: attachment metadata or bytes are lost or changed".into()); }
        if !matches!(vault.get(), Ok(current) if current == secret) { failures.push("restored: the stored credential changed".into()); }
        let peer_seen = (http.faults.lock().unwrap().len(), http.retired.lock().unwrap().len(), http.peer.lock().unwrap().contract.last());
        if peer_seen != (0, 0, 1) { failures.push(format!("(unexpected requests, replaced logins, login cursor) = {peer_seen:?}")); }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}

/// With a verified active account and no subject selection, a direct read of an absent key is a successful miss on the
/// account model and `NoSession` on a subject model of the same shape. The stored account row stays readable.
/// Not covered: stored subject rows, peek, queries, files, a delegated subject, reset, reopen, missing ports, wrappers.
#[tokio::test(flavor = "multi_thread")]
async fn signed_account_without_subject_delegation_refuses_an_absent_subject_key() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let models: Vec<_> = [("AccountNote", "account"), ("SubjectNote", "subject")].into_iter().map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let schema = json!({ "models": models }).to_string();
        let Ok(directory) = tempfile::tempdir() else { panic!("setup: no temporary directory") };
        let config = Config { path: Some(directory.path().join("subject.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let ports = signed_ports(http.clone(), server_key, pin, Arc::new(Vault::default()));
        let opened = OpenDatabase::new().open_with_clock(config, schema, ports, TestClock::new(1_000), OpenOptions::default(), None).await;
        let Ok(database) = opened else { panic!("setup: signed open refused") };
        assert!(database.set_online(true).await.is_ok(), "setup: online switch refused");
        assert!(database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.is_ok(), "setup: login refused");
        let epoch = database.session_epoch();
        let Ok(receipt) = database.create(epoch, "AccountNote".into(), r#"{"text":"held"}"#.into(), "{}".into()).await else { panic!("setup: account row refused") };
        let Some(id) = receipt.optimistic_value.map(|row| row.id) else { panic!("setup: create returned no row") };
        let absent = "no-such-row";
        assert!(id != absent, "setup: the absent key is the stored key");
        let stored = |row: Option<WireRow>| row.map(|row| (row.id, row.revision, row.cells));
        let Ok(kept) = database.read_row(epoch, "AccountNote".into(), id.clone()).await.map(stored) else { panic!("setup: account read refused") };
        assert!(matches!(&kept, Some((found, _, cells)) if *found == id && *cells == [Cell::Text { value: "held".into() }]), "setup: the stored account value differs");
        let Ok(before) = database.session_status() else { panic!("setup: status refused") };
        assert!(before.phase == SessionStanding::Active && before.identity.is_some(), "setup: no active account identity");

        let mut failures = Vec::new();
        // Categories only: neither a row nor an error is formatted.
        for (model, wanted) in [("AccountNote", "a miss"), ("SubjectNote", "NoSession"), ("AccountNote", "a miss")] {
            let outcome = match database.read_row(epoch, model.into(), absent.into()).await {
                Ok(None) => "a miss",
                Ok(Some(_)) => "a row",
                Err(DbError::NoSession { .. }) => "NoSession",
                Err(_) => "another error",
            };
            if database.session_epoch() != epoch { failures.push(format!("{model} absent key: the session epoch changed")); }
            if outcome != wanted { failures.push(format!("{model} absent key: expected {wanted}, got {outcome}")); }
        }
        let after = database.read_row(epoch, "AccountNote".into(), id).await.map(stored);
        if !matches!(after, Ok(row) if row == kept) { failures.push("account access: the stored row is not returned unchanged".into()); }
        let same = matches!(database.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity == before.identity);
        if !same { failures.push("account access: the active identity changed".into()); }
        if database.close_database().await.is_err() { failures.push("close refused".into()); }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}

/// A signed login on a fresh file holds no verified delegation: a local create on a `subject` model gives `NoSession`
/// and no receipt. Under the same login an `account` row saved before the attempt stays, and a new one saves after it.
/// No subject read is made, so neither the absence of a subject row nor any disk effect of the attempt is claimed.
/// Not covered: verified delegation, reopen, reset, other subject writes, native wrappers. V813 owns no ports, no login.
#[tokio::test(flavor = "multi_thread")]
async fn signed_login_without_delegation_refuses_a_local_subject_create_and_keeps_account_writes() {
    let (peer, server_key, pin) = Peer::new();
    within(async {
        let models: Vec<_> = [("AccountNote", "account"), ("SubjectNote", "subject")].into_iter().map(|(name, scope)| {
            let mut model = ModelSpec::new(name, vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            let mut declared = serde_json::to_value(model).unwrap();
            declared["partition"] = scope.into();
            declared
        }).collect();
        let directory = tempfile::tempdir().unwrap();
        let config = Config { path: Some(directory.path().join("delegation.sqlite").to_str().unwrap().to_owned()) };
        let http = Arc::new(SignedPeer::new(peer));
        let ports = signed_ports(http.clone(), server_key, pin, Arc::new(Vault::default()));
        let database = OpenDatabase::new().open_with_clock(config, json!({ "models": models }).to_string(), ports, TestClock::new(1_000), OpenOptions::default(), None).await.expect("setup: signed open refused");
        database.set_online(true).await.expect("setup: online switch refused");
        database.session_call("signIn".into(), json!({"value":"account"}).to_string()).await.expect("setup: login refused");
        let status = database.session_status().expect("setup: status refused");
        assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the login gave no verified access");
        let epoch = database.session_epoch();
        let create = |model: &str, text: &str| database.create(epoch, model.into(), json!({ "text": text }).to_string(), "{}".into());
        let read = |id: String| database.read_row(epoch, "AccountNote".into(), id);
        let cells = |text: &str| vec![Cell::Text { value: text.into() }];
        let first = create("AccountNote", "before").await.expect("setup: account create refused").optimistic_value.expect("setup: account create returned no row");
        let kept = read(first.id.clone()).await.expect("setup: account read refused").map(|row| (row.id, row.revision, row.cells));
        assert!(matches!(&kept, Some((id, _, found)) if *id == first.id && *found == cells("before")), "setup: the account control reads back as {kept:?}");

        let mut failures = Vec::new();
        match create("SubjectNote", "subject").await {
            Err(DbError::NoSession { .. }) => {}
            // A receipt is what the call returned. It is no evidence of what was persisted.
            Ok(receipt) => failures.push(format!("subject create: expected NoSession, got a receipt (with an optimistic row: {})", receipt.optimistic_value.is_some())),
            Err(error) => failures.push(format!("subject create: expected NoSession, got {error:?}")),
        }
        match read(first.id.clone()).await.map(|row| row.map(|row| (row.id, row.revision, row.cells))) {
            Ok(seen) if seen == kept => {}
            seen => failures.push(format!("first account row after the subject create: expected {kept:?}, got {seen:?}")),
        }
        match create("AccountNote", "after").await.map(|receipt| receipt.optimistic_value) {
            Ok(Some(row)) => {
                if row.id == first.id { failures.push("account create after the subject create: it reused the first row id".into()); }
                match read(row.id.clone()).await.map(|found| found.map(|found| (found.id, found.cells))) {
                    Ok(Some((id, found))) if id == row.id && found == cells("after") => {}
                    seen => failures.push(format!("account readback after the subject create: {seen:?}")),
                }
            }
            Ok(None) => failures.push("account create after the subject create: a receipt without a row".into()),
            Err(error) => failures.push(format!("account create after the subject create: {error:?}")),
        }
        match read(first.id).await.map(|row| row.map(|row| (row.id, row.revision, row.cells))) {
            Ok(seen) if seen == kept => {}
            seen => failures.push(format!("first account row after the second account create: expected {kept:?}, got {seen:?}")),
        }
        let same_login = matches!(database.session_status(), Ok(now) if now.phase == SessionStanding::Active && now.identity == status.identity);
        if !same_login || database.session_epoch() != epoch { failures.push("the login or its epoch changed during the creates".into()); }
        if let Err(error) = database.close_database().await { failures.push(format!("close: {error:?}")); }
        if !http.faults.lock().unwrap().is_empty() { failures.push("the peer received an unexpected request".into()); }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}
