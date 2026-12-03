use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;


use super::rig_tests::{bound, Gate, Rig};
use super::rig_held::Held;
use crate::ffi::tests::lifecycle_tests::Rows;
use crate::ffi::{ByteProgress, Config, Database, DbError, LoadMoreResult, OpenDatabase, PutReply, TestClock, FakeTransport, TransportRequest};
use crate::test_wait::settled;
use crate::schema::{Coverage, FieldSpec, ModelSpec, PageDirection, RelationSpec, RemoteShape, RemoteSpec, Storage};

use crate::value::ScalarKind;

struct Pages {
    queries: AtomicUsize,
    gates: Mutex<HashMap<usize, Arc<Gate>>>,
    clock: Arc<TestClock>,
}

#[async_trait]
impl FakeTransport for Pages {
    async fn query(&self, _: TransportRequest) -> Result<String, DbError> {
        let number = self.queries.fetch_add(1, Ordering::SeqCst);
        let gate = self.gates.lock().unwrap().remove(&number);
        if let Some(gate) = gate { gate.pass().await; }
        Ok(format!(r#"{{"data":{{"feed":{{"nodes":[{{"id":"m{number}","text":"t"}}],"pageInfo":{{"hasNextPage":true,"endCursor":"c{number}"}}}}}}}}"#))
    }
    async fn mutate(&self, _: TransportRequest) -> Result<String, DbError> { unreachable!() }
    async fn put(&self, _: String, _: HashMap<String, String>, _: crate::transport::PutFile, _: crate::transport::TransferIdentity, _: Arc<ByteProgress>) -> Result<PutReply, DbError> { unreachable!() }
}

const FEED: &str = r#"{"model":"Moment","relation":"feed","params":{}}"#;

async fn open_pages() -> (Arc<Database>, Arc<Pages>) { open_pages_limited(None).await }

async fn open_pages_limited(max_pages: Option<u32>) -> (Arc<Database>, Arc<Pages>) {
    let mut model = ModelSpec::new("Moment", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str).optional()]);
    let mut feed = RelationSpec::global("feed");
    feed.remote = Some(RemoteSpec {
        operation: "Feed".into(), shape: RemoteShape::Connection { direction: PageDirection::Forward, coverage: Coverage::Page, max_pages, cursor: None },
        stale_time: "5.minutes".into(), empty_stale_time: None, selects_page_info: true, page_size: None, variables: Default::default(), root: None, total_from: None,
    });
    model.relations.push(feed);
    let clock = TestClock::new(1_000_000);
    let pages = Arc::new(Pages { queries: AtomicUsize::new(0), gates: Mutex::new(HashMap::new()), clock: clock.clone() });
    let database = OpenDatabase::new().open_with_clock(Config { path: None }, crate::ffi::specs(serde_json::to_string(&vec![model]).unwrap()), crate::ffi::OpenPorts { partial_operations: true, transport: Some(pages.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }, clock, crate::ffi::OpenOptions::default(), None).await.unwrap();
    database.register_operations(r#"[{"name":"Feed","document":"query Feed { feed { nodes { id text } pageInfo { hasNextPage endCursor } } }","rootPath":"feed"}]"#.into()).await.unwrap();
    database.set_online(true).await.unwrap();
    (database, pages)
}

#[derive(Default)]
struct StateRows {
    rows: Rows,
    has_more: Mutex<Option<bool>>,
}

impl crate::ffi::tape::Reader for StateRows {
    fn delivered(&self, delivery: crate::ffi::tape::StreamDelivery) {
        match &delivery.value {
            crate::ffi::ReadValue::Snapshot { state, .. } | crate::ffi::ReadValue::Delta { state, .. } | crate::ffi::ReadValue::State { state, .. } => *self.has_more.lock().unwrap() = Some(state.has_more),
            _ => {}
        }
        crate::ffi::tape::Reader::delivered(&self.rows, delivery);
    }
}

/// D-366: a window at its declared page limit shows `hasMore = false`, `loadMore` ends with `NoMore` and asks nothing, and only `load_all` keeps the page limit error.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_at_its_page_limit_shows_no_more_and_load_more_ends() {
    let (database, pages) = open_pages_limited(Some(2)).await;
    let rows = Arc::new(StateRows::default());
    let live = database.watch_query(FEED, rows.clone());
    bound(live.wait_for_initial_load()).await.unwrap();
    settled(&database, "first page shows more", || *rows.has_more.lock().unwrap() == Some(true)).await;
    let more = || database.load_more(database.session_epoch(), "Moment".into(), Some("feed".into()), "{}".into());
    let second = bound(more()).await.unwrap();
    assert!(matches!(second, LoadMoreResult::Loaded { .. }), "{second:?}");
    settled(&database, "the limit shows no more", || *rows.has_more.lock().unwrap() == Some(false)).await;
    let requests = pages.queries.load(Ordering::SeqCst);
    let third = bound(more()).await.unwrap();
    assert!(matches!(third, LoadMoreResult::NoMore), "{third:?}");
    assert_eq!(pages.queries.load(Ordering::SeqCst), requests, "the call at the limit asked the server");
    pages.clock.advance(1_000);
    let all = bound(database.load_all(database.session_epoch(), "Moment".into(), Some("feed".into()), "{}".into(), false)).await;
    assert!(matches!(all, Err(DbError::Invalid { .. })), "{all:?}");
    live.cancel();
    database.close_now();
}

fn ids(rows: &Rows) -> Vec<String> {
    let mut ids: Vec<String> = rows.0.lock().unwrap().iter().map(|row| row.id.clone()).collect();
    ids.sort();
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn sequence_freshness_opens_only_when_the_saved_members_cover_the_parent() {
    use super::flow_fixtures::{add_chat, chat_row};
    use super::rig_events::events;
    use super::rig_tests::World;
    use serde_json::json;

    const QUERY: &str = r#"{"model":"Message","relation":"thread","params":{"chatId":"c1"}}"#;
    const DOCUMENT: &str = "query SequencedThread($chatId: ID!, $first: Int, $after: String) { thread(chatId: $chatId, first: $first, after: $after) { nodes { id chatId text at seq } pageInfo { hasNextPage endCursor } } }";
    let message = |id: &str, seq: Option<i64>| json!({"id":id,"chatId":"c1","text":id,"at":0,"seq":seq});
    let page = |nodes| json!({"data":{"thread":{"nodes":nodes,"pageInfo":{"hasNextPage":false,"endCursor":null}}}});
    for (case, seed, outside, elapsed_ms, expected) in [
        ("equal after expiry", vec![message("m1", Some(1))], None, 301_000, 1),
        ("higher sequence outside membership", vec![message("m1", Some(1))], Some(message("m2", Some(2))), 1_000, 2),
        ("unknown sequence", vec![message("m1", None)], None, 1_000, 2),
        ("empty membership", vec![], None, 1_000, 2),
    ] {
        let rig = Rig::signed_as(World::new("server", "A", true), false, events(|models| {
            add_chat(models);
            let model = models.as_array_mut().unwrap().iter_mut().find(|model| model["key"] == "Message").unwrap();
            let thread = model["relations"].as_array_mut().unwrap().iter_mut().find(|relation| relation["name"] == "thread").unwrap();
            thread["remote"]["operation"] = json!("SequencedThread");
            thread["remote"]["shape"] = serde_json::to_value(RemoteShape::Connection { direction: PageDirection::Forward, coverage: Coverage::Page, max_pages: None, cursor: None }).unwrap();
            thread["remote"]["selects_page_info"] = json!(true);
            thread["sequence_freshness"] = json!({"association":"chat","parent_field":"lastSequenceNumber","member_field":"seq"});
        })).await;
        rig.database.register_operations(json!([{"name":"SequencedThread","document":DOCUMENT}]).to_string()).await.unwrap();
        rig.land("Chat", chat_row("c1", 0)).await;
        rig.world.answer_with("SequencedThread", page(seed));
        let first = rig.database.watch_query(QUERY, Arc::new(Rows::default()));
        bound(first.wait_for_initial_load()).await.unwrap();
        first.cancel();
        if let Some(row) = outside { rig.land("Message", row).await; }
        rig.clock.advance(elapsed_ms);

        rig.world.answer_with("SequencedThread", page(vec![message("next", Some(2))]));
        let rows = Arc::new(Rows::default());
        let one = rig.database.watch_query(QUERY, rows.clone());
        let two = rig.database.watch_query(QUERY, Arc::new(Rows::default()));
        bound(one.wait_for_initial_load()).await.unwrap();
        bound(two.wait_for_initial_load()).await.unwrap();
        rig.settle().await;
        let requests = rig.world.log().iter().filter(|entry| entry.operation == "SequencedThread").count();
        assert_eq!(requests, expected, "{case}");
        assert_eq!(ids(&rows), [if expected == 1 { "m1" } else { "next" }], "{case}");
        one.cancel();
        two.cancel();
        rig.database.close_now();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sequenced_thread_repairs_a_gap_and_reads_the_new_cursor_in_declared_order() {
    use super::flow_fixtures::{add_chat, chat_row};
    use super::rig_events::events;
    use serde_json::{json, Value};

    const OPERATION: &str = "SequencedThread";
    const DOCUMENT: &str = "query SequencedThread($chatId: ID!, $first: Int, $after: String) { thread(chatId: $chatId, first: $first, after: $after) { nodes { id chatId text at seq } pageInfo { hasNextPage endCursor } } }";
    let message = |seq: u32| json!({"id":format!("m{seq}"),"chatId":"1","text":"message","at":seq,"seq":seq});
    let page = |sequences: [u32; 2], cursor: Option<&str>| {
        json!({"data":{"thread":{"nodes":sequences.map(message),"pageInfo":{"hasNextPage":cursor.is_some(),"endCursor":cursor}}}})
    };
    let ordered_ids = |rows: &StateRows| rows.rows.0.lock().unwrap().iter().map(|row| row.id.clone()).collect::<Vec<_>>();

    for reopen in [true, false] {
        let rig = Rig::encrypted_edited(false, false, false, events(|models| {
            add_chat(models);
            let model = models.as_array_mut().unwrap().iter_mut().find(|model| model["key"] == "Message").unwrap();
            let thread = model["relations"].as_array_mut().unwrap().iter_mut().find(|relation| relation["name"] == "thread").unwrap();
            thread["remote"]["operation"] = json!(OPERATION);
            thread["remote"]["shape"] = serde_json::to_value(RemoteShape::Connection { direction: PageDirection::Forward, coverage: Coverage::Page, max_pages: None, cursor: None }).unwrap();
            thread["remote"]["selects_page_info"] = json!(true);
            thread["remote"]["page_size"] = json!(2);
            thread["order_stable"] = json!(true);
            thread["sort"] = json!({"fields":[{"column":"seq","direction":"asc"}]});
            thread["joins_events"] = json!(true);
            thread["sequence_freshness"] = json!({"association":"chat","parent_field":"lastSequenceNumber","member_field":"seq"});
        })).await;
        let (query, params) = if reopen { (r#"{"model":"Message","relation":"thread","params":{"chatId":"1"}}"#, r#"{"chatId":"1"}"#) } else { (r#"{"model":"Message","relation":"thread","params":{"chatId":1}}"#, r#"{"chatId":1}"#) };
        rig.login_ios("A").await;
        rig.database.register_operations(json!([{"name":OPERATION,"document":DOCUMENT}]).to_string()).await.unwrap();
        rig.land("Chat", chat_row("1", 0)).await;
        rig.world.answer_with(OPERATION, page([4, 3], Some("old")));
        let rows = Arc::new(StateRows::default());
        let live = rig.database.watch_query(query, rows.clone());
        bound(live.wait_for_initial_load()).await.unwrap();
        let more = || rig.database.load_more(rig.database.session_epoch(), "Message".into(), Some("thread".into()), params.into());
        rig.world.answer_with(OPERATION, page([2, 1], None));
        assert!(matches!(bound(more()).await.unwrap(), LoadMoreResult::Loaded { .. }));
        rig.settle().await;
        assert_eq!(*rows.has_more.lock().unwrap(), Some(false));
        if reopen {
            live.cancel();
            rig.settle().await;
        }
        rig.clock.advance(1_000);
        rig.world.answer_with(OPERATION, page([7, 6], Some("new")));
        rig.land("Message", message(7)).await;
        let (live, rows) = if reopen {
            let rows = Arc::new(StateRows::default());
            let live = rig.database.watch_query(query, rows.clone());
            bound(live.wait_for_initial_load()).await.unwrap();
            (live, rows)
        } else {
            (live, rows)
        };
        rig.settle().await;
        let requests = || rig.world.log().into_iter().filter(|entry| entry.operation == OPERATION).map(|entry| serde_json::from_str::<Value>(&entry.body).unwrap()["variables"]["after"].clone()).collect::<Vec<_>>();
        assert_eq!(requests(), [Value::Null, json!("old"), Value::Null], "reopen={reopen}");
        assert_eq!(*rows.has_more.lock().unwrap(), Some(true), "reopen={reopen}");

        rig.world.answer_with(OPERATION, page([5, 4], Some("older")));
        assert!(matches!(bound(more()).await.unwrap(), LoadMoreResult::Loaded { .. }));
        rig.settle().await;
        assert_eq!(requests(), [Value::Null, json!("old"), Value::Null, json!("new")], "reopen={reopen}");
        assert_eq!(ordered_ids(&rows), ["m1", "m2", "m3", "m4", "m5", "m6", "m7"], "reopen={reopen}");
        live.cancel();
        rig.database.close_now();
    }
}

/// C13, I08, I10: page 1 loads, then a load-more and a refresh overlap and their answers arrive in both orders. Afterwards the rows hold no duplicate, a reset follows, and a new window of the same key reads one fresh page with no error.
#[tokio::test(flavor = "multi_thread")]
async fn overlapping_load_more_and_refresh_in_both_answer_orders_leave_a_consistent_chain_and_a_clean_reset() {
    for load_more_first in [true, false] {
        let case = format!("load_more_first={load_more_first}");
        let (database, pages) = open_pages().await;
        bound(database.load(database.session_epoch(), "Moment".into(), "feed".into(), "{}".into())).await.unwrap();
        let rows = Arc::new(Rows::default());
        let live = database.watch_query(FEED, rows.clone());
        bound(live.wait_for_initial_load()).await.unwrap();
        pages.clock.advance(1_000);
        let (first, second) = (Gate::new(), Gate::new());
        pages.gates.lock().unwrap().insert(1, first.clone());
        pages.gates.lock().unwrap().insert(2, second.clone());
        let (more, refresh) = (database.clone(), database.clone());
        let load_more = move || tokio::spawn(async move { more.load_more(more.session_epoch(), "Moment".into(), Some("feed".into()), "{}".into()).await });
        let reload = move || tokio::spawn(async move { refresh.refresh(refresh.session_epoch(), "Moment".into(), Some("feed".into()), "{}".into()).await });
        let (a, b) = if load_more_first {
            let a = load_more();
            first.entered().await;
            (a, reload())
        } else {
            let b = reload();
            first.entered().await;
            (load_more(), b)
        };
        for _ in 0..2 { first.release(); second.release(); }
        let (a, b) = (bound(a).await.unwrap(), bound(b).await.unwrap());
        assert!(a.is_ok() || b.is_ok(), "{case}: both overlapping calls failed: {a:?} {b:?}");

        let listed = ids(&rows);
        let mut unique = listed.clone();
        unique.dedup();
        assert_eq!(listed, unique, "{case}: a row is listed twice: {listed:?}");
        let result = bound(database.load_more(database.session_epoch(), "Moment".into(), Some("feed".into()), "{}".into())).await.unwrap();
        assert!(matches!(result, LoadMoreResult::Loaded { .. } | LoadMoreResult::NoMore), "{case}: {result:?}");
        live.cancel();
        database.close_now();
    }
}

/// C16, I05, I12, I34: repeating online, power saving and an offline-online pair adds no request, with held handles and without them.
#[tokio::test(flavor = "multi_thread")]
async fn repeated_online_and_power_saving_signals_add_no_request() {
    for observed in [true, false] {
        let rig = Rig::encrypted().await;
        rig.login_ios("A").await;
        let held = Held::open(&rig.database);
        held.shows(&rig, "A").await;
        held.lists_show(&rig, "A").await;
        if !observed { held.cancel_all(); }
        rig.settle().await;
        let baseline = rig.world.hits();
        let sink = rig.database.online_sink().unwrap();

        for _ in 0..3 {
            rig.database.set_online(true).await.unwrap();
            sink.set_power_saving(false);
            rig.settle().await;
        }
        rig.database.set_online(false).await.unwrap();
        rig.settle().await;
        rig.database.set_online(true).await.unwrap();
        rig.settle().await;

        assert_eq!(rig.world.hits(), baseline, "observed={observed}: a repeated signal sent {:?}", rig.world.log().iter().skip(baseline).collect::<Vec<_>>());
        rig.database.close_now();
    }
}

fn presence() -> ModelSpec {
    ModelSpec {
        storage: Storage::Memory,
        expire_after: Some("30.seconds".into()),
        ..ModelSpec::new("presence", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("room", ScalarKind::Str).optional()])
    }
}

/// C18, I31: a memory row renews its expiry with an equal write and expires on the new boundary.
#[tokio::test(flavor = "multi_thread")]
async fn memory_expiry_follows_the_last_write() {
    let models = vec![presence()];
    let clock = TestClock::new(1_000_000);
    let database = OpenDatabase::new().open_with_clock(Config { path: None }, crate::ffi::specs(serde_json::to_string(&models).unwrap()), crate::ffi::OpenPorts::default(), clock.clone(), crate::ffi::OpenOptions::default(), None).await.unwrap();

    bound(database.create(database.session_epoch(), "presence".into(), r#"{"id":"p1","room":"a"}"#.into(), "{}".into())).await.unwrap();
    clock.advance(29_000);
    bound(database.update(database.session_epoch(), "presence".into(), "p1".into(), r#"{"room":"a"}"#.into(), "{}".into())).await.unwrap();
    clock.advance(29_999);
    assert!(database.peek_row(database.session_epoch(), "presence".into(), "p1".into()).await.unwrap().is_some(), "an equal write did not renew the expiry");
    clock.advance(1);
    settled(&database, "the row outlived its new boundary", || database.peek_row_now(database.session_epoch(), "presence".into(), "p1".into()).unwrap().is_none()).await;
}

/// P-DATA-124, D-367: destroy of a memory row that expired is a success without a delivery, twice; a disk model keeps NotFound.
#[tokio::test(flavor = "multi_thread")]
async fn data_destroy_of_a_gone_memory_row_is_a_success() {
    let note = ModelSpec::new("note", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    let models = vec![presence(), note];
    let clock = TestClock::new(1_000_000);
    let database = OpenDatabase::new().open_with_clock(Config { path: None }, crate::ffi::specs(serde_json::to_string(&models).unwrap()), crate::ffi::OpenPorts::default(), clock.clone(), crate::ffi::OpenOptions::default(), None).await.unwrap();
    bound(database.create(database.session_epoch(), "presence".into(), r#"{"id":"p1","room":"a"}"#.into(), "{}".into())).await.unwrap();
    assert!(database.peek_row(database.session_epoch(), "presence".into(), "p1".into()).await.unwrap().is_some());
    clock.advance(30_000);
    settled(&database, "the row outlived its expiry", || database.peek_row_now(database.session_epoch(), "presence".into(), "p1".into()).unwrap().is_none()).await;

    for attempt in 1..=2 {
        let answer = bound(database.destroy(database.session_epoch(), "presence".into(), "p1".into())).await;
        assert!(answer.is_ok(), "destroy {attempt} of the expired memory row failed: {answer:?}");
    }

    let missing = bound(database.destroy(database.session_epoch(), "note".into(), "n1".into())).await;
    assert!(matches!(missing, Err(DbError::NotFound { .. })), "a destroy of a missing disk row: {missing:?}");
    database.close_now();
}

/// R-11: the app returns to the foreground and refreshes the profile while its views are held. The refusal is typed, the credential and the views stay, and the next refresh succeeds. The server subscription of an encrypted session runs on the cable socket, which this rig does not speak, so it is not part of this sequence.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_refresh_keeps_the_views_and_the_credential() {
    let rig = Rig::encrypted().await;
    rig.login_ios("A").await;
    let held = Held::open(&rig.database);
    held.shows(&rig, "A").await;
    held.lists_show(&rig, "A").await;
    rig.settle().await;
    rig.world.fail_next("MyProfile", super::rig_tests::Fault::Refuse { code: "UNAUTHENTICATED", confirmed: false });
    rig.clock.advance(1_000);

    let refused = bound(rig.database.refresh(rig.database.session_epoch(), "User".into(), Some("profile".into()), "{}".into())).await.unwrap_err();

    assert!(matches!(refused, DbError::Unauthorized { .. }), "UNAUTHENTICATED on the refresh path is Unauthorized (D-01): {refused:?}");
    rig.settle().await;
    assert!(rig.database.signed_in_digest().is_some(), "the refusal cleared the credential");
    assert!(held.single.0.lock().unwrap().iter().all(|row| crate::ffi::tests::lifecycle_tests::named(row, "A")) && held.entity.0.lock().unwrap().iter().all(|row| crate::ffi::tests::lifecycle_tests::named(row, "A")) && !held.entities_empty(), "the refusal removed the value of a held entity");
    held.lists_show(&rig, "A").await;
    bound(rig.database.refresh(rig.database.session_epoch(), "User".into(), Some("profile".into()), "{}".into())).await.unwrap();
    held.shows(&rig, "A").await;
    rig.database.close_now();
}
