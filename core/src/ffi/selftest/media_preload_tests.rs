use crate::ffi::tape::StreamDelivery;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use crate::ffi::{ByteProgress, Config, DbError, ReadPhase, OpenDatabase, OpenOptions, PutReply, ReadRequest, ReadState, ReadValue, FakeTransport, TransportRequest};
use crate::schema::{Coverage, FieldSpec, ModelSpec, PageDirection, RelationSpec, RemoteShape, RowRule, RowTest, VariableSource};
use crate::test_wait::within_secs;
use crate::value::ScalarKind;

#[derive(Default)]
struct MediaTransport {
    requests: Mutex<Vec<TransportRequest>>,
    preload: tokio::sync::Notify,
}

#[derive(Default)]
struct MediaSink {
    states: Mutex<Vec<ReadState>>,
    changed: tokio::sync::Notify,
}

impl crate::ffi::tape::Reader for MediaSink {
    fn delivered(&self, delivery: StreamDelivery) {
        if let ReadValue::Snapshot { state, .. } | ReadValue::Delta { state, .. } | ReadValue::State { state, .. } = delivery.value {
            self.states.lock().unwrap().push(state);
            self.changed.notify_one();
        }
    }
}

#[async_trait::async_trait]
impl FakeTransport for MediaTransport {
    async fn query(&self, request: TransportRequest) -> Result<String, DbError> {
        self.requests.lock().unwrap().push(request.clone());
        if request.operation_name == "PresenceOnline" {
            self.preload.notify_one();
            return Ok(json!({"data":{"presenceOnline":[]}}).to_string());
        }
        if request.operation_name != "ChatMedia" { return Err(DbError::Invalid { detail: format!("unexpected operation {}", request.operation_name) }); }
        let variables: Value = serde_json::from_str(&request.variables_json).unwrap();
        let chat = variables["chatId"].as_str().ok_or_else(|| DbError::Invalid { detail: "missing chatId".into() })?;
        let gifts = variables["includeGifts"] == true;
        let audio = variables["mediaKinds"][0] == "AUDIO";
        let (id, kind, media_kind) = if chat == "c2" { ("x1", "GIFT", Value::Null) } else if gifts { ("g1", "GIFT", Value::Null) } else if audio { ("a1", "TEXT", json!("AUDIO")) } else { ("v1", "TEXT", json!("IMAGE")) };
        let after = variables.get("after").and_then(Value::as_str);
        if chat == "c2" && after.is_some() { return Err(DbError::Network { detail: "down".into() }); }
        let edges = if after.is_some() { vec![] } else { vec![json!({"cursor":id,"node":{"__typename":"MediaMessage","id":id,"chatId":chat,"kind":kind,"mediaKind":media_kind,"sequenceNumber":1}})] };
        Ok(json!({"data":{"node":{"messages":{"edges":edges,"pageInfo":{"hasNextPage":after.is_none(),"endCursor":if after.is_none() { Some(id) } else { None }}}}}}).to_string())
    }
    async fn mutate(&self, _: TransportRequest) -> Result<String, DbError> { unreachable!() }
    async fn put(&self, _: String, _: HashMap<String, String>, _: crate::transport::PutFile, _: crate::transport::TransferIdentity, _: Arc<ByteProgress>) -> Result<PutReply, DbError> { unreachable!() }
}

fn models() -> String {
    let mut presence = ModelSpec::new("Presence", vec![FieldSpec::scalar("id", ScalarKind::Id)]);
    let mut online = RelationSpec::global("online");
    online.remote = Some(crate::schema_fixtures::remote("PresenceOnline", RemoteShape::List { coverage: Coverage::Complete }, "30.seconds"));
    online.preload = Some(Default::default());
    presence.relations.push(online);
    let mut media_kind = FieldSpec::scalar("mediaKind", ScalarKind::Str);
    media_kind.nullable = true;
    let mut media = ModelSpec::new("MediaMessage", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("chatId", ScalarKind::Id), FieldSpec::scalar("kind", ScalarKind::Str), media_kind, FieldSpec::scalar("sequenceNumber", ScalarKind::Int)]);
    media.indexes.push(vec!["chatId".into()]);
    for (name, field, value, kinds, gifts) in [("visual_media", "mediaKind", "IMAGE", Some(json!(["IMAGE", "VIDEO"])), false), ("audio_media", "mediaKind", "AUDIO", Some(json!(["AUDIO"])), false), ("gift_media", "kind", "GIFT", None, true)] {
        let mut relation = RelationSpec::new(name, &["chatId"]);
        let test = if name == "visual_media" { RowTest::In { values: vec![json!("IMAGE"), json!("VIDEO")] } } else { RowTest::Equals { value: json!(value) } };
        relation.row_rules.push(RowRule { field: field.into(), test });
        relation.joins_node = true;
        relation.joins_events = true;
        let mut remote = crate::schema_fixtures::remote("ChatMedia", RemoteShape::Connection { direction: PageDirection::Forward, coverage: Coverage::Page, max_pages: None, cursor: None }, "5.minutes");
        remote.root = Some("node.messages".into());
        remote.page_size = Some(30);
        remote.variables.insert("includeGifts".into(), VariableSource::Constant { value: json!(gifts) });
        if let Some(kinds) = kinds { remote.variables.insert("mediaKinds".into(), VariableSource::Constant { value: kinds }); }
        relation.remote = Some(remote);
        media.relations.push(relation);
    }
    serde_json::to_string(&vec![presence, media]).unwrap()
}



#[tokio::test(flavor = "multi_thread")]
async fn preloads_and_three_media_loads_finish_on_empty_pages() {
    let transport = Arc::new(MediaTransport::default());
    let operations = json!([
        {"name":"PresenceOnline","document":"query PresenceOnline { presenceOnline { id } }"},
        {"name":"ChatMedia","document":"query ChatMedia($chatId: ID!, $first: Int, $after: Cursor, $mediaKinds: [String!], $includeGifts: Boolean!) { node(id: $chatId) { ... on Chat { messages(first: $first, after: $after, mediaKinds: $mediaKinds, includeGifts: $includeGifts) { edges { cursor node { id chatId kind mediaKind sequenceNumber } } pageInfo { hasNextPage endCursor } } } } }"}
    ]);
    let operations = operations.as_array().unwrap().iter().map(|operation| crate::ffi::OperationDefinition { name: operation["name"].as_str().unwrap().into(), document: operation["document"].as_str().unwrap().into() }).collect();
    let options = OpenOptions { operations };
    let opener = OpenDatabase::new();
    let database = within_secs(20, opener.open(Config { path: None }, crate::ffi::specs(models()), options, crate::ffi::OpenPorts { partial_operations: true, transport: Some(transport.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }, None)).await.unwrap();
    database.set_online(true).await.unwrap();
    within_secs(20, transport.preload.notified()).await;
    let epoch = database.session_epoch();
    for (relation, id) in [("visual_media", "v1"), ("audio_media", "a1"), ("gift_media", "g1")] {
        within_secs(20, database.load_all(epoch, "MediaMessage".into(), Some(relation.into()), json!({"chatId":"c1"}).to_string(), false)).await.unwrap();
        let query = json!({"model":"MediaMessage","relation":relation,"params":{"chatId":"c1"}}).to_string();
        let rows = within_secs(20, database.read_query(epoch, crate::ffi::QuerySpec::json(query))).await.unwrap();
        assert_eq!(rows.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(), [id]);
        let sink = Arc::new(MediaSink::default());
        let request = json!({"model":"MediaMessage","relation":relation,"params":{"chatId":"c1"}}).to_string();
        let stream = database.subscribe_reading(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(request) }, sink.clone());
        within_secs(20, database.loaded(stream)).await.unwrap();
        within_secs(20, async {
            loop {
                let changed = sink.changed.notified();
                if sink.states.lock().unwrap().iter().any(|state| state.loaded.is_some()) { break; }
                changed.await;
            }
        }).await;
        database.cancel_stream(stream);
    }
    let requests = transport.requests.lock().unwrap().clone();
    let media: Vec<_> = requests.iter().filter(|request| request.operation_name == "ChatMedia").collect();
    assert_eq!(media.len(), 6);
    for (index, id) in ["v1", "a1", "g1"].iter().enumerate() {
        let first: Value = serde_json::from_str(&media[index * 2].variables_json).unwrap();
        let second: Value = serde_json::from_str(&media[index * 2 + 1].variables_json).unwrap();
        assert!(first.get("after").is_none());
        assert_eq!(second["after"], *id);
    }
    assert_eq!(requests.iter().filter(|request| request.operation_name == "PresenceOnline").count(), 1);
    let failure_query = json!({"model":"MediaMessage","relation":"gift_media","params":{"chatId":"c2"}}).to_string();
    let sink = Arc::new(MediaSink::default());
    let stream = database.subscribe_reading(epoch, ReadRequest::List { query: crate::ffi::QuerySpec::json(failure_query.clone()) }, sink.clone());
    within_secs(20, database.loaded(stream)).await.unwrap();
    let outcome = within_secs(20, database.load_all(epoch, "MediaMessage".into(), Some("gift_media".into()), json!({"chatId":"c2"}).to_string(), false)).await;
    assert!(matches!(outcome, Err(DbError::Network { .. })));
    within_secs(20, async {
        loop {
            let changed = sink.changed.notified();
            if sink.states.lock().unwrap().iter().any(|state| state.error.is_some()) { break; }
            changed.await;
        }
    }).await;
    let states = sink.states.lock().unwrap().clone();
    assert!(states.iter().any(|state| state.phase == ReadPhase::Loaded && state.error.is_some()));
    assert_eq!(within_secs(20, database.read_query(epoch, crate::ffi::QuerySpec::json(failure_query))).await.unwrap().iter().map(|row| row.id.as_str()).collect::<Vec<_>>(), ["x1"]);
    database.cancel_stream(stream);
    within_secs(20, database.close_database()).await.unwrap();
}

struct OnlineAtStart {
    saving: bool,
}

impl crate::ffi::PlatformObserver for OnlineAtStart {
    fn start(&self, sink: Arc<crate::ffi::OnlineSink>) {
        if self.saving {
            sink.set_power_saving(true);
        }
        sink.set_online(true);
    }
    fn stop(&self) {}
}

#[tokio::test(flavor = "multi_thread")]
async fn saving_at_open_allows_explicit_preloaded_read() {
    // Without saving the same fixture preloads, so no automatic request under saving is the deferral.
    for saving in [false, true] {
        let transport = Arc::new(MediaTransport::default());
        let asked = || transport.requests.lock().unwrap().iter().filter(|request| request.operation_name == "PresenceOnline").count();
        let operations = vec![crate::ffi::OperationDefinition { name: "PresenceOnline".into(), document: "query PresenceOnline { presenceOnline { id } }".into() }];
        let database = within_secs(20, OpenDatabase::new().open(Config { path: None }, crate::ffi::specs(models()), OpenOptions { operations }, crate::ffi::OpenPorts { partial_operations: true, transport: Some(transport.clone()), endpoint: Some(crate::ffi::FAKE_ENDPOINT.into()), ..Default::default() }, Some(Arc::new(OnlineAtStart { saving })))).await.unwrap();
        if saving {
            within_secs(20, crate::ffi::settled(&database)).await.unwrap();
            assert_eq!(asked(), 0, "no automatic request under saving");
            let load = database.begin_load(database.session_epoch(), "Presence".into(), Some("online".into()), "{}".into()).unwrap();
            within_secs(20, load.result()).await.unwrap();
            within_secs(20, crate::ffi::settled(&database)).await.unwrap();
        } else {
            within_secs(20, transport.preload.notified()).await;
        }
        within_secs(20, database.close_database()).await.unwrap();
        assert_eq!(asked(), 1, "requests through close with saving = {saving}");
    }
}
