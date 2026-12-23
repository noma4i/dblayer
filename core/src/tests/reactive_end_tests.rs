use crate::ffi::{Cell, Config, EndCause, OpenDatabase, OpenOptions, OpenPorts, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadValue};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_stays_exhausted_after_releasing_its_cancelled_reader() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.sqlite").to_str().unwrap().to_owned();
        let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        let schema = serde_json::json!({"models": [model]}).to_string();
        let owner = OpenDatabase::new();
        let database = owner.open(Config { path: Some(path) }, schema, OpenOptions::default(), OpenPorts::default(), None).await.unwrap();
        let epoch = database.session_epoch();
        let created = database.create(epoch, "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.unwrap();
        let id = created.optimistic_value.unwrap().id;

        let query = QuerySpec { model: "Note".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
        let mut observed = Vec::new();
        for pull_before_release in [false, true] {
            let stream = database.subscribe_values(epoch, ReadRequest::List { query: query.clone() });
            let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
            let Some(ReadValue::Snapshot { rows, .. }) = stream.pull(reader).await else { panic!("the stream gave no complete initial value") };
            assert_eq!(rows.into_iter().map(|row| row.cells).collect::<Vec<_>>(), [[Cell::Text { value: "kept".into() }]]);

            stream.cancel().await;
            assert_eq!(stream.pull(reader).await, Some(ReadValue::Ended { cause: EndCause::Cancelled }));
            let before_release = if pull_before_release { Some(stream.pull(reader).await) } else { None };
            stream.release_reader(reader);
            observed.push((before_release, stream.pull(reader).await));
        }

        assert!(database.read_row(epoch, "Note".into(), id).await.unwrap().is_some());
        assert_eq!(observed, [(None, None), (Some(None), None)], "a consumed iterator produced another value");
        database.close_database().await.unwrap();
    }).await;
}
