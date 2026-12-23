use crate::ffi::{Cell, Config, Database, EndCause, OpenDatabase, OpenOptions, OpenPorts, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadStream, ReadValue, RowEdit, WireRow};
use crate::schema::{FieldSpec, ModelSpec, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};
use std::sync::Arc;

struct Notes {
    _directory: tempfile::TempDir,
    _owner: Arc<OpenDatabase>,
    database: Arc<Database>,
    id: String,
    query: QuerySpec,
}

async fn open_notes() -> Notes {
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
    Notes { _directory: directory, _owner: owner, database, id, query }
}

async fn issue_reader(notes: &Notes) -> (Arc<ReadStream>, u64) {
    let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
    let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
    let Some(ReadValue::Snapshot { rows, .. }) = stream.pull(reader).await else { panic!("the stream gave no complete initial value") };
    assert_eq!(rows.into_iter().map(|row| row.cells).collect::<Vec<_>>(), [[Cell::Text { value: "kept".into() }]]);
    (stream, reader)
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_stays_exhausted_after_releasing_its_cancelled_reader() {
    within(async {
        let notes = open_notes().await;
        let mut observed = Vec::new();
        for pull_before_release in [false, true] {
            let (stream, reader) = issue_reader(&notes).await;

            stream.cancel().await;
            assert_eq!(stream.pull(reader).await, Some(ReadValue::Ended { cause: EndCause::Cancelled }));
            let before_release = if pull_before_release { Some(stream.pull(reader).await) } else { None };
            stream.release_reader(reader);
            observed.push((before_release, stream.pull(reader).await));
        }

        assert!(notes.database.read_row(notes.database.session_epoch(), "Note".into(), notes.id.clone()).await.unwrap().is_some());
        assert_eq!(observed, [(None, None), (Some(None), None)], "a consumed iterator produced another value");
        notes.database.close_database().await.unwrap();
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_refuses_a_foreign_reader_after_its_database_closed() {
    within(async {
        let notes = open_notes().await;
        let (first, first_reader) = issue_reader(&notes).await;
        let (second, second_reader) = issue_reader(&notes).await;

        let foreign_live = first.pull(second_reader).await;
        notes.database.close_database().await.unwrap();
        let foreign_pending = first.pull(second_reader).await;
        let first_own = (first.pull(first_reader).await, first.pull(first_reader).await);
        let second_own = (second.pull(second_reader).await, second.pull(second_reader).await);
        let foreign_exhausted = first.pull(second_reader).await;
        let after_refusal = (first.pull(first_reader).await, second.pull(second_reader).await);

        let refused_as_invalid = matches!(foreign_live, Some(ReadValue::Ended { cause: EndCause::Invalid { .. } }));
        let closed_once = (Some(ReadValue::Ended { cause: EndCause::Closed }), None);
        assert_eq!(
            (refused_as_invalid, foreign_pending, first_own, second_own, foreign_exhausted, after_refusal),
            (true, foreign_live.clone(), closed_once.clone(), closed_once, foreign_live, (None, None)),
            "outcomes [live refusal is Invalid, foreign after close, first own twice, second own twice, foreign after exhaustion, both after it]"
        );
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_delivers_the_first_terminal_cause_after_both_cancel_and_release() {
    within(async {
        let notes = open_notes().await;
        let mut observed = Vec::new();
        for reverse_pulls in [false, true] {
            let cancel_first = issue_reader(&notes).await;
            let release_first = issue_reader(&notes).await;

            cancel_first.0.cancel().await;
            cancel_first.0.release_reader(cancel_first.1);

            release_first.0.release_reader(release_first.1);
            release_first.0.cancel().await;

            let mut readers = [&cancel_first, &release_first];
            if reverse_pulls { readers.reverse(); }
            let mut pulls = Vec::new();
            for (stream, reader) in readers {
                pulls.push((stream.pull(*reader).await, stream.pull(*reader).await));
            }
            if reverse_pulls { pulls.reverse(); }
            observed.push(pulls);
        }

        assert!(notes.database.read_row(notes.database.session_epoch(), "Note".into(), notes.id.clone()).await.unwrap().is_some());
        let by_reader = vec![
            (Some(ReadValue::Ended { cause: EndCause::Cancelled }), None),
            (Some(ReadValue::Ended { cause: EndCause::Closed }), None),
        ];
        assert_eq!(
            observed,
            [by_reader.clone(), by_reader],
            "each reader must get its first terminal decision once: pairs [pulls in termination order, pulls reversed], readers [cancel then release, release then cancel]"
        );
        notes.database.close_database().await.unwrap();
    }).await;
}

fn contents(rows: &[WireRow]) -> Vec<(String, Vec<Cell>)> {
    rows.iter().map(|row| (row.id.clone(), row.cells.clone())).collect()
}

fn apply(mut held: Vec<WireRow>, edits: &[RowEdit]) -> Option<Vec<WireRow>> {
    if edits.len() > 256 {
        return None;
    }
    for edit in edits {
        match edit.clone() {
            RowEdit::Insert { index, row } if index as usize <= held.len() && held.iter().all(|other| other.id != row.id) => held.insert(index as usize, row),
            RowEdit::Rewrite { index, row, temporary: None } if held.get(index as usize)?.id == row.id => held[index as usize] = row,
            RowEdit::Remove { index, id } if held.get(index as usize)?.id == id => {
                held.remove(index as usize);
            }
            RowEdit::Move { from, to } if (from as usize) < held.len() && (to as usize) < held.len() => {
                let row = held.remove(from as usize);
                held.insert(to as usize, row);
            }
            _ => return None,
        }
    }
    Some(held)
}

#[tokio::test(flavor = "multi_thread")]
async fn device_reader_keeps_delivering_local_rows_after_a_session_reset() {
    within(async {
        let notes = open_notes().await;
        let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });
        let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
        let Some(ReadValue::Snapshot { revision: first, rows: held, .. }) = stream.pull(reader).await else { panic!("the stream gave no complete initial value") };
        let kept = (notes.id.clone(), vec![Cell::Text { value: "kept".into() }]);
        assert_eq!(contents(&held), [kept.clone()]);

        notes.database.session_reset().await.unwrap();
        let after_reset = notes.database.read_query(notes.database.session_epoch(), notes.query.clone()).await.map(|rows| contents(&rows));

        let added_id = notes.database.create(notes.database.session_epoch(), "Note".into(), r#"{"text":"added"}"#.into(), "{}".into()).await.unwrap().optimistic_value.unwrap().id;
        assert_ne!(added_id, notes.id);
        let after_insert = notes.database.read_query(notes.database.session_epoch(), notes.query.clone()).await.map(|rows| contents(&rows));

        let delivery = stream.pull(reader).await;
        let delivered = match &delivery {
            Some(ReadValue::Snapshot { revision, rows, .. }) if *revision > first => Some(contents(rows)),
            Some(ReadValue::Delta { base, revision, edits, .. }) if *base == first && *revision > first => apply(held, edits).map(|rows| contents(&rows)),
            _ => None,
        };
        notes.database.close_database().await.unwrap();

        let mut expected = vec![kept.clone(), (added_id, vec![Cell::Text { value: "added".into() }])];
        expected.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(
            (after_reset, after_insert, delivered),
            (Ok(vec![kept]), Ok(expected.clone()), Some(expected)),
            "outcomes [query after reset, query after insert, list of the first delivery to the original reader]; initial revision {first}, first delivery {delivery:?}"
        );
    }).await;
}
