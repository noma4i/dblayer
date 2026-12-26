use super::reactive_end_tests::{advance, after_wakes, bounded, contents, open_notes, poll_with, Wakes};
use crate::ffi::{Cell, Config, Database, EndCause, OpenDatabase, OpenOptions, OpenPorts, QueryOrder, QuerySpec, ReadClaim, ReadRequest, ReadStream, ReadValue};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::{ScalarKind, SortDirection};
use std::sync::Arc;
use std::task::{Poll, Waker};

async fn claim_within(stream: &ReadStream) -> Result<ReadClaim, &'static str> {
    tokio::time::timeout(std::time::Duration::from_secs(1), stream.claim_reader()).await.map_err(|_| "claim timed out")
}

async fn first_rows<E: std::fmt::Debug>(stream: &ReadStream, claim: Result<ReadClaim, E>) -> Result<Vec<(String, Vec<Cell>)>, String> {
    let Ok(ReadClaim::Claimed { reader }) = claim else { return Err(format!("not claimed: {claim:?}")) };
    match bounded("first wait", stream.pull(reader)).await? {
        Some(ReadValue::Snapshot { rows, .. }) => Ok(contents(&rows)),
        other => Err(format!("no complete first value: {other:?}")),
    }
}

fn refused_as_invalid(claim: &Result<ReadClaim, &'static str>) -> bool {
    matches!(claim, Ok(ReadClaim::Ended { cause: EndCause::Invalid { .. } }))
}

#[tokio::test(flavor = "multi_thread")]
async fn database_value_clone_serves_a_root_subscription_after_the_caller_drops_the_opening_objects() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.sqlite").to_str().unwrap().to_owned();
        let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
        model.storage = Storage::Local;
        model.partition = Some(Partition::Device);
        let schema = serde_json::json!({"models": [model]}).to_string();
        // Everything the caller got from opening ends with this block; only the value clone and the row id leave it.
        let (value, id) = {
            let opener = OpenDatabase::new();
            let opened = opener.open(Config { path: Some(path) }, schema, OpenOptions::default(), OpenPorts::default(), None).await.unwrap();
            let created = opened.create(opened.session_epoch(), "Note".into(), r#"{"text":"kept"}"#.into(), "{}".into()).await.unwrap();
            let id = created.optimistic_value.unwrap().id;
            let value = Database::clone(&opened);
            opened.update(opened.session_epoch(), "Note".into(), id.clone(), r#"{"text":"written after cloning"}"#.into(), "{}".into()).await.unwrap();
            (value, id)
        };
        let row = |text: &str| vec![(id.clone(), vec![Cell::Text { value: text.into() }])];

        let read = value.read_row(value.session_epoch(), "Note".into(), id.clone());
        let stored = tokio::time::timeout(std::time::Duration::from_secs(1), read).await.expect("the read through the database value did not complete").unwrap();
        assert_eq!(stored.map(|row| contents(&[row])), Some(row("written after cloning")), "setup: the database value does not see the write made after cloning");

        let query = QuerySpec { model: "Note".into(), relation: None, params_json: "{}".into(), conditions: Vec::new(), order: vec![QueryOrder { field: "id".into(), direction: SortDirection::Asc }], limit: None, offset: None, refresh_on_connect: false };
        let stream = value.subscribe_values(value.session_epoch(), ReadRequest::List { query });
        let claim = claim_within(&stream).await;
        let Ok(ReadClaim::Claimed { reader }) = claim else { panic!("the root subscription of the database value was not claimed: {claim:?}") };
        let initial = bounded("initial pull", stream.pull(reader)).await;
        let Ok(Some(ReadValue::Snapshot { revision, rows, .. })) = initial else { panic!("no complete initial value: {initial:?}") };
        assert_eq!(contents(&rows), row("written after cloning"), "the first value of the root subscription is not the stored row");

        let mut wait = Box::pin(stream.pull(reader));
        let wakes = Arc::new(Wakes::default());
        let first_poll = poll_with(wait.as_mut(), &Waker::from(wakes.clone()));
        assert!(first_poll.is_pending(), "setup: a wait with no change available completed: {first_poll:?}");

        let edit = value.update(value.session_epoch(), "Note".into(), id.clone(), r#"{"text":"edited"}"#.into(), "{}".into());
        tokio::time::timeout(std::time::Duration::from_secs(1), edit).await.expect("the edit through the database value did not complete").unwrap();
        let next = after_wakes(wait, wakes, first_poll).await;
        let delivered = advance(&next, revision, &rows).map(|(_, rows)| contents(&rows));
        assert_eq!(delivered, Some(row("edited")), "the pending pull did not deliver the edit on a newer revision than {revision}: {next:?}");
        value.close_database().await.unwrap();
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_outlives_the_ordered_handle_that_subscribed_it() {
    within(async {
        let notes = open_notes().await;
        let ordered = notes.database.in_order();
        let stream = ordered.subscribe_values(ordered.session_epoch(), ReadRequest::List { query: notes.query.clone() });
        drop(ordered);

        let claim = claim_within(&stream).await;
        let Ok(ReadClaim::Claimed { reader }) = claim else { panic!("claim after the ordered handle was dropped: {claim:?}") };
        let initial = bounded("initial pull", stream.pull(reader)).await;
        let Ok(Some(ReadValue::Snapshot { revision, rows, .. })) = initial else { panic!("no complete initial value: {initial:?}") };
        assert_eq!(contents(&rows), [(notes.id.clone(), vec![Cell::Text { value: "kept".into() }])]);

        let mut wait = Box::pin(stream.pull(reader));
        let wakes = Arc::new(Wakes::default());
        let first_poll = poll_with(wait.as_mut(), &Waker::from(wakes.clone()));
        assert!(first_poll.is_pending(), "setup: a wait with no change available completed: {first_poll:?}");

        let edit = notes.database.update(notes.database.session_epoch(), "Note".into(), notes.id.clone(), r#"{"text":"edited"}"#.into(), "{}".into());
        tokio::time::timeout(std::time::Duration::from_secs(1), edit).await.expect("the edit through the retained database did not complete").unwrap();
        let next = after_wakes(wait, wakes, first_poll).await;
        let delivered = advance(&next, revision, &rows).map(|(_, rows)| contents(&rows));
        assert_eq!(delivered, Some(vec![(notes.id.clone(), vec![Cell::Text { value: "edited".into() }])]), "the pending pull did not deliver the edit on a newer revision than {revision}: {next:?}");
        notes.database.close_database().await.unwrap();
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_subscription_does_not_hold_back_a_later_ordered_call_while_its_handle_is_retained() {
    within(async {
        let notes = open_notes().await;
        let first = notes.database.in_order();
        let stream = first.subscribe_values(first.session_epoch(), ReadRequest::List { query: notes.query.clone() });
        let later = notes.database.in_order();
        let mut edit = Box::pin(later.update(later.session_epoch(), "Note".into(), notes.id.clone(), r#"{"text":"edited"}"#.into(), "{}".into()));
        match tokio::time::timeout(std::time::Duration::from_secs(1), &mut edit).await {
            Ok(answer) => { answer.expect("the later ordered update was refused"); }
            Err(_) => {
                drop(first);
                let released = tokio::time::timeout(std::time::Duration::from_secs(1), edit).await.map(|answer| answer.map(|_| ()));
                panic!("the later ordered update stayed pending for 1 s while the first ordered handle was retained; the same update after dropping that handle (a timeout here is inconclusive): {released:?}");
            }
        }

        let edited = vec![(notes.id.clone(), vec![Cell::Text { value: "edited".into() }])];
        let read = notes.database.read_row(notes.database.session_epoch(), "Note".into(), notes.id.clone());
        let stored = tokio::time::timeout(std::time::Duration::from_secs(1), read).await.expect("the independent read did not complete").unwrap();
        assert_eq!(stored.map(|row| contents(&[row])), Some(edited.clone()), "the later ordered edit is absent from an independent read");

        let claim = claim_within(&stream).await;
        let Ok(ReadClaim::Claimed { reader }) = claim else { panic!("first claim after the later edit: {claim:?}") };
        let initial = bounded("initial pull", stream.pull(reader)).await;
        let Ok(Some(ReadValue::Snapshot { revision, rows, .. })) = initial else { panic!("no complete initial value: {initial:?}") };
        let kept = vec![(notes.id.clone(), vec![Cell::Text { value: "kept".into() }])];
        assert!(contents(&rows) == kept || contents(&rows) == edited, "the first value is neither version of the row: {rows:?}");
        if contents(&rows) != edited {
            let next = tokio::time::timeout(std::time::Duration::from_secs(1), stream.pull(reader)).await.map_err(|_| "pull timed out");
            let delivered = advance(&next, revision, &rows).map(|(_, rows)| contents(&rows));
            assert_eq!(delivered, Some(edited), "the later ordered edit did not reach the stream after revision {revision}: {next:?}");
        }
        notes.database.close_database().await.unwrap();
        drop(first);
    }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_keeps_an_acquisition_for_its_first_claimant_until_abandoned() {
    within(async {
        let notes = open_notes().await;
        let kept = vec![(notes.id.clone(), vec![Cell::Text { value: "kept".into() }])];
        let subscribe = || notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::List { query: notes.query.clone() });

        let contested = subscribe();
        let mut first = Box::pin(contested.claim_reader());
        let wakes = Arc::new(Wakes::default());
        let first_poll = poll_with(first.as_mut(), &Waker::from(wakes.clone()));
        let first_path = if first_poll.is_pending() { "Pending, left unpolled" } else { "Ready at once" };
        let second = claim_within(&contested).await;
        let third = claim_within(&contested).await;
        let first_claim = after_wakes(first, wakes, first_poll).await;
        let first_value = first_rows(&contested, first_claim).await;

        let reclaimed = subscribe();
        let mut abandoned = Box::pin(reclaimed.claim_reader());
        let abandoned_wakes = Arc::new(Wakes::default());
        let (abandoned_path, next_claim) = match poll_with(abandoned.as_mut(), &Waker::from(abandoned_wakes.clone())) {
            Poll::Pending => {
                tokio::time::timeout(std::time::Duration::from_secs(1), abandoned_wakes.0.notified()).await.expect("the pending acquisition got no wake within 1 s");
                drop(abandoned);
                ("Pending, woken, dropped", claim_within(&reclaimed).await)
            }
            Poll::Ready(claim) => ("Ready at once, kept", Ok(claim)),
        };
        let next_value = first_rows(&reclaimed, next_claim).await;

        let ended = subscribe();
        let mut early = Box::pin(ended.claim_reader());
        let early_wakes = Arc::new(Wakes::default());
        let (ended_path, held) = match poll_with(early.as_mut(), &Waker::from(early_wakes.clone())) {
            Poll::Pending => {
                // Read the wake without yielding: an await here would give the claim time to finish before the drop.
                let woken = poll_with(std::pin::pin!(early_wakes.0.notified()), Waker::noop()).is_ready();
                drop(early);
                (if woken { "Pending, wake observed before drop" } else { "Pending, no wake observed before drop" }, None)
            }
            Poll::Ready(claim) => ("Ready at once, token kept", Some(claim)),
        };
        tokio::time::timeout(std::time::Duration::from_secs(1), ended.cancel()).await.expect("stream cancellation did not complete");
        notes.database.close_database().await.unwrap();
        let rightful = match held {
            Some(claim) => Ok(claim),
            None => claim_within(&ended).await,
        };
        let terminal = match rightful {
            Ok(ReadClaim::Claimed { reader }) => Ok((bounded("first terminal pull", ended.pull(reader)).await, bounded("second terminal pull", ended.pull(reader)).await)),
            other => Err(format!("not claimed: {other:?}")),
        };

        let paths = format!("contested first claim {first_path}; woken abandonment {abandoned_path}; abandonment before cancel and close {ended_path}");
        println!("V735 paths: {paths}");
        for (scenario, path, proof) in [("contested", first_path, "Pending, left unpolled"), ("woken abandonment", abandoned_path, "Pending, woken, dropped"), ("abandonment before close", ended_path, "Pending, no wake observed before drop")] {
            if path != proof { println!("V735 INCONCLUSIVE {scenario}: no Pending evidence, path was {path}"); }
        }

        let cancelled_once = Ok((Ok(Some(ReadValue::Ended { cause: EndCause::Cancelled })), Ok(None)));
        assert_eq!(
            (refused_as_invalid(&second), refused_as_invalid(&third), first_value, next_value, terminal),
            (true, true, Ok(kept.clone()), Ok(kept), cancelled_once),
            "outcomes [second claim is Invalid, third claim is Invalid, first claimant value, value after the woken abandonment, two terminal pulls after cancel and close]; second claim {second:?}; third claim {third:?}; paths: {paths}"
        );
    }).await;
}
