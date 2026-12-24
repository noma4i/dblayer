use super::reactive_end_tests::{bounded, open_notes, Notes};
use crate::ffi::{ReadClaim, ReadRequest, ReadStream, ReadValue};
use crate::test_wait::within;
use std::sync::Arc;

type Reader = (Arc<ReadStream>, u64);

async fn ready_reader(notes: &Notes) -> Reader {
    let stream = notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::Changes);
    let ReadClaim::Claimed { reader } = stream.claim_reader().await else { panic!("the only reader was refused") };
    assert_eq!(bounded("setup: subscription", stream.pull(reader)).await, Ok(Some(ReadValue::Ready)), "setup: no subscription report");
    (stream, reader)
}

/// Names one delivery by the rows it carries, or by the interval it reports as lost.
async fn next_delivery((stream, reader): &Reader) -> String {
    match bounded("backlog pull", stream.pull(*reader)).await {
        Ok(Some(ReadValue::Changes { rows, .. })) => rows.iter().map(|row| format!("{} {}", row.model, row.id)).collect::<Vec<_>>().join(", "),
        Ok(Some(ReadValue::Lost { first, last })) => format!("lost {first}..={last}"),
        other => format!("{other:?}"),
    }
}

/// Commits one new row and requires the fast reader to receive exactly it before the next commit.
async fn commit(notes: &Notes, fast: &Reader, ordinal: usize) -> String {
    let text = serde_json::json!({"text": format!("event {ordinal}")}).to_string();
    let created = notes.database.create(notes.database.session_epoch(), "Note".into(), text, "{}".into()).await.unwrap();
    let event = format!("Note {}", created.optimistic_value.unwrap().id);
    assert_eq!(next_delivery(fast).await, event, "the fast reader lost or reordered event {ordinal}");
    event
}

/// The first position where the reader differs from the expectation, as (position, received, expected).
async fn divergence(reader: &Reader, expected: &[String]) -> Option<(usize, String, String)> {
    for (position, wanted) in expected.iter().enumerate() {
        let received = next_delivery(reader).await;
        if received != *wanted { return Some((position, received, wanted.clone())); }
    }
    None
}

#[tokio::test(flavor = "multi_thread")]
async fn change_stream_reports_the_exact_lost_interval_past_256_unread_events() {
    within(async {
        let notes = open_notes().await;
        let at_bound = ready_reader(&notes).await;
        let over_bound = ready_reader(&notes).await;
        let fast = ready_reader(&notes).await;

        let mut events = vec![commit(&notes, &fast, 1).await];
        // Joins the live source, so its first change is event 2. It pulls nothing until the source reaches 259.
        let joined = ready_reader(&notes).await;
        for ordinal in 2..=256 {
            events.push(commit(&notes, &fast, ordinal).await);
        }
        let unread_at_bound = divergence(&at_bound, &events).await;

        events.push(commit(&notes, &fast, 257).await);
        let after_bound = next_delivery(&at_bound).await;
        let mut retained = vec!["lost 1..=2".to_string()];
        retained.extend_from_slice(&events[2..]);
        let unread_over_bound = divergence(&over_bound, &retained).await;

        // A later event must come next: any surplus retained delivery would arrive in its place.
        events.push(commit(&notes, &fast, 258).await);
        let after_overflow = next_delivery(&over_bound).await;

        // Event 258 overflows the joined reader, and 259 overflows it again into the same interval.
        events.push(commit(&notes, &fast, 259).await);
        let mut survivors = vec!["lost 2..=4".to_string()];
        survivors.extend_from_slice(&events[4..]);
        let unread_joined = divergence(&joined, &survivors).await;
        let sentinel = commit(&notes, &fast, 260).await;
        let after_joined = next_delivery(&joined).await;
        notes.database.close_database().await.unwrap();

        assert_eq!(
            (unread_at_bound, after_bound, unread_over_bound, after_overflow, unread_joined, after_joined),
            (None, events[256].clone(), None, events[257].clone(), None, sentinel),
            "outcomes [256 unread fit, their reader continues with 257, 257 unread become Lost 1..=2 then events 3..=257, next delivery is 258, joined reader gets Lost 2..=4 then events 5..=259, next delivery is 260]"
        );
    }).await;
}
