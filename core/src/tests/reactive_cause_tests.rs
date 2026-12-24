use super::reactive_end_tests::{bounded, open_notes};
use crate::ffi::{EndCause, ReadClaim, ReadRequest, ReadStream, ReadValue};
use crate::test_wait::within;
use std::time::Duration;

/// The claim and two pulls of one reader, with the Invalid cause reduced to its kind.
async fn claim_and_drain(stream: &ReadStream) -> Result<(bool, Option<ReadValue>), String> {
    let claim = tokio::time::timeout(Duration::from_secs(1), stream.claim_reader()).await.map_err(|_| "claim timed out")?;
    let ReadClaim::Claimed { reader } = claim else { return Err(format!("not claimed: {claim:?}")) };
    let first = bounded("first terminal pull", stream.pull(reader)).await?;
    let second = bounded("second terminal pull", stream.pull(reader)).await?;
    match first {
        Some(ReadValue::Ended { cause: EndCause::Invalid { .. } }) => Ok((true, second)),
        other => Err(format!("first pull {other:?}, second pull {second:?}")),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn state_iterator_keeps_an_undeclared_event_model_invalid_after_cancel_and_close() {
    within(async {
        let notes = open_notes().await;
        let subscribe = || notes.database.subscribe_values(notes.database.session_epoch(), ReadRequest::Events { model: "Missing".into() });
        let cancelled = subscribe();
        let closed = subscribe();
        let live = claim_and_drain(&subscribe()).await;
        assert_eq!(live, Ok((true, None)), "setup: a live stream of an undeclared model must end as Invalid once");

        tokio::time::timeout(Duration::from_secs(1), cancelled.cancel()).await.expect("stream cancellation did not complete");
        notes.database.close_database().await.unwrap();
        let after_cancel = claim_and_drain(&cancelled).await;
        let after_close = claim_and_drain(&closed).await;

        assert_eq!(
            (after_cancel, after_close),
            (Ok((true, None)), Ok((true, None))),
            "outcomes [cancelled then closed, closed only] as (first pull is Invalid, second pull)"
        );
    }).await;
}
