use std::time::Duration;

use crate::runtime::RetryPolicy;

#[test]
fn a_policy_allows_the_sends_up_to_its_limit() {
    for (policy, limit) in [(RetryPolicy::Http, 40), (RetryPolicy::Outbox, 40), (RetryPolicy::Upload, 50), (RetryPolicy::QueryNetwork, 3), (RetryPolicy::QueryServer, 2)] {
        assert!(policy.allows(1), "{policy:?}: the first send");
        assert!(policy.allows(limit), "{policy:?}: the send {limit}");
        assert!(!policy.allows(limit + 1), "{policy:?}: the send {}", limit + 1);
    }
    for policy in [RetryPolicy::Cable, RetryPolicy::Bootstrap] {
        assert!(policy.allows(1_000_000), "{policy:?} waits for an event, not for a count");
    }
}

#[test]
fn the_wait_doubles_to_the_cap_and_jitter_only_shortens_it() {
    for (attempt, ceiling) in [(1u32, 1.0), (2, 2.0), (5, 16.0), (6, 30.0), (200, 30.0)] {
        for seed in 0..32 {
            let wait = RetryPolicy::Http.delay_seeded(attempt, seed).as_secs_f64();
            assert!(wait <= ceiling && wait >= ceiling * 0.8 - 1e-9, "attempt {attempt} seed {seed}: {wait}");
        }
    }
    let upload = |seed| RetryPolicy::Upload.delay_seeded(10, seed);
    assert!((0..32).all(|seed| upload(seed) <= Duration::from_secs(15) && upload(seed) >= Duration::from_millis(7_500)));

    // A wait depends on its seed and attempt only, not on the calls made before it.
    let outbox = |attempt, seed| RetryPolicy::Outbox.delay_seeded(attempt, seed);
    let steps = [(1u32, 1.0), (2, 2.0), (3, 4.0), (6, 30.0), (40, 30.0)];
    let alone = steps.map(|(attempt, _)| outbox(attempt, 7));
    let mut mixed: Vec<_> = steps.iter().rev().map(|&(attempt, _)| (outbox(attempt, 8), outbox(attempt, 7))).collect();
    mixed.reverse();
    for (((_, ceiling), wait), (other, again)) in steps.into_iter().zip(alone).zip(mixed) {
        assert_eq!(again, wait, "ceiling {ceiling}");
        assert_ne!(other, wait, "ceiling {ceiling}: the seed moves the wait");
        for seen in [wait, other] {
            assert!(seen.as_secs_f64() <= ceiling && seen.as_secs_f64() >= ceiling * 0.8 - 1e-9, "ceiling {ceiling}: {seen:?}");
        }
    }
}
