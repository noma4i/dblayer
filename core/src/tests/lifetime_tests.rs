use crate::ffi::{Config, DbError, OpenDatabase, OpenOptions, OpenPorts};
use crate::test_wait::within;

#[tokio::test(flavor = "multi_thread")]
async fn independent_openers_cannot_bypass_process_ownership() {
    within(async {
        let directory = tempfile::tempdir().unwrap();
        let open = |owner: std::sync::Arc<OpenDatabase>, name: &str| {
            let path = Some(directory.path().join(name).to_str().unwrap().to_owned());
            async move {
                owner.open(Config { path }, r#"{"models":[]}"#.into(), OpenOptions::default(), OpenPorts::default(), None).await
            }
        };
        let start = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let launch = |name: &'static str| {
            let owner = OpenDatabase::new();
            let ready = start.clone();
            let attempt = open(owner.clone(), name);
            tokio::spawn(async move {
                tokio::time::timeout(std::time::Duration::from_secs(2), ready.wait()).await.expect("second opener never reached the barrier");
                (owner, attempt.await)
            })
        };
        let (a, b) = tokio::join!(launch("first.sqlite"), launch("second.sqlite"));
        let (winner, original, other) = match (a.unwrap(), b.unwrap()) {
            ((winner, Ok(db)), (other, Err(DbError::Invalid { .. }))) |
            ((other, Err(DbError::Invalid { .. })), (winner, Ok(db))) => (winner, db, other),
            ((_, Ok(left)), (_, Ok(right))) => {
                left.close_database().await.unwrap();
                right.close_database().await.unwrap();
                panic!("two independent openers acquired the process slot");
            }
            ((_, left), (_, right)) => panic!("unexpected open results: {:?}, {:?}", left.err(), right.err()),
        };
        assert!(winner.opened().is_ok());
        assert!(other.opened().is_err());
        original.close_database().await.unwrap();
        let next = open(other.clone(), "next.sqlite").await.unwrap();
        original.close_database().await.unwrap();
        other.opened().unwrap().session_status().unwrap();
        next.session_status().unwrap();
        next.close_database().await.unwrap();
    }).await;
}
