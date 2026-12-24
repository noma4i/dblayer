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
                (owner, name, attempt.await)
            })
        };
        let (a, b) = tokio::join!(launch("first.sqlite"), launch("second.sqlite"));
        let (winner, original, other, lost) = match (a.unwrap(), b.unwrap()) {
            ((winner, _, Ok(db)), (other, lost, Err(DbError::Invalid { .. }))) |
            ((other, lost, Err(DbError::Invalid { .. })), (winner, _, Ok(db))) => (winner, db, other, lost),
            ((_, _, Ok(left)), (_, _, Ok(right))) => {
                left.close_database().await.unwrap();
                right.close_database().await.unwrap();
                panic!("two independent openers acquired the process slot");
            }
            ((_, _, left), (_, _, right)) => panic!("unexpected open results: {:?}, {:?}", left.err(), right.err()),
        };
        assert!(winner.opened().is_ok());
        assert!(matches!(other.opened(), Err(DbError::NotOpen { .. })));
        assert!(!directory.path().join(lost).exists(), "the refused open created its database file");
        let third = OpenDatabase::new();
        let refused = async |name: &'static str| {
            match open(third.clone(), name).await {
                Err(DbError::Invalid { .. }) => {}
                Err(error) => panic!("unexpected refusal of a third opener: {error:?}"),
                Ok(intruder) => {
                    intruder.close_database().await.unwrap();
                    panic!("a third opener acquired the held process slot at {name}");
                }
            }
            assert!(matches!(third.opened(), Err(DbError::NotOpen { .. })));
            assert!(!directory.path().join(name).exists(), "the refused open created {name}");
        };
        refused("while-winner.sqlite").await;
        winner.opened().unwrap().session_status().unwrap();
        original.close_database().await.unwrap();
        let next = open(other.clone(), lost).await.expect("the losing opener cannot reuse its path after release");
        original.close_database().await.unwrap();
        refused("while-successor.sqlite").await;
        other.opened().unwrap().session_status().unwrap();
        next.session_status().unwrap();
        next.close_database().await.unwrap();
    }).await;
}
