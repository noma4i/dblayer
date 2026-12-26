use std::sync::Arc;

use super::numbered_peer::Peer;
use super::public_nodes_tests::signed_ports;
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{Cell, Config, ConfigCode, Database, DbError, OpenDatabase, OpenOptions, SessionStanding, TestClock, WireRow};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::ScalarKind;

/// V833: a nullable addition does not admit an unmapped `account` to `device` widening of a populated signed local file,
/// on two consecutive opens. The unchanged signed source then keeps its identity, row ID, revision and cells. The target
/// declaration works on a clean file with its own signed session. V702 covers the addition without a scope change.
/// Not covered: targets without ports, nullable addition at `account` scope, subject, another account, hidden storage.
#[tokio::test(flavor = "multi_thread")]
async fn unmapped_account_widening_with_a_nullable_field_is_refused_on_each_retry() {
    let (source_keys, clean_keys) = (Peer::new(), Peer::new());
    within(async {
        let schema = |partition: Partition, added: bool| {
            let mut fields = vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)];
            if added { fields.push(FieldSpec::scalar("subtitle", ScalarKind::Str).nullable()); }
            let mut model = ModelSpec::new("Note", fields);
            model.storage = Storage::Local;
            model.partition = Some(partition);
            serde_json::json!({"models": [model]}).to_string()
        };
        let directory = tempfile::tempdir().unwrap();
        let stand = |(peer, server_key, pin): (Peer, String, String)| (Arc::new(SignedPeer::new(peer)), server_key, pin, Arc::new(Vault::default()));
        let (source_stand, clean_stand) = (stand(source_keys), stand(clean_keys));
        let clock = TestClock::new(1_000);
        let (owner, clean_owner) = (OpenDatabase::new(), OpenDatabase::new());
        let open = |name: &str, declared: String| {
            let (opener, (http, server_key, pin, vault)) = if name == "clean.sqlite" { (&clean_owner, &clean_stand) } else { (&owner, &source_stand) };
            let ports = signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
            let config = Config { path: Some(directory.path().join(name).to_str().unwrap().to_owned()) };
            opener.open_with_clock(config, declared, ports, clock.clone(), OpenOptions::default(), None)
        };
        let stored = |row: Option<WireRow>| row.map(|row| (row.id, row.revision, row.cells));
        let signed_in = async |database: &Arc<Database>| {
            database.set_online(true).await.expect("setup: online switch refused");
            database.session_call("signIn".into(), serde_json::json!({"value":"account"}).to_string()).await.expect("setup: login refused");
            let status = database.session_status().expect("setup: status refused");
            assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: the login gave no verified access");
            status.identity
        };
        let source = open("source.sqlite", schema(Partition::Account, false)).await.expect("setup: signed open refused");
        let original = signed_in(&source).await;
        let written = source.create(source.session_epoch(), "Note".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: local row refused");
        let id = written.optimistic_value.expect("setup: create returned no row").id;
        let kept = stored(source.read_row(source.session_epoch(), "Note".into(), id.clone()).await.expect("setup: local read refused"));
        assert!(matches!(&kept, Some((found, _, cells)) if *found == id && cells == &[Cell::Text { value: "held".into() }]), "setup: stored identity or cells");
        source.close_database().await.expect("setup: source close refused");
        let unchanged = async |stage: &str| -> Option<String> {
            let restored = match open("source.sqlite", schema(Partition::Account, false)).await {
                Ok(database) => database,
                Err(error) => return Some(format!("{stage}: signed source refused: {error:?}")),
            };
            let offline = restored.set_online(false).await.err();
            let session = matches!(restored.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity == original);
            let seen = restored.read_row(restored.session_epoch(), "Note".into(), id.clone()).await;
            let row = matches!(seen.map(stored), Ok(ref row) if *row == kept);
            let closed = restored.close_database().await.err();
            (!session || !row || offline.is_some() || closed.is_some()).then(|| format!("{stage}: session kept: {session}; row kept: {row}; offline: {offline:?}; close: {closed:?}"))
        };
        if let Some(failure) = unchanged("unchanged reopen").await { panic!("setup: {failure}"); }
        let clean = open("clean.sqlite", schema(Partition::Device, true)).await.expect("control: clean target refused");
        let clean_identity = signed_in(&clean).await;
        let added = clean.create(clean.session_epoch(), "Note".into(), r#"{"text":"fresh","subtitle":"new"}"#.into(), "{}".into()).await.expect("control: clean create refused");
        clean.close_database().await.expect("control: close refused");
        let clean = open("clean.sqlite", schema(Partition::Device, true)).await.expect("control: clean target reopen refused");
        clean.set_online(false).await.expect("control: offline switch refused");
        assert!(matches!(clean.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity == clean_identity), "control: the session did not return");
        let fresh = clean.read_row(clean.session_epoch(), "Note".into(), added.optimistic_value.expect("control: create returned no row").id).await.expect("control: clean read refused");
        clean.close_database().await.expect("control: reopen close refused");
        assert_eq!(fresh.expect("control: clean row lost").cells, [Cell::Text { value: "fresh".into() }, Cell::Text { value: "new".into() }]);
        let mut failures = Vec::new();
        for attempt in 1..=2 {
            let outcome = match open("source.sqlite", schema(Partition::Device, true)).await {
                Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => None,
                Err(error) => Some(format!("expected Config(InvalidFormat), got {error:?}")),
                Ok(wrong) => {
                    let offline = wrong.set_online(false).await.err();
                    let seen = wrong.read_row(wrong.session_epoch(), "Note".into(), id.clone()).await.map(stored);
                    let closed = wrong.close_database().await.err();
                    Some(format!("accepted the widening; row: {seen:?}; offline: {offline:?}; close: {closed:?}"))
                }
            };
            failures.extend(outcome.map(|what| format!("target open {attempt}: {what}")));
        }
        failures.extend(unchanged("recovery").await);
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}
