use std::sync::Arc;

use super::numbered_peer::Peer;
use super::public_nodes_tests::signed_ports;
use super::signed_nodes_peer::{SignedPeer, Vault};
use crate::ffi::{Cell, Config, ConfigCode, DbError, OpenDatabase, OpenOptions, SessionStanding, TestClock, WireRow};
use crate::schema::{FieldSpec, ModelSpec, Partition, Storage};
use crate::test_wait::within;
use crate::value::ScalarKind;

/// V835: each lifetime of a populated signed `account` file has its own `OpenDatabase`, dropped after a normal close.
/// A fresh opener refuses an explicit `device` declaration with identical fields, so the decision cannot rest on the
/// opener that saw `account`. V818 and V833 keep that one opener. The control reopens its own populated `device` file.
/// Not covered: state shared by the whole process, process restart, released data, stored bytes, a second refusal.
#[tokio::test(flavor = "multi_thread")]
async fn independent_opener_refuses_an_unmapped_account_to_device_declaration() {
    let (source_keys, control_keys) = (Peer::new(), Peer::new());
    within(async {
        let schema = |partition: Partition| {
            let mut model = ModelSpec::new("Note", vec![FieldSpec::scalar("id", ScalarKind::Id), FieldSpec::scalar("text", ScalarKind::Str)]);
            model.storage = Storage::Local;
            model.partition = Some(partition);
            serde_json::json!({"models": [model]}).to_string()
        };
        let directory = tempfile::tempdir().unwrap();
        let stand = |(peer, server_key, pin): (Peer, String, String)| (Arc::new(SignedPeer::new(peer)), server_key, pin, Arc::new(Vault::default()));
        let (source_stand, control_stand, clock) = (stand(source_keys), stand(control_keys), TestClock::new(1_000));
        // The caller owns the only opener of this lifetime and drops it with the database.
        let open = |name: &str, partition: Partition, (http, server_key, pin, vault): &(Arc<SignedPeer>, String, String, Arc<Vault>)| {
            let config = Config { path: Some(directory.path().join(name).to_str().unwrap().to_owned()) };
            let ports = signed_ports(http.clone(), server_key.clone(), pin.clone(), vault.clone());
            let (owner, clock, declared) = (OpenDatabase::new(), clock.clone(), schema(partition));
            async move {
                let opened = owner.open_with_clock(config, declared, ports, clock, OpenOptions::default(), None).await;
                (owner, opened)
            }
        };
        let stored = |row: Option<WireRow>| row.map(|row| (row.id, row.revision, row.cells));
        let populate = async |name: &str, partition: Partition, stand: &(Arc<SignedPeer>, String, String, Arc<Vault>)| {
            let (_owner, opened) = open(name, partition, stand).await;
            let source = opened.expect("setup: signed open refused");
            source.set_online(true).await.expect("setup: online switch refused");
            source.session_call("signIn".into(), serde_json::json!({"value":"account"}).to_string()).await.expect("setup: login refused");
            let status = source.session_status().expect("setup: status refused");
            assert!(status.phase == SessionStanding::Active && status.identity.is_some(), "setup: {name}: the login gave no verified access");
            let written = source.create(source.session_epoch(), "Note".into(), r#"{"text":"held"}"#.into(), "{}".into()).await.expect("setup: local row refused");
            let id = written.optimistic_value.expect("setup: create returned no row").id;
            let kept = stored(source.read_row(source.session_epoch(), "Note".into(), id.clone()).await.expect("setup: local read refused"));
            assert!(matches!(&kept, Some((found, _, cells)) if *found == id && cells == &[Cell::Text { value: "held".into() }]), "setup: {name}: stored identity or cells");
            source.close_database().await.expect("setup: source close refused");
            (id, kept, status.identity)
        };
        let source = populate("source.sqlite", Partition::Account, &source_stand).await;
        let control = populate("device.sqlite", Partition::Device, &control_stand).await;
        let unchanged = async |name: &str, partition: Partition, stand: &(Arc<SignedPeer>, String, String, Arc<Vault>), (id, kept, identity): &(String, Option<(String, i64, Vec<Cell>)>, Option<u64>)| -> Option<String> {
            let (_owner, opened) = open(name, partition, stand).await;
            let restored = match opened {
                Ok(database) => database,
                Err(error) => return Some(format!("{name}: signed reopen refused: {error:?}")),
            };
            let offline = restored.set_online(false).await.err();
            let session = matches!(restored.session_status(), Ok(status) if status.phase == SessionStanding::Active && status.identity == *identity);
            let seen = restored.read_row(restored.session_epoch(), "Note".into(), id.clone()).await;
            let row = matches!(seen.map(stored), Ok(ref row) if row == kept);
            let closed = restored.close_database().await.err();
            (!session || !row || offline.is_some() || closed.is_some()).then(|| format!("{name}: session kept: {session}; row kept: {row}; offline: {offline:?}; close: {closed:?}"))
        };
        if let Some(failure) = unchanged("source.sqlite", Partition::Account, &source_stand, &source).await { panic!("setup: {failure}"); }
        if let Some(failure) = unchanged("device.sqlite", Partition::Device, &control_stand, &control).await { panic!("control: {failure}"); }
        let mut failures = Vec::new();
        {
            let (_owner, opened) = open("source.sqlite", Partition::Device, &source_stand).await;
            match opened {
                Err(DbError::Config { code: ConfigCode::InvalidFormat, .. }) => {}
                Err(error) => failures.push(format!("target: expected Config(InvalidFormat), got {error:?}")),
                Ok(wrong) => {
                    let closed = wrong.close_database().await.err();
                    failures.push(format!("target: accepted the widening; close: {closed:?}"));
                }
            }
        }
        failures.extend(unchanged("source.sqlite", Partition::Account, &source_stand, &source).await);
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }).await;
}
