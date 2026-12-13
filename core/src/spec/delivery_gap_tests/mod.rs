//! Owner-level tests of the `delivery` machine: the owner `Deliveries` on `DetScheduler`, every row of the table and every property.
//! A row test feeds an input to the owner through its address and asserts the effects it gave out.
//! The values a reader gets are the `Answer` effects of `Pull`. Names are the `Test` column.

use std::cell::RefCell;
use std::rc::Rc;

use super::delivery_words::{self as r, rows, Cause, Effect, Fetch, Input, Kind, Phase, Pulled, Val, Ws, insert, remove, Ed};
use crate::owners::contract::{Committed, Models, WindowPhase, WindowState};
use crate::owners::read::deliveries::{self as d, DeliveryEffect, DeliveryInput, DeliveryPeers, Deliveries, PullAnswer, StreamEffect};
use crate::owners::read::feed::Feed;
use crate::owners::read::windows::{WindowKey, Windows, WindowsInput};
use crate::spec::support::{as_owner, new_log, Captured, snapshot, take, Discard, Emitted, Ender, EnderState, Log, Silent, Sink, Source, SourceInput, SourceState, Spy, SpyState};
use crate::runtime::{explore, Address, Cause as Ended, DetScheduler, EpochStamp, Limits, Outcomes};
use crate::spec::support::committed_at;

mod delivery_changes_tests;
mod delivery_debt_tests;
mod delivery_operations_tests;
mod delivery_more_tests;
mod delivery_read_tests;
mod delivery_temp_tests;

const STREAM: d::StreamId = 1;
const EPOCH: u64 = 1;
const WINDOWS: usize = 0;
const FEED: usize = 1;

type Spied = Log<Emitted<DeliveryEffect, DeliveryInput>>;

fn peers() -> DeliveryPeers { DeliveryPeers { windows: Address::<Windows>::new(WINDOWS), feed: Address::<Feed>::new(FEED) } }

fn window() -> WindowKey { WindowKey { model: "Moment".into(), name: "list".into() } }

fn add_deliveries(det: &mut DetScheduler, log: &Spied, windows: &Log<WindowsInput>) -> Address<Spy<Deliveries>> {
    det.add::<Captured<Windows>>("windows", windows.clone(), Discard);
    det.add::<Sink<Feed>>("feed", new_log(), Discard);
    det.add::<Spy<Deliveries>>("deliveries", SpyState::new(d::DeliveriesState::new(EPOCH, peers()), log), Discard)
}

fn inner(det: &DetScheduler, address: Address<Spy<Deliveries>>) -> &d::DeliveriesState { &det.state(address).expect("the owner state").inner }

fn view(kind: Kind) -> d::View {
    let (kind, model) = match kind {
        Kind::List => (d::Kind::List, "Moment"),
        Kind::Count => (d::Kind::Count, "Moment"),
        Kind::Entity(fetch) => (d::Kind::Entity { fetch: match fetch { Fetch::Never => d::Fetch::Never, Fetch::Stale => d::Fetch::Stale, Fetch::Force => d::Fetch::Force, Fetch::IfMissing => d::Fetch::IfMissing } }, "Moment"),
        Kind::Events => (d::Kind::Events, "Chat"),
        Kind::Changes => return d::View { kind: d::Kind::Changes, model: String::new(), tables: Vec::new(), local: true, remote: false, live: false, scoped: Default::default(), reload: false, window: WindowKey { model: String::new(), name: String::new() }, subject: String::new(), node: None, wants: Vec::new(), deferred_rows: Vec::new(), query: None },
        Kind::Blob => (d::Kind::Blob, "Moment"),
    };
    d::View { kind, model: model.into(), tables: vec!["moments".into()], local: false, remote: true, live: false, scoped: Default::default(), reload: false, window: window(), subject: "t1".into(), node: None, wants: Vec::new(), deferred_rows: Vec::new(), query: None }
}

fn rows_of(rows: &[r::Row]) -> Vec<d::StreamRow> { rows.iter().map(|(id, stamp)| d::StreamRow::new(id, *stamp)).collect() }

fn window_state(state: &Ws) -> WindowState {
    let phase = match state.phase { Phase::Idle => WindowPhase::Idle, Phase::Loading => WindowPhase::Loading, Phase::Loaded => WindowPhase::Loaded, Phase::Failed => WindowPhase::Failed };
    WindowState { phase, error: state.error.then(|| crate::ffi::DbError::Storage { detail: "e".into() }), loaded: state.loaded, has_more: false, settled: false, total: None }
}

fn ws_of(state: &WindowState) -> Ws {
    let phase = match state.phase { WindowPhase::Idle => Phase::Idle, WindowPhase::Loading => Phase::Loading, WindowPhase::Loaded => Phase::Loaded, WindowPhase::Failed => Phase::Failed };
    Ws { phase, error: state.error.is_some(), loaded: state.loaded }
}

thread_local! {
    static MODES: std::cell::RefCell<Vec<d::ReadMode>> = const { std::cell::RefCell::new(Vec::new()) };
}

thread_local! {
    /// The `total` of each rows value the owner gave, in order.
    static TOTALS: std::cell::RefCell<Vec<Option<u64>>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn ed_of(edit: &d::Edit) -> Ed {
    match edit {
        d::Edit::Insert { index, row } => Ed::Insert { index: *index, id: row.id.clone() },
        d::Edit::Rewrite { index, row, .. } => Ed::Rewrite { index: *index, id: row.id.clone() },
        d::Edit::Remove { index, id } => Ed::Remove { index: *index, id: id.clone() },
        d::Edit::Move { from, to } => Ed::Move { from: *from, to: *to },
    }
}

fn val_of(value: &d::Value) -> Val {
    if let d::Value::Snapshot { state, .. } | d::Value::Count { state, .. } | d::Value::State { state, .. } | d::Value::Delta(d::Delta { state, .. }) = value {
        TOTALS.with(|totals| totals.borrow_mut().push(state.total));
    }
    let ids = |rows: &[d::StreamRow]| rows.iter().map(|row| row.id.clone()).collect::<Vec<_>>();
    match value {
        d::Value::Snapshot { revision, rows, state, .. } => Val::Snapshot { revision: *revision, rows: ids(rows), state: ws_of(state) },
        d::Value::Delta(delta) => Val::Delta { base: delta.base, revision: delta.revision, size: delta.size as usize, edits: delta.edits.iter().map(ed_of).collect(), state: ws_of(&delta.state) },
        d::Value::Count { revision, count, state } => Val::Count { revision: *revision, count: *count, state: ws_of(state) },
        d::Value::Operations { .. } => unreachable!("the reference models no queue stream"),
        d::Value::State { revision, state } => Val::State { revision: *revision, state: ws_of(state) },
        d::Value::Ready => Val::Ready,
        d::Value::Changes { revision, rows } => Val::Changes { revision: *revision, rows: rows.clone() },
        d::Value::Event { position, payload } => Val::Event { position: *position, payload: payload.clone() },
        d::Value::CableClose { .. } => unreachable!("the reference models no cable close stream"),
        d::Value::Lost { first, last } => Val::Lost { first: *first, last: *last },
        d::Value::Gap => Val::Gap,
        d::Value::Status { revision, blob } => Val::Status { revision: *revision, state: crate::store::operation::enum_text(&blob.status).unwrap_or_default() },
        d::Value::Ended(cause) => Val::Ended(match cause {
            d::EndCause::SessionEnded => Cause::SessionEnded,
            d::EndCause::Closed => Cause::Closed,
            d::EndCause::Cancelled => Cause::Cancelled,
            d::EndCause::Invalid { .. } => Cause::Invalid,
            d::EndCause::Discarded | d::EndCause::Internal { .. } => panic!("unexpected delivery cause"),
            d::EndCause::Storage { .. } => Cause::Storage,
        }),
    }
}

fn pulled_of(answer: &PullAnswer) -> Pulled {
    match answer {
        PullAnswer::Value(value) => Pulled::Value(val_of(value)),
        PullAnswer::Refused { .. } => Pulled::Value(Val::Ended(Cause::Invalid)),
        PullAnswer::Done => Pulled::Done,
        PullAnswer::Interrupted => Pulled::Interrupted,
    }
}

struct Twin {
    det: DetScheduler,
    addr: Address<Spy<Deliveries>>,
    log: Spied,
    /// The inputs the Windows peer received.
    windows: Log<WindowsInput>,
    answers: Outcomes<PullAnswer>,
    /// A `Pull` is parked until an `Answer` effect comes.
    parked: bool,
    /// The total the reads of this twin give with their rows.
    total: Option<u64>,
    pull: Option<crate::runtime::OutcomeId>,
}

impl Twin {
    fn new() -> Self {
        let mut det = DetScheduler::new(7);
        let log = new_log();
        let windows = new_log();
        let addr = add_deliveries(&mut det, &log, &windows);
        det.start_epoch(EPOCH);
        Self { det, addr, log, windows, answers: Outcomes::new(), parked: false, total: None, pull: None }
    }

    fn run(&mut self) { self.det.run_until_quiet(10_000).expect("the owner is quiet"); }

    fn post(&mut self, input: d::DeliveryInput) {
        self.det.post(self.addr, EpochStamp::Epoch(EPOCH), input);
        self.run();
    }

    fn call(&mut self, input: d::DeliveryInput) {
        self.det.post(self.addr, EpochStamp::Control, input);
        self.run();
    }

    fn state(&self) -> &d::DeliveriesState { inner(&self.det, self.addr) }

    fn read_id(&self) -> u64 { self.state().read_id(STREAM) }

    fn modelled(&self, entries: Vec<Emitted<DeliveryEffect, DeliveryInput>>) -> Vec<Effect> {
        let mut modelled = Vec::new();
        let load_sends = entries.iter().filter(|entry| matches!(entry, Emitted::Send { to: WINDOWS, payload, .. } if payload.is::<WindowsInput>(|input| matches!(input, WindowsInput::Load { .. } | WindowsInput::LoadNoWait { .. })))).count();
        let forces = snapshot(&self.windows).into_iter().filter_map(|input| match input { WindowsInput::Load { force, .. } | WindowsInput::LoadNoWait { force, .. } => Some(force), _ => None }).collect::<Vec<_>>();
        let mut forces = forces[forces.len() - load_sends..].to_vec().into_iter();
        for entry in entries {
            match entry {
                Emitted::Run(DeliveryEffect::Drained(_)) => modelled.push(Effect::Drained),
                Emitted::Run(DeliveryEffect::CancelAnswered { reply }) => modelled.push(Effect::Cancelled(reply)),
                Emitted::Run(DeliveryEffect::Stream { stream, effect }) => {
                    assert_eq!(stream, STREAM);
                    modelled.push(match effect {
                        StreamEffect::Read { revision, mode, .. } => {
                            MODES.with(|modes| modes.borrow_mut().push(mode));
                            Effect::Read(revision)
                        }
                        StreamEffect::Answer { answer, .. } => Effect::Answer(pulled_of(&answer)),
                        StreamEffect::CloseSink => Effect::CloseSink,
                        StreamEffect::Cancelled { reply } => Effect::Cancelled(reply),
                        StreamEffect::ReaderClaimed { .. } => unreachable!("the twin posts no ClaimReader"),
                        StreamEffect::StatusInterest { plus, .. } => Effect::StatusInterest(plus),
                    });
                }
                Emitted::Send { to: WINDOWS, payload, .. } if payload.is::<WindowsInput>(|input| matches!(input, WindowsInput::InterestPlus { .. })) => modelled.push(Effect::InterestPlus),
                Emitted::Send { to: WINDOWS, payload, .. } if payload.is::<WindowsInput>(|input| matches!(input, WindowsInput::InterestPassive { .. })) => modelled.push(Effect::InterestPassive),
                Emitted::Send { to: WINDOWS, payload, .. } if payload.is::<WindowsInput>(|input| matches!(input, WindowsInput::Load { .. } | WindowsInput::LoadNoWait { .. })) => modelled.push(Effect::Load { force: forces.next().expect("a Load for every send") }),
                Emitted::Send { to: WINDOWS, .. } => modelled.push(Effect::InterestMinus),
                Emitted::Run(DeliveryEffect::WantPlus { .. }) => modelled.push(Effect::WantPlus),
                Emitted::Run(DeliveryEffect::WantMinus { .. }) => modelled.push(Effect::WantMinus),
                _ => {}
            }
        }
        modelled
    }

    fn step(&mut self, input: Input) -> Vec<Effect> {
        take(&self.log);
        let stream = STREAM;
        match &input {
            Input::Open { kind, epoch_current } => {
                let epoch = if *epoch_current { EPOCH } else { EPOCH + 1 };
                self.det.post(self.addr, EpochStamp::Control, d::DeliveryInput::Open { stream, view: view(*kind), epoch, identity: true, valid: true, revision: 0, deferred: None });
                self.run();
            }
            Input::OpenNoSession => {
                self.det.post(self.addr, EpochStamp::Control, d::DeliveryInput::Open { stream, view: view(Kind::List), epoch: EPOCH, identity: false, valid: true, revision: 0, deferred: None });
                self.run();
            }
            Input::OpenInvalid => {
                self.det.post(self.addr, EpochStamp::Control, d::DeliveryInput::Open { stream, view: view(Kind::List), epoch: EPOCH, identity: true, valid: false, revision: 0, deferred: None });
                self.run();
            }
            Input::Committed { revision, touches } => {
                let table = if *touches { "moments" } else { "other" };
                self.post(d::DeliveryInput::Committed(Committed { tables: vec![table.into()], ..committed_at(0, *revision, &[]) }));
            }
            Input::Changed { revision, rows, reset } => {
                let tables = rows.iter().map(|(table, _)| table.clone()).collect();
                let changed = rows.iter().cloned().collect::<std::collections::BTreeSet<_>>();
                self.post(d::DeliveryInput::Committed(Committed { tables, rows: (!*reset).then_some(changed), models: if *reset { Models::All } else { Default::default() }, ..committed_at(0, *revision, &[]) }));
            }
            Input::ReadDone { revision, rows } => self.post(d::DeliveryInput::ReadDone { stream, read_id: self.read_id(), revision: *revision, position: 0, relevant: Some((*revision, 0)), touching: Vec::new(), data: d::ReadData::Rows { rows: rows_of(rows), replaced: Vec::new(), total: self.total } }),
            Input::ReadRelevant { revision, position, relevant, rows } => self.post(d::DeliveryInput::ReadDone { stream, read_id: self.read_id(), revision: *revision, position: *position, relevant: *relevant, touching: Vec::new(), data: d::ReadData::Rows { rows: rows_of(rows), replaced: Vec::new(), total: self.total } }),
            Input::ReadOverflow { revision } => self.post(d::DeliveryInput::ReadDone { stream, read_id: self.read_id(), revision: *revision, position: 0, relevant: Some((*revision, 0)), touching: Vec::new(), data: d::ReadData::Overflow }),
            Input::CountDone { revision, count } => self.post(d::DeliveryInput::ReadDone { stream, read_id: self.read_id(), revision: *revision, position: 0, relevant: Some((*revision, 0)), touching: Vec::new(), data: d::ReadData::Count(*count) }),
            Input::ReadStale { revision, rows } => self.post(d::DeliveryInput::ReadDone { stream, read_id: self.read_id() + 100, revision: *revision, position: 0, relevant: Some((*revision, 0)), touching: Vec::new(), data: d::ReadData::Rows { rows: rows_of(rows), replaced: Vec::new(), total: None } }),
            Input::ReadFailed { revision } => self.post(d::DeliveryInput::ReadFailed { stream, read_id: self.read_id(), revision: *revision, error: "e".into() }),
            Input::ReadFailedStale => self.post(d::DeliveryInput::ReadFailed { stream, read_id: self.read_id() + 100, revision: 2, error: "e".into() }),
            Input::WindowState(state) => self.post(d::DeliveryInput::WindowState { stream, state: window_state(state) }),
            Input::Joined { position } => self.post(d::DeliveryInput::Joined { stream, position: *position }),
            Input::ModelReady => self.post(d::DeliveryInput::ModelReady { stream }),
            Input::ModelEvent { position, payload } => self.post(d::DeliveryInput::ModelEvent { stream, position: *position, payload: payload.clone() }),
            Input::ModelLost { first, last } => self.post(d::DeliveryInput::ModelLost { stream, first: *first, last: *last }),
            Input::ModelGap => self.post(d::DeliveryInput::ModelGap { stream }),
            Input::Resync => self.call(d::DeliveryInput::Resync { stream }),
            Input::Transfer { state, revision } => self.post(d::DeliveryInput::TransferStatus { stream, revision: *revision, blob: blob_named(state, 0) }),
            Input::Pull => {
                let outcome = self.answers.register(EPOCH).id();
                if !self.parked { self.pull = Some(outcome); }
                self.call(d::DeliveryInput::Pull { stream, outcome, reader: 1 });
            }
            Input::PullCancelled { matched } => {
                let outcome = self.pull.filter(|_| *matched).unwrap_or_else(|| crate::runtime::OutcomeId::from_raw(u64::MAX));
                self.call(d::DeliveryInput::PullCancelled { stream, outcome });
            }
            Input::Cancel { reply } => self.call(d::DeliveryInput::Cancel { stream, reply: *reply }),
            Input::Release => self.call(d::DeliveryInput::Release { stream, reader: None }),
            Input::SinkClosed => self.call(d::DeliveryInput::SinkClosed { stream }),
            Input::EpochEnded { own } => {
                self.det.end_epoch(if *own { EPOCH } else { EPOCH + 1 }, Ended::SessionReset);
                self.run();
            }
            Input::EpochClosed => {
                self.det.end_epoch(EPOCH, Ended::Close);
                self.run();
            }
            Input::Closing => {
                self.det.close();
                self.run();
            }
        }
        let mut entries = take(&self.log);
        loop {
            let mut asked = Vec::new();
            entries.retain(|entry| match entry {
                Emitted::Run(DeliveryEffect::Stream { effect: StreamEffect::Read { read_id, view, .. }, .. }) if view.kind == d::Kind::Blob => { asked.push(*read_id); false }
                _ => true,
            });
            if asked.is_empty() { break; }
            for read_id in asked {
                self.post(d::DeliveryInput::ReadDone { stream, read_id, revision: 0, position: 0, relevant: Some((0, 0)), touching: Vec::new(), data: d::ReadData::Upload(None) });
            }
            entries.extend(take(&self.log));
        }
        let got = self.modelled(entries);
        let answered = got.iter().any(|effect| matches!(effect, Effect::Answer(_)));
        if answered { self.parked = false; } else if input == Input::Pull { self.parked = true; }
        got
    }

    fn read_all(&mut self) -> Vec<Val> {
        let mut values = Vec::new();
        for _ in 0..2_000 {
            if self.state().journal_len(STREAM) == 0 {
                break;
            }
            for effect in self.step(Input::Pull) {
                if let Effect::Answer(Pulled::Value(value)) = effect {
                    values.push(value);
                }
            }
        }
        assert_eq!(self.state().journal_len(STREAM), 0, "the journal is read");
        values
    }

    fn step_read(&mut self, input: Input) -> (Vec<Effect>, Vec<Val>) {
        let effects = self.step(input);
        (effects, self.read_all())
    }
}

fn ids(list: &[&str]) -> Vec<String> { list.iter().map(|id| id.to_string()).collect() }

fn snap(revision: i64, list: &[&str], state: Ws) -> Val { Val::Snapshot { revision, rows: ids(list), state } }

fn open_as(kind: Kind) -> Twin {
    let mut twin = Twin::new();
    twin.step(Input::Open { kind, epoch_current: true });
    if matches!(kind, Kind::List | Kind::Count | Kind::Entity(Fetch::Stale | Fetch::IfMissing | Fetch::Force)) { twin.step(Input::WindowState(Ws::idle())); }
    twin
}

fn open_rows() -> Twin { open_as(Kind::List) }

fn open_events() -> Twin {
    let mut twin = open_as(Kind::Events);
    twin.step(Input::Joined { position: 0 });
    twin.step(Input::ModelReady);
    twin.read_all();
    twin
}

fn live_rows() -> Twin {
    let mut twin = open_rows();
    twin.step(Input::WindowState(Ws::loaded_at(1)));
    twin.step(Input::ReadDone { revision: 1, rows: rows(&["r1"]) });
    twin.read_all();
    twin
}

/// The streams that read a window and the streams that ended without a `Release`, asked of the owner.
fn census_of(twin: &mut Twin) -> (usize, usize) {
    take(&twin.log);
    twin.call(d::DeliveryInput::Census { reply: 7 });
    take(&twin.log).into_iter().find_map(|entry| match entry {
        Emitted::Run(DeliveryEffect::Census { reply: 7, observed, retained }) => Some((observed, retained)),
        _ => None,
    }).expect("the owner answers the census")
}

#[test]
fn dlv_wait_subscription_census() {
    let mut twin = open_rows();
    assert_eq!(census_of(&mut twin), (1, 0), "an open stream of a window is observed");
    twin.step(Input::EpochEnded { own: true });
    assert_eq!(census_of(&mut twin), (0, 1), "an ended stream stays retained until its Release");
    twin.call(d::DeliveryInput::Release { stream: STREAM, reader: None });
    assert_eq!(census_of(&mut twin), (0, 0), "a released stream leaves the census");
}

fn commit(twin: &mut Twin, revision: i64, table: String, position: u64) {
    twin.post(d::DeliveryInput::Committed(Committed { tables: vec![table], position, ..committed_at(0, revision, &[]) }));
}

fn read_done(twin: &mut Twin, revision: i64, data: d::ReadData) {
    twin.post(d::DeliveryInput::ReadDone { stream: STREAM, read_id: twin.read_id(), revision, position: 0, relevant: Some((revision, 0)), touching: Vec::new(), data });
}

fn ended_by_epoch() -> Twin {
    let mut twin = live_rows();
    twin.step(Input::EpochEnded { own: true });
    twin
}

#[test]
fn dlv_open_effects() {
    for (kind, effects) in [
        (Kind::List, vec![Effect::Read(0), Effect::InterestPlus]),
        (Kind::Count, vec![Effect::Read(0), Effect::InterestPlus]),
        (Kind::Entity(Fetch::Never), vec![Effect::Read(0), Effect::InterestPassive]),
        (Kind::Entity(Fetch::Stale), vec![Effect::Read(0), Effect::InterestPlus]),
        (Kind::Entity(Fetch::Force), vec![Effect::Read(0), Effect::InterestPlus, Effect::Load { force: true }]),
        (Kind::Entity(Fetch::IfMissing), vec![Effect::Read(0), Effect::InterestPassive]),
        (Kind::Events, vec![Effect::WantPlus]),
        (Kind::Blob, vec![Effect::StatusInterest(true)]),
    ] {
        let mut twin = Twin::new();
        assert_eq!(twin.step(Input::Open { kind, epoch_current: true }), effects, "{kind:?}");
        assert!(twin.read_all().is_empty(), "{kind:?}: no value before the first read");
    }
}

fn blob_named(name: &str, progress: u64) -> d::BlobStatus {
    let status: crate::owners::write::upload::UploadStatus = serde_json::from_value(serde_json::json!(name)).expect("a status name");
    d::BlobStatus { status, progress, ..d::BlobStatus::of(&crate::owners::write::transfer::Shown::Gone) }
}

#[test]
fn dlv_opening_status() {
    let mut full = open_as(Kind::Blob);
    let blob = blob_named("uploading", 42);
    full.post(d::DeliveryInput::TransferStatus { stream: STREAM, revision: 11, blob });
    let read_id = full.read_id();
    let local_url = Some("file:///copy".to_string());
    full.post(d::DeliveryInput::ReadDone { stream: STREAM, read_id, revision: 11, position: 0, relevant: Some((11, 0)), touching: Vec::new(), data: d::ReadData::Upload(Some(crate::ffi::WireUpload { status: crate::ffi::WireUploadStatus::Uploading, stage: String::new(), sent_bytes: 0, total_bytes: 0, progress: 0.42, batch_progress: 0.42, wait_reason: None, attempts: 0, error: None, local_url: local_url.clone() })) });
    assert!(matches!(full.state().journal(STREAM).as_slice(), [d::Value::Status { revision: 11, blob }] if blob.local_url == local_url && blob.progress == 42));
    let mut blob = open_as(Kind::Blob);
    assert!(blob.step(Input::Transfer { state: "uploading".into(), revision: 11 }).is_empty());
    assert_eq!(blob.read_all(), [Val::Status { revision: 11, state: "uploading".into() }]);
}

#[test]
fn dlv_live_status() {
    let mut twin = open_as(Kind::Blob);
    twin.step(Input::Transfer { state: "uploading".into(), revision: 12 });
    twin.read_all();
    assert!(twin.step(Input::Transfer { state: "done".into(), revision: 13 }).is_empty());
    assert_eq!(twin.read_all(), [Val::Status { revision: 13, state: "done".into() }]);
    twin.step(Input::Transfer { state: "failed".into(), revision: 14 });
    twin.step(Input::Transfer { state: "sending".into(), revision: 15 });
    assert_eq!(twin.read_all(), [Val::Status { revision: 15, state: "sending".into() }], "an unread status gives way to the last one");
    assert!(twin.step(Input::Transfer { state: "sending".into(), revision: 16 }).is_empty(), "the same status gives nothing");
}

#[test]
fn dlv_open_stale() {
    let mut twin = Twin::new();
    assert!(twin.step(Input::Open { kind: Kind::List, epoch_current: false }).is_empty());
    assert_eq!(twin.read_all(), [Val::Ended(Cause::SessionEnded)]);
}

#[test]
fn dlv_opening_read_holds() {
    let mut twin = Twin::new();
    twin.step(Input::Open { kind: Kind::List, epoch_current: true });
    let (effects, values) = twin.step_read(Input::ReadDone { revision: 1, rows: rows(&["r1"]) });
    assert_eq!((effects, values), (Vec::new(), Vec::new()), "the read of a watched window waits for the first state of the window");
    let (effects, values) = twin.step_read(Input::WindowState(Ws::loaded_at(1)));
    assert!(effects.is_empty());
    assert_eq!(values, [snap(1, &["r1"], Ws::loaded_at(1))], "the first value holds the loaded phase");
}

#[test]
fn dlv_snapshot_total() {
    let mut list = open_rows();
    list.total = Some(53);
    list.step(Input::WindowState(Ws::loaded_at(1)));
    TOTALS.with(|totals| totals.borrow_mut().clear());
    list.step_read(Input::ReadDone { revision: 1, rows: rows(&["r1", "r2"]) });
    list.total = Some(54);
    list.step_read(Input::ReadDone { revision: 2, rows: rows(&["r1", "r2", "r3"]) });
    assert_eq!(TOTALS.with(|totals| totals.borrow().clone()), [Some(53), Some(54)], "a snapshot and a delta carry the total of the window read with their rows");
    let mut entity = open_as(Kind::Entity(Fetch::Never));
    entity.total = Some(7);
    entity.step(Input::WindowState(Ws::loaded_at(1)));
    TOTALS.with(|totals| totals.borrow_mut().clear());
    entity.step_read(Input::ReadDone { revision: 1, rows: rows(&["r1"]) });
    assert_eq!(TOTALS.with(|totals| totals.borrow().clone()), [None], "a row by id has no total");
}

#[test]
fn dlv_opening_read_done() {
    let mut twin = open_rows();
    twin.step(Input::WindowState(Ws::loaded_at(1)));
    let (effects, values) = twin.step_read(Input::ReadDone { revision: 1, rows: rows(&["r1"]) });
    assert!(effects.is_empty());
    assert_eq!(values, [snap(1, &["r1"], Ws::loaded_at(1))]);
    let mut count = open_as(Kind::Count);
    count.step(Input::WindowState(Ws::loaded_at(1)));
    let (_, values) = count.step_read(Input::CountDone { revision: 1, count: 3 });
    assert_eq!(values, [Val::Count { revision: 1, count: 3, state: Ws::loaded_at(1) }]);
}

#[test]
fn dlv_opening_read_done_if_missing() {
    let mut twin = open_as(Kind::Entity(Fetch::IfMissing));
    let (effects, values) = twin.step_read(Input::ReadDone { revision: 1, rows: Vec::new() });
    assert_eq!(effects, [Effect::Load { force: false }], "no row after the first read: ask the window once");
    assert_eq!(values, [snap(1, &[], Ws::idle())]);
    let mut present = open_as(Kind::Entity(Fetch::IfMissing));
    let (effects, _) = present.step_read(Input::ReadDone { revision: 1, rows: rows(&["r1"]) });
    assert!(effects.is_empty(), "a row is there: no load");
}

#[test]
fn dlv_opening_read_stale() {
    for kind in [Kind::List, Kind::Entity(Fetch::Stale)] {
        let mut twin = open_as(kind);
        let (effects, values) = twin.step_read(Input::ReadStale { revision: 1, rows: rows(&["rX"]) });
        assert!(effects.is_empty() && values.is_empty(), "a read of another read_id is dropped");
        let (_, values) = twin.step_read(Input::ReadDone { revision: 1, rows: rows(&["r1"]) });
        assert_eq!(values, [snap(1, &["r1"], Ws::idle())]);
    }
}

#[test]
fn dlv_opening_read_failed() {
    let mut twin = open_rows();
    let (_, values) = twin.step_read(Input::ReadFailed { revision: 1 });
    assert_eq!(values, [snap(1, &[], Ws { phase: Phase::Failed, error: true, loaded: None })], "a failed first read has no rows and Failed");
    let mut count = open_as(Kind::Count);
    let (_, values) = count.step_read(Input::ReadFailed { revision: 1 });
    assert_eq!(values, [Val::Count { revision: 1, count: 0, state: Ws { phase: Phase::Failed, error: true, loaded: None } }]);
}

#[test]
fn dlv_opening_committed() {
    let mut twin = open_rows();
    let (effects, values) = twin.step_read(Input::Committed { revision: 2, touches: true });
    assert_eq!(effects, [Effect::Read(2)]);
    assert!(values.is_empty());
    twin.step(Input::WindowState(Ws::loaded_at(3)));
    let (_, values) = twin.step_read(Input::ReadDone { revision: 3, rows: rows(&["r1", "r2"]) });
    assert_eq!(values, [snap(3, &["r1", "r2"], Ws::loaded_at(3))], "the first value shows the newer rows");
}

/// dlv_open_rows: a stream that reads no window (its relation is not remote) reads the rows and asks the window for nothing.
#[test]
fn dlv_open_rows_without_a_window_asks_for_nothing() {
    let mut twin = Twin::new();
    take(&twin.log);
    twin.call(d::DeliveryInput::Open { stream: STREAM, view: d::View { remote: false, ..view(Kind::List) }, epoch: EPOCH, identity: true, valid: true, revision: 0, deferred: None });
    assert_eq!(twin.modelled(take(&twin.log)), [Effect::Read(0)]);
}

/// dlv_open_live: a read stream of a model that takes server events wants the subscription of the Feed and gives it back when it ends.
#[test]
fn dlv_open_live() {
    let mut twin = Twin::new();
    take(&twin.log);
    twin.call(d::DeliveryInput::Open { stream: STREAM, view: d::View { live: true, ..view(Kind::List) }, epoch: EPOCH, identity: true, valid: true, revision: 0, deferred: None });
    assert!(twin.modelled(take(&twin.log)).contains(&Effect::WantPlus));
}

/// D-254: a reset commit of `All` models reads no row stream.
#[test]
fn dlv_committed_reset_reads_no_row_stream() {
    let mut twin = open_rows();
    take(&twin.log);
    twin.post(d::DeliveryInput::Committed(Committed { models: Models::All, ..committed_at(0, 2, &["other"]) }));
    assert_eq!(twin.modelled(take(&twin.log)), []);
}

#[test]
fn dlv_opening_window() {
    let mut twin = open_rows();
    let (effects, values) = twin.step_read(Input::WindowState(Ws::loaded_at(1)));
    assert!(effects.is_empty() && values.is_empty(), "the window state waits for the first read");
    twin.step(Input::WindowState(Ws::loaded_at(5)));
    let (_, values) = twin.step_read(Input::ReadDone { revision: 1, rows: rows(&["r1"]) });
    assert_eq!(values, [snap(1, &["r1"], Ws::idle())], "a state visible only after a newer revision is held back");
    twin.step(Input::Committed { revision: 5, touches: true });
    let (_, values) = twin.step_read(Input::ReadDone { revision: 5, rows: rows(&["r1", "r2"]) });
    assert_eq!(values, [Val::Delta { base: 1, revision: 5, size: 2, edits: vec![insert(1, "r2")], state: Ws::loaded_at(5) }]);
}

mod delivery_cells_tests;
mod delivery_properties_tests;
