//! Owner `Network`: the only source of `online`, `foreground_seq` and `saving`.

use super::contract::{Drained, ReplyId};
use super::lifecycle::Peer;
use crate::ffi::NetworkKind;
use crate::runtime::{Cause, Effect, Effects, Epoch, StateOwner, Time};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetworkMode {
    Open { online: Option<bool>, online_seq: u64, foreground_seq: u64, foreground: bool, saving: bool },
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetworkEffect {
    /// `Online(value, online_seq)` to every owner: the physical path and the ordinary access moved together.
    Broadcast { online: bool, online_seq: u64, cable: Option<bool> },
    /// `Online(value)` to Transfer only: the physical path moved alone; Session and Outbox hear `Session`.
    Physical { online: bool },
    /// 1 reading to Session and Outbox when the physical path and the ordinary access differ before or after it. A bounce of the path is `(false, false)` first.
    Session { physical: bool, ordinary: bool },
    /// The first reading to Session or Outbox for `epoch` when the physical path and the ordinary access differ.
    PairSnapshot { owner: Peer, epoch: Epoch, physical: bool, ordinary: bool },
    /// `Online(value, online_seq)` to every owner except Transfer, Session and Outbox: ordinary eligibility moved alone.
    Ordinary { online: bool, online_seq: u64, cable: Option<bool> },
    /// `Online(cable, online_seq)` to Feed after a change of `foreground`.
    Cable { cable: bool, online_seq: u64 },
    /// `Online(online, online_seq, epoch)` and, for Windows only, `PowerSaving(saving, epoch)`.
    Snapshot { owner: Peer, epoch: Epoch, online: bool, online_seq: u64, saving: Option<bool> },
    /// `Foreground(seq)` to Rounds, Session and Windows, with the `online_seq` of the return.
    Foreground { seq: u64, online_seq: u64 },
    /// `PowerSaving(value)` to Windows only.
    PowerSaving(bool),
    /// D-492: every network port of the database makes its next request use a new connection. It runs before the owners hear `Online(true)`.
    RotateConnections,
    Drained(Drained),
    /// The answer to `set_online`, `foreground`, `background`, `set_power_saving`.
    Reply { id: ReplyId, closed: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetworkInput {
    SetOnline { online: bool, stamp: u64, reply: ReplyId },
    /// D-491: the path of the phone from the observer of the platform. The stamp rule (D-355) is the one of `SetOnline`.
    SetPath { online: bool, network: u64, kind: NetworkKind, stamp: u64, reply: ReplyId },
    /// `SetPath` with the ordinary access of the platform for that path: 1 input, 1 stamp. Ordinary owners hear `online && access`, Transfer and Session hear `online`.
    SetAccessPath { online: bool, access: bool, network: u64, kind: NetworkKind, stamp: u64, reply: ReplyId },
    Foreground { reply: ReplyId },
    Background { reply: ReplyId },
    PowerSaving { saving: bool, reply: ReplyId },
    SnapshotRequest { owner: Peer, epoch: Epoch },
    Closing,
    Idle,
}

pub struct NetworkState {
    mode: NetworkMode,
    online_stamp: u64,
    /// D-491: `(network, kind)` of the last applied path, `None` until the first path.
    route: Option<(u64, NetworkKind)>,
    /// The physical path of the last applied input; `mode` keeps the ordinary eligibility. Read only after `mode.online` is set.
    physical: bool,
    pending_snapshots: Vec<(Peer, Epoch)>,
}

impl Default for NetworkState {
    fn default() -> Self { Self::new() }
}

impl NetworkState {
    /// `online = None` until the first `SetOnline`, `saving = false` until the first input.
    pub fn new() -> Self { Self { mode: NetworkMode::Open { online: None, online_seq: 0, foreground_seq: 0, foreground: true, saving: false }, online_stamp: 0, route: None, physical: false, pending_snapshots: Vec::new() } }

    pub fn mode(&self) -> NetworkMode { self.mode }
}

fn snapshot(owner: Peer, epoch: Epoch, physical: bool, ordinary: bool, online_seq: u64, saving: bool, foreground: bool) -> NetworkEffect {
    if matches!(owner, Peer::Session | Peer::Outbox) && physical != ordinary { return NetworkEffect::PairSnapshot { owner, epoch, physical, ordinary }; }
    let online = if matches!(owner, Peer::Transfer | Peer::Session) { physical } else { ordinary && (foreground || owner != Peer::Feed) };
    NetworkEffect::Snapshot { owner, epoch, online, online_seq, saving: matches!(owner, Peer::Windows).then_some(saving) }
}

/// What one reading does to one value: a new value, the default network changing under a value that stays online, or nothing.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Move {
    Same,
    Change(bool),
    Bounce,
}

fn moved(before: Option<bool>, after: bool, route_changed: bool) -> Move {
    if before != Some(after) { Move::Change(after) } else if after && route_changed { Move::Bounce } else { Move::Same }
}

/// D-491: one reading of the phone, the physical path and the ordinary access in 1 step. Each owner hears its own value: a new value is 1 `Online`, a bounce is `Online(false)` and `Online(true)` in 1 step, so each owner runs its own offline and online rows one after the other. Fresh connections run before the owners hear an ordinary `Online(true)`; a stable restriction rotates nothing.
fn reading(state: &mut NetworkState, physical: bool, access: bool, route: Option<(u64, NetworkKind)>, id: ReplyId) -> Vec<NetworkEffect> {
    let NetworkMode::Open { online, online_seq, foreground_seq, foreground, saving } = state.mode else { return Vec::new() };
    let ordinary = physical && access;
    let route_changed = route.is_some_and(|route| state.route.replace(route).is_some_and(|before| before != route));
    let physical_move = moved(online.map(|_| state.physical), physical, route_changed);
    let ordinary_move = moved(online, ordinary, route_changed);
    let rotates = matches!(ordinary_move, Move::Change(true) | Move::Bounce);
    let online_seq = online_seq + u64::from(rotates);
    state.mode = NetworkMode::Open { online: Some(ordinary), online_seq, foreground_seq, foreground, saving };
    state.physical = physical;
    let cable_before = online.map(|before| before && foreground);
    let ordinary_effects = |make: fn(bool, u64, Option<bool>) -> NetworkEffect| match ordinary_move {
        Move::Same => Vec::new(),
        Move::Change(value) => vec![make(value, online_seq, Some(value && foreground).filter(|cable| Some(*cable) != cable_before))],
        Move::Bounce => vec![make(false, online_seq - 1, foreground.then_some(false)), make(true, online_seq, foreground.then_some(true))],
    };
    let mut effects = vec![NetworkEffect::Reply { id, closed: false }];
    if rotates { effects.push(NetworkEffect::RotateConnections); }
    if physical_move == ordinary_move {
        effects.extend(ordinary_effects(|online, online_seq, cable| NetworkEffect::Broadcast { online, online_seq, cable }));
    } else {
        match physical_move {
            Move::Same => {}
            Move::Change(online) => effects.push(NetworkEffect::Physical { online }),
            Move::Bounce => effects.extend([NetworkEffect::Physical { online: false }, NetworkEffect::Physical { online: true }]),
        }
        effects.extend(ordinary_effects(|online, online_seq, cable| NetworkEffect::Ordinary { online, online_seq, cable }));
        if physical_move == Move::Bounce { effects.push(NetworkEffect::Session { physical: false, ordinary: false }); }
        effects.push(NetworkEffect::Session { physical, ordinary });
    }
    effects.extend(std::mem::take(&mut state.pending_snapshots).into_iter().map(|(owner, epoch)| snapshot(owner, epoch, physical, ordinary, online_seq, saving, foreground)));
    effects
}

pub struct Network;

impl StateOwner for Network {
    const EPOCHED: bool = false;

    type State = NetworkState;
    type Input = NetworkInput;
    type Effect = NetworkEffect;

    fn step(state: &mut NetworkState, input: NetworkInput, _now: Time) -> Effects<Self> {
        let run = |effects: Vec<NetworkEffect>| effects.into_iter().map(Effect::Run).collect();
        let reply = |id| NetworkEffect::Reply { id, closed: false };
        match (state.mode, input) {
            (NetworkMode::Open { .. }, NetworkInput::SetOnline { stamp, reply: id, .. } | NetworkInput::SetPath { stamp, reply: id, .. } | NetworkInput::SetAccessPath { stamp, reply: id, .. }) if stamp <= state.online_stamp => run(vec![reply(id)]),
            (NetworkMode::Open { .. }, NetworkInput::SetOnline { online, stamp, reply: id }) => {
                state.online_stamp = stamp;
                run(reading(state, online, true, None, id))
            }
            (NetworkMode::Open { .. }, NetworkInput::SetPath { online, network, kind, stamp, reply: id }) => {
                state.online_stamp = stamp;
                run(reading(state, online, true, Some((network, kind)), id))
            }
            (NetworkMode::Open { .. }, NetworkInput::SetAccessPath { online, access, network, kind, stamp, reply: id }) => {
                state.online_stamp = stamp;
                run(reading(state, online, access, Some((network, kind)), id))
            }
            (NetworkMode::Open { foreground: true, .. }, NetworkInput::Foreground { reply: id }) => run(vec![reply(id)]),
            (NetworkMode::Open { online, online_seq, foreground_seq, foreground, saving }, NetworkInput::Foreground { reply: id }) => {
                let reopens = !foreground && online == Some(true);
                let online_seq = online_seq + u64::from(reopens);
                state.mode = NetworkMode::Open { online, online_seq, foreground_seq: foreground_seq + 1, foreground: true, saving };
                let mut effects = vec![reply(id), NetworkEffect::Foreground { seq: foreground_seq + 1, online_seq }];
                if reopens { effects.push(NetworkEffect::Cable { cable: true, online_seq }); }
                run(effects)
            }
            (NetworkMode::Open { online, online_seq, foreground_seq, foreground, saving }, NetworkInput::Background { reply: id }) => {
                state.mode = NetworkMode::Open { online, online_seq, foreground_seq, foreground: false, saving };
                let mut effects = vec![reply(id)];
                if foreground && online == Some(true) { effects.push(NetworkEffect::Cable { cable: false, online_seq }); }
                run(effects)
            }
            (NetworkMode::Open { online, online_seq, foreground_seq, foreground, saving }, NetworkInput::PowerSaving { saving: value, reply: id }) if value != saving => {
                state.mode = NetworkMode::Open { online, online_seq, foreground_seq, foreground, saving: value };
                run(vec![reply(id), NetworkEffect::PowerSaving(value)])
            }
            (NetworkMode::Open { .. }, NetworkInput::PowerSaving { reply: id, .. }) => run(vec![reply(id)]),
            (NetworkMode::Open { online: None, .. }, NetworkInput::SnapshotRequest { owner, epoch }) => {
                state.pending_snapshots.push((owner, epoch));
                Vec::new()
            }
            (NetworkMode::Open { online: Some(ordinary), online_seq, foreground, saving, .. }, NetworkInput::SnapshotRequest { owner, epoch }) => run(vec![snapshot(owner, epoch, state.physical, ordinary, online_seq, saving, foreground)]),
            (NetworkMode::Open { .. }, NetworkInput::Closing) => {
                state.mode = NetworkMode::Closed;
                state.pending_snapshots.clear();
                run(vec![NetworkEffect::Drained(Drained { owner: "network" })])
            }
            (NetworkMode::Closed, NetworkInput::SetOnline { reply: id, .. } | NetworkInput::SetPath { reply: id, .. } | NetworkInput::SetAccessPath { reply: id, .. } | NetworkInput::Foreground { reply: id } | NetworkInput::Background { reply: id } | NetworkInput::PowerSaving { reply: id, .. }) => run(vec![NetworkEffect::Reply { id, closed: true }]),
            (_, NetworkInput::Idle) | (NetworkMode::Closed, _) => Vec::new(),
        }
    }

    fn epoch_ended(_epoch: Epoch, _cause: Cause) -> NetworkInput { NetworkInput::Idle }

    fn closing() -> NetworkInput { NetworkInput::Closing }
}
