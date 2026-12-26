use super::*;

/// The live attempts of one connection, indexed by channel and by wire id. `bind` and `retire` alone change the indexes, together.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Attempts {
    by_channel: BTreeMap<Channel, WireId>,
    by_wire: BTreeMap<WireId, Channel>,
    last: u64,
}

impl Attempts {
    /// A new attempt of a channel that has none, under an id this connection never gave before.
    fn bind(&mut self, channel: Channel) -> WireId {
        self.last += 1;
        let id = format!("s{}", self.last);
        self.by_channel.insert(channel.clone(), id.clone());
        self.by_wire.insert(id.clone(), channel);
        id
    }

    fn retire(&mut self, channel: &Channel) -> Option<WireId> {
        let id = self.by_channel.remove(channel)?;
        self.by_wire.remove(&id);
        Some(id)
    }

    pub(super) fn holds(&self, channel: &Channel) -> bool { self.by_channel.contains_key(channel) }
}

impl FeedState {
    pub fn with_kept(mut self, kept: BTreeMap<String, BTreeSet<String>>) -> Self {
        self.kept = kept;
        self
    }

    pub fn with_gate(mut self, declared: bool) -> Self {
        self.gated = declared;
        self.gate = !declared;
        self
    }

    pub fn new(epoch: Epoch, peers: FeedPeers, debounce: BTreeMap<String, u64>, channels: BTreeMap<String, Vec<Channel>>) -> Self {
        Self {
            epoch,
            mode: Mode::Off { gap: false },
            online: None,
            online_seq: 0,
            want: BTreeMap::new(),
            scoped: BTreeMap::new(),
            channel_variables: BTreeMap::new(),
            scope_numbers: BTreeMap::new(),
            streams: BTreeSet::new(),
            debounce,
            channels,
            kept: BTreeMap::new(),
            subscribed: BTreeSet::new(),
            confirmed: BTreeSet::new(),
            announced: BTreeSet::new(),
            waiting: BTreeSet::new(),
            gapped: BTreeMap::new(),
            gap_seq: None,
            channel_attempts: BTreeMap::new(),
            slots: BTreeMap::new(),
            position: BTreeMap::new(),
            ledger: BTreeMap::new(),
            held: Vec::new(),
            pending: Vec::new(),
            landing: Vec::new(),
            gap_landing: BTreeMap::new(),
            gap_retry: Vec::new(),
            active: None,
            opening: None,
            next_connection: 1,
            next_batch: 1,
            attempts: 0,
            pause_until: Time(0),
            refused: 0,
            drained: false,
            closing_asked: false,
            peers,
            gated: false,
            gate: true,
        }
    }

    pub fn mode(&self) -> Mode { self.mode }

    /// The connection attempts since the last data: the first `Event` after `Ready` resets them.
    pub fn attempts(&self) -> u32 { self.attempts }

    /// The channels that the models of `want` read, counted while a connection is active.
    pub(super) fn census(&self) -> usize {
        if self.mode == Mode::Ended || self.active.is_none() {
            return 0;
        }
        self.wanted().len()
    }

    pub fn online(&self) -> Option<bool> { self.online }

    pub fn position(&self, model: &str) -> u64 { self.position.get(model).copied().unwrap_or(0) }

    pub fn held(&self) -> usize { self.held.len() }

    pub fn refused(&self) -> u64 { self.refused }

    pub fn pending(&self) -> usize { self.pending.len() }

    pub fn landing(&self) -> usize { self.landing.len() }

    pub fn wants(&self) -> Vec<String> { self.want.keys().cloned().collect() }

    pub fn ids(&self, model: &str) -> Vec<SubscriptionId> { self.want.get(model).map(|ids| ids.iter().copied().collect()).unwrap_or_default() }

    pub fn active_connection(&self) -> Option<ConnectionId> { self.active.as_ref().map(|connection| connection.id) }

    pub fn opening_connection(&self) -> Option<ConnectionId> { self.opening.as_ref().map(|connection| connection.id) }

    pub fn protocol(&self, id: ConnectionId) -> Option<Protocol> {
        [&self.active, &self.opening].into_iter().flatten().find(|connection| connection.id == id).map(|connection| connection.protocol)
    }


    pub(super) fn channel_slot(&mut self, channel: &Channel) -> u64 {
        let next = self.slots.len() as u64;
        *self.slots.entry(channel.clone()).or_insert(next)
    }

    pub(super) fn scoped_channel(&mut self, scoped: &ScopedChannel) -> Channel {
        let next = self.scope_numbers.len() as u64 + 1;
        let number = *self.scope_numbers.entry((scoped.subscription.clone(), serde_json::Value::Object(scoped.variables.clone()).to_string())).or_insert(next);
        let channel = format!("{}-{number}", scoped.subscription);
        self.channel_variables.insert(channel.clone(), scoped.variables.clone());
        channel
    }

    /// A new attempt of `channel` on the active connection.
    pub(super) fn subscribe(&mut self, channel: Channel, fx: &mut Vec<Fx>) {
        let variables = self.channel_variables.get(&channel).cloned();
        let Some(connection) = self.active.as_mut() else { return };
        let id = connection.attempts.bind(channel.clone());
        Self::seal(connection, Outgoing::Subscribe { id, channel, variables }, fx);
    }

    /// The channel of a live attempt of `connection`; a retired or unknown id has none.
    pub(super) fn channel_of(&self, connection: ConnectionId, id: &str) -> Option<Channel> {
        self.active.as_ref().filter(|found| found.id == connection)?.attempts.by_wire.get(id).cloned()
    }

    /// The channel the reader decodes the data frame `counter` of `connection` by: only the next frame of the connection, of a live attempt.
    pub(super) fn resolve(&self, connection: ConnectionId, counter: u64, id: &str) -> Option<Channel> {
        let next = matches!(self.protocol(connection), Some(Protocol::Established { recv_counter, .. }) if recv_counter == counter);
        self.channel_of(connection, id).filter(|_| next)
    }

    /// Retires the live attempt of `channel`, if it has one, and gives its id.
    pub(super) fn retire(&mut self, channel: &Channel) -> Option<WireId> { self.active.as_mut()?.attempts.retire(channel) }

    pub(super) fn channels_of(&self, model: &str) -> BTreeSet<Channel> {
        let own = self.channels.get(model).into_iter().flatten();
        let windows = self.want.get(model).into_iter().flatten().filter_map(|id| self.scoped.get(id)).flatten();
        own.chain(windows).cloned().collect()
    }

    /// The channels the models of `want` read.
    pub fn wanted(&self) -> BTreeSet<Channel> { self.want.keys().flat_map(|model| self.channels_of(model)).collect() }

    pub fn confirmed(&self) -> Vec<Channel> { self.confirmed.iter().cloned().collect() }

    pub fn subscribed(&self) -> Vec<Channel> { self.subscribed.iter().cloned().collect() }

    pub(super) fn model_is_ready(&self, model: &str) -> bool { self.channels_of(model).iter().all(|channel| self.confirmed.contains(channel)) }

    pub(super) fn models_of(&self, channel: &str) -> Vec<String> { self.want.keys().filter(|model| self.channels_of(model).contains(channel)).cloned().collect() }

    pub(super) fn debounce_of(&self, model: &str) -> u64 { self.debounce.get(model).copied().unwrap_or(0) }

    pub(super) fn is_online(&self) -> bool { self.online == Some(true) }

    pub(super) fn can_open(&self) -> bool { self.is_online() && self.gate }

    pub(super) fn fresh_connection(&mut self) -> Connection {
        let id = self.next_connection;
        self.next_connection += 1;
        Connection::handshake(id)
    }

    /// Transport `Subscribe(want)` on a new connection that owes no backoff.
    pub(super) fn open_connection(&mut self, fx: &mut Vec<Fx>) {
        let connection = self.fresh_connection();
        fx.push(Fx::Connect { connection: connection.id, attempt: 0 });
        self.opening = Some(connection);
    }

    /// A new `opening_connection` that waits for `Resubscribe` by the backoff.
    pub(super) fn wait_resubscribe(&mut self, fx: &mut Vec<Fx>) {
        let connection = self.fresh_connection();
        self.attempts += 1;
        fx.push(Fx::Connect { connection: connection.id, attempt: self.attempts });
        self.opening = Some(connection);
    }

    /// The server minimum of a 4429 close holds for the session, whatever its readers and eligibility do.
    pub(super) fn pause(&mut self, floor: Duration, now: Time) {
        let until = Time(now.0.saturating_add(u64::try_from(floor.as_millis()).unwrap_or(u64::MAX)));
        self.pause_until = self.pause_until.max(until);
    }

    pub(super) fn connection_mut(&mut self, id: ConnectionId) -> Option<&mut Connection> {
        [&mut self.active, &mut self.opening].into_iter().flatten().find(|connection| connection.id == id)
    }

    pub(super) fn seal(connection: &mut Connection, frame: Outgoing, fx: &mut Vec<Fx>) {
        if let Protocol::Established { key_id, send_counter, .. } = &mut connection.protocol {
            fx.push(Fx::Run(FeedEffect::Seal { connection: connection.id, key_id: *key_id, counter: *send_counter, frame }));
            *send_counter += 1;
        }
    }

    /// Transport `Unsubscribe(connection)`: an established connection says goodbye, then closes.
    pub(super) fn close(connection: Option<Connection>, drain: bool, fx: &mut Vec<Fx>) {
        let Some(mut connection) = connection else { return };
        for id in std::mem::take(&mut connection.attempts).by_channel.into_values() {
            Self::seal(&mut connection, Outgoing::Unsubscribe { id }, fx);
        }
        fx.push(Fx::CancelResubscribe { connection: connection.id });
        fx.push(Fx::CancelHandshake { connection: connection.id });
        fx.push(Fx::CancelKeepalive { connection: connection.id });
        fx.push(Fx::CancelPong { connection: connection.id });
        let drain = drain && connection.goodbye();
        fx.push(Fx::Run(FeedEffect::Close { connection: connection.id, goodbye: connection.goodbye(), drain, intended: true }));
        if drain {
            fx.push(Fx::Drain { connection: connection.id });
        }
    }

    /// Transport `Unsubscribe` of both connections, the active one first.
    pub(super) fn close_all(&mut self, drain: bool, fx: &mut Vec<Fx>) {
        Self::close(self.active.take(), drain, fx);
        Self::close(self.opening.take(), false, fx);
    }

    pub(super) fn accept(&mut self, event: FramedEvent) -> FeedEvent {
        let position = self.position(&event.model) + 1;
        self.position.insert(event.model.clone(), position);
        self.ledger.entry(event.model.clone()).or_insert_with(Ledger::new).slots.insert(position, Slot::Pending);
        FeedEvent { model: event.model, payload: event.payload, reread: event.reread, position, refused: event.refused }
    }

    pub(super) fn mark_lost(&mut self, events: &[FeedEvent], fx: &mut Vec<Fx>) -> Vec<String> {
        let mut models: Vec<String> = Vec::new();
        for event in events {
            if let Some(ledger) = self.ledger.get_mut(&event.model) {
                ledger.slots.insert(event.position, Slot::Lost);
            }
            if !models.contains(&event.model) {
                models.push(event.model.clone());
            }
        }
        for model in &models {
            if let Some(ledger) = self.ledger.get_mut(model) {
                ledger.emit(model, fx);
            }
        }
        if !models.is_empty() { fx.push(Fx::Gap(models.clone())); }
        models
    }

    pub(super) fn stale_all(models: &[String], revision: Option<i64>, fx: &mut Vec<Fx>) {
        for model in models {
            fx.push(Fx::Stale { model: model.clone(), keys: StaleKeys::all(), cause: StaleCause::Change { revision } });
        }
    }

    /// The keys of a step of the break: every window of the model except the windows of the relations that declare `keep_on_gap` (D-421).
    fn gap_keys(&self, model: &str) -> StaleKeys { StaleKeys::AllBut(self.kept.get(model).cloned().unwrap_or_default()) }

    /// The held frames of a step of the break are lost: `Stale` of the models with the keys of the step.
    pub(super) fn stale_lost(&self, models: &[String], fx: &mut Vec<Fx>) {
        for model in models {
            fx.push(Fx::Stale { model: model.clone(), keys: self.gap_keys(model), cause: StaleCause::Change { revision: None } });
        }
    }

    pub(super) fn stale_gap(&mut self, models: &[(String, u64)], fx: &mut Vec<Fx>) {
        for (model, gap_seq) in models {
            let cause = if self.online_seq > *gap_seq { StaleCause::Gap { online_seq: self.online_seq } } else { StaleCause::Lost };
            fx.push(Fx::Stale { model: model.clone(), keys: self.gap_keys(model), cause });
        }
    }

    pub(super) fn lose_held(&mut self, fx: &mut Vec<Fx>) -> Vec<String> {
        let lost = std::mem::take(&mut self.held);
        self.mark_lost(&lost, fx)
    }

    pub(super) fn commit(&mut self, events: Vec<FeedEvent>, fx: &mut Vec<Fx>) {
        let batch = self.next_batch;
        self.next_batch += 1;
        self.landing.push((batch, events.clone()));
        fx.push(Fx::Commit { batch, events });
    }

    pub(super) fn commit_gap(&mut self, models: Vec<String>, fx: &mut Vec<Fx>) {
        if models.is_empty() { return; }
        let batch = self.next_batch;
        self.next_batch += 1;
        self.landing.push((batch, Vec::new()));
        self.gap_landing.insert(batch, models.clone());
        let kept = models.iter().flat_map(|model| self.kept.get(model).into_iter().flatten().map(|relation| (model.clone(), relation.clone()))).collect();
        fx.push(Fx::CommitGap { batch, models, kept });
    }

    pub(super) fn flush_pending(&mut self, fx: &mut Vec<Fx>) {
        if self.pending.is_empty() {
            return;
        }
        let events = std::mem::take(&mut self.pending);
        fx.push(Fx::CancelDebounce);
        self.commit(events, fx);
    }

    pub(super) fn observed(&mut self, batch: BatchId, payloads: Vec<String>) {
        let Some((_, events)) = self.landing.iter_mut().find(|(id, _)| *id == batch) else { return };
        if payloads.len() == events.len() {
            for (event, payload) in events.iter_mut().zip(payloads) {
                event.payload = payload;
            }
        }
    }

    pub(super) fn owns_landing(&self, batch: BatchId) -> bool { self.landing.iter().any(|(id, _)| *id == batch) }

    /// `Committed` and `Rejected` of a batch of `landing`: delivered on `Committed`, lost on `Rejected`. `NoSession` and `Closed` end a `Live` feed.
    /// P-FEED-37: an event the Store refused alone (`refused`, by its place in the batch) is lost at its own position, the rest land.
    pub(super) fn verdict(&mut self, batch: BatchId, rejected: Option<RejectReason>, refused: &[(usize, RejectReason)], revision: Option<i64>, fx: &mut Vec<Fx>) {
        let Some(at) = self.landing.iter().position(|(id, _)| *id == batch) else { return };
        let events = self.landing.remove(at).1;
        if let Some(models) = self.gap_landing.remove(&batch) {
            match rejected {
                Some(RejectReason::Storage(_)) => self.gap_retry.push(models),
                Some(RejectReason::Invalid(_)) => Self::stale_all(&models, None, fx),
                Some(RejectReason::NoSession | RejectReason::Closed) => self.end(false, fx),
                None if !refused.is_empty() => Self::stale_all(&models, revision, fx),
                None => {}
            }
            return;
        }
        match rejected {
            None => {
                let (lost, landed): (Vec<(usize, FeedEvent)>, Vec<(usize, FeedEvent)>) = events.into_iter().enumerate().partition(|(at, _)| refused.iter().any(|(refused, _)| refused == at));
                if !lost.is_empty() {
                    let lost: Vec<FeedEvent> = lost.into_iter().map(|(_, event)| event).collect();
                    let lost_models = self.mark_lost(&lost, fx);
                    Self::stale_all(&lost_models, revision, fx);
                }
                self.land(landed.into_iter().map(|(_, event)| event).collect(), revision, fx);
            }
            Some(RejectReason::Storage(_) | RejectReason::Invalid(_)) => {
                let lost_models = self.mark_lost(&events, fx);
                Self::stale_all(&lost_models, None, fx);
            }
            Some(RejectReason::NoSession | RejectReason::Closed) => {
                self.end(false, fx);
            }
        }
    }

    pub(super) fn land(&mut self, events: Vec<FeedEvent>, revision: Option<i64>, fx: &mut Vec<Fx>) {
        let mut models: Vec<String> = Vec::new();
        for event in &events {
            if let Some(ledger) = self.ledger.get_mut(&event.model) {
                ledger.slots.insert(event.position, Slot::Landed(event.payload.clone()));
            }
            if !models.contains(&event.model) {
                models.push(event.model.clone());
            }
        }
        for model in &models {
            if let Some(ledger) = self.ledger.get_mut(model) {
                ledger.emit(model, fx);
            }
        }
        for model in models {
            let keys = events.iter().filter(|event| event.model == model).fold(StaleKeys::none(), |keys, event| keys.union(event.reread.clone()));
            if !keys.is_empty() {
                fx.push(Fx::Stale { model, keys, cause: StaleCause::Change { revision } });
            }
        }
    }

    /// The active connection starts: every wanted channel is subscribed, a model without a channel to wait for is ready at once.
    pub(super) fn begin_connection(&mut self, gap: bool, fx: &mut Vec<Fx>) {
        self.confirmed.clear();
        self.announced.clear();
        self.waiting.clear();
        self.subscribed.clear();
        self.channel_attempts.clear();
        self.gapped = if gap { self.want.keys().cloned().map(|model| (model, self.gap_seq.unwrap_or(self.online_seq))).collect() } else { BTreeMap::new() };
        self.gap_seq = None;
        self.subscribe_missing(fx);
        self.announce_ready(fx);
    }

    /// `Subscribe` of every wanted channel the active connection has not subscribed yet.
    pub(super) fn subscribe_missing(&mut self, fx: &mut Vec<Fx>) {
        let wanted = self.wanted();
        if self.active.is_none() {
            return;
        }
        let fresh: Vec<Channel> = wanted.into_iter().filter(|channel| self.subscribed.insert(channel.clone())).collect();
        for channel in fresh {
            self.subscribe(channel, fx);
        }
    }

    /// `Unsubscribe` of the channels no model of `want` reads.
    pub(super) fn narrow(&mut self, fx: &mut Vec<Fx>) {
        let wanted = self.wanted();
        let gone: Vec<Channel> = self.subscribed.iter().filter(|channel| !wanted.contains(*channel)).cloned().collect();
        for channel in gone {
            self.subscribed.remove(&channel);
            self.confirmed.remove(&channel);
            self.channel_attempts.remove(&channel);
            let Some(id) = self.retire(&channel) else { continue };
            if let Some(connection) = self.active.as_mut() {
                Self::seal(connection, Outgoing::Unsubscribe { id }, fx);
            }
        }
    }

    /// `ModelGap` and `Stale` of the models that owe a gap, then `ModelReady` of every model whose channels are all confirmed; the frames `held` for them sit.
    pub(super) fn announce_ready(&mut self, fx: &mut Vec<Fx>) {
        let ready: Vec<String> = self.want.keys().filter(|model| !self.announced.contains(*model) && self.model_is_ready(model)).cloned().collect();
        if ready.is_empty() {
            return;
        }
        let gapped: Vec<(String, u64)> = ready.iter().filter_map(|model| self.gapped.remove(model).map(|seq| (model.clone(), seq))).collect();
        for (model, _) in &gapped {
            fx.push(Fx::ModelGap { model: model.clone() });
        }
        self.stale_gap(&gapped, fx);
        for model in &ready {
            fx.push(Fx::ModelReady { model: model.clone(), id: None });
            self.announced.insert(model.clone());
        }
        let (mine, other): (Vec<FeedEvent>, Vec<FeedEvent>) = std::mem::take(&mut self.held).into_iter().partition(|event| ready.contains(&event.model));
        self.held = other;
        self.seat(mine, fx);
    }

    /// The models announced before whose channels are all confirmed again: the readers that joined during the recovery get their `ModelReady` once, then the frames `held` for them sit.
    pub(super) fn release_recovered(&mut self, fx: &mut Vec<Fx>) {
        let readers: Vec<(String, SubscriptionId)> = self.want.iter().filter(|(model, _)| self.announced.contains(*model) && self.model_is_ready(model)).flat_map(|(model, ids)| ids.iter().filter(|id| self.waiting.contains(id)).map(|id| (model.clone(), *id))).collect();
        for (model, id) in readers {
            self.waiting.remove(&id);
            fx.push(Fx::ModelReady { model, id: Some(id) });
        }
        let (mine, other): (Vec<FeedEvent>, Vec<FeedEvent>) = std::mem::take(&mut self.held).into_iter().partition(|event| self.announced.contains(&event.model) && self.model_is_ready(&event.model));
        self.held = other;
        self.seat(mine, fx);
    }


    /// `Event` of the current connection in `Live`: the event waits for the debounce of its model or lands at once.
    pub(super) fn seat(&mut self, events: Vec<FeedEvent>, fx: &mut Vec<Fx>) {
        let (refused, events): (Vec<FeedEvent>, Vec<FeedEvent>) = events.into_iter().partition(|event| event.refused);
        self.refused += refused.len() as u64;
        self.mark_lost(&refused, fx);
        let mut now: Vec<FeedEvent> = Vec::new();
        let mut scheduled: Option<u64> = None;
        for event in events {
            let debounce = self.debounce_of(&event.model);
            if debounce == 0 {
                now.push(event);
                continue;
            }
            if self.pending.is_empty() && scheduled.is_none() {
                scheduled = Some(debounce);
            }
            self.pending.push(event);
        }
        if let Some(after_ms) = scheduled {
            fx.push(Fx::Debounce { after_ms });
        }
        if !now.is_empty() { self.commit(now, fx); }
    }

    pub(super) fn ready(&mut self, connection: ConnectionId, fx: &mut Vec<Fx>) {
        match self.mode {
            Mode::Opening { gap } if self.opening_connection() == Some(connection) => {
                self.active = self.opening.take();
                self.mode = Mode::Live;
                self.begin_connection(gap, fx);
            }
            _ => {}
        }
    }

}
