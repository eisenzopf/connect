//! Register and withdraw physical workers inside the same turn that owns
//! the offer. Signal them only after the route fence, outside the shard.
use super::*;
use connect_session_runtime::Negotiation;

#[derive(Default)]
struct Pending {
    offers: HashMap<OriginalId, CancellationToken>,
    finished: Option<oneshot::Sender<()>>,
    writes: usize,
    failed: bool,
    joined: bool,
}

type Entries = HashMap<SlotRef, Pending>;
pub(in crate::session_runtime) struct Joins(Vec<Mutex<Entries>>);

impl Joins {
    pub(in crate::session_runtime) fn new(shards: usize) -> Self {
        Self((0..shards).map(|_| Mutex::default()).collect())
    }

    fn lock(&self, slot: SlotRef) -> std::sync::MutexGuard<'_, Entries> {
        self.0[slot.shard()]
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    fn insert(&self, slot: SlotRef, ticket: &Negotiation, stop: CancellationToken) {
        self.lock(slot)
            .entry(slot)
            .or_default()
            .offers
            .insert(ticket.original().clone(), stop);
    }

    pub(in crate::session_runtime) fn released(&self, slot: SlotRef, ticket: &Negotiation) {
        let mut all = self.lock(slot);
        if let Some(pending) = all.get_mut(&slot) {
            pending.offers.remove(ticket.original());
            if pending.empty() {
                all.remove(&slot);
            }
        }
    }

    pub(in crate::session_runtime) fn fence(&self, slot: SlotRef) -> Release {
        let mut all = self.lock(slot);
        let pending = all.entry(slot).or_default();
        let (sender, finished) = oneshot::channel();
        pending.finished = Some(sender);
        Release {
            finished,
            offers: std::mem::take(&mut pending.offers),
        }
    }

    pub(in crate::session_runtime) fn physical_joined(&self, slot: SlotRef) {
        let mut entries = self.lock(slot);
        if let Some(pending) = entries.get_mut(&slot) {
            pending.joined = true;
            pending.notify();
            if pending.empty() {
                entries.remove(&slot);
            }
        }
    }

    fn settle(&self, slot: SlotRef, committed: bool) {
        let mut entries = self.lock(slot);
        if let Some(pending) = entries.get_mut(&slot) {
            pending.writes -= 1;
            pending.failed |= !committed;
            pending.notify();
            if pending.empty() {
                entries.remove(&slot);
            }
        }
    }

    pub(in crate::session_runtime) fn retired(&self, slot: SlotRef, observed: bool) {
        let pending = self.lock(slot).remove(&slot);
        if let Some(pending) = pending {
            for stop in pending.offers.into_values() {
                stop.cancel();
            }
            if let Some(sender) = pending
                .finished
                .filter(|_| observed && !pending.failed && pending.writes == 0)
            {
                let _ = sender.send(());
            }
        }
    }
}

impl Pending {
    fn empty(&self) -> bool {
        self.offers.is_empty() && self.finished.is_none() && self.writes == 0 && !self.failed
    }

    fn notify(&mut self) {
        if self.joined && self.writes == 0 {
            if let Some(sender) = self.finished.take().filter(|_| !self.failed) {
                let _ = sender.send(());
            }
        }
    }
}

/// Move the original offer's custody from the physical attempt to the
/// outstanding journal write inside the same owner turn. Losing the task
/// after release may yield Unknown, never a successful Session end.
#[must_use]
pub(crate) struct Retirement {
    owner: Arc<SessionRuntime>,
    slot: SlotRef,
    committed: bool,
}
impl Retirement {
    pub(crate) fn committed(mut self) {
        self.committed = true;
    }
}
impl Drop for Retirement {
    fn drop(&mut self) {
        self.owner.joins.settle(self.slot, self.committed);
    }
}

pub(crate) struct Release {
    offers: HashMap<OriginalId, CancellationToken>,
    finished: oneshot::Receiver<()>,
}

impl Release {
    fn signal(&mut self) {
        for (_, stop) in self.offers.drain() {
            stop.cancel();
        }
    }

    pub(crate) async fn joined(mut self) -> Result<(), RuntimeError> {
        self.signal();
        (&mut self.finished).await.map_err(|_| RuntimeError::Stale)
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        self.signal();
    }
}

impl SessionRuntime {
    pub(crate) fn release_for_record(
        self: &Arc<Self>,
        slot: SlotRef,
        ticket: &Negotiation,
    ) -> Result<
        (
            connect_session_runtime::connection::Observed,
            Option<Retirement>,
        ),
        RuntimeError,
    > {
        self.apply_turn(slot, |session| {
            let observed = session.release_offer(ticket);
            let hold = if matches!(
                observed,
                connect_session_runtime::connection::Observed::Applied(_)
            ) {
                let mut entries = self.joins.lock(slot);
                let pending = entries.entry(slot).or_default();
                pending.offers.remove(ticket.original());
                pending.writes += 1;
                Some(Retirement {
                    owner: self.clone(),
                    slot,
                    committed: false,
                })
            } else {
                None
            };
            ((observed, hold), Vec::new())
        })
    }

    /// The admission turn also owns the cancellation registration. A
    /// simultaneous fence cannot land between acceptance and registration.
    pub(crate) fn accept_transport(
        &self,
        slot: SlotRef,
        stop: CancellationToken,
        start: impl FnOnce(
            &mut Session,
        )
            -> Result<Negotiation, connect_session_runtime::connection::ConnectionError>,
    ) -> Result<
        Result<Negotiation, connect_session_runtime::connection::ConnectionError>,
        RuntimeError,
    > {
        self.turn(slot, |s| {
            let offer = start(s);
            if let Ok(ticket) = &offer {
                self.joins.insert(slot, ticket, stop);
            }
            (offer, Vec::new())
        })
    }
}

#[cfg(test)]
impl SessionRuntime {
    /// Hold one outstanding recording through the real release waiter.
    /// The cancellation signal proves the Session actually entered its
    /// fence. Neither a timer nor an empty connection list can complete it.
    pub(crate) fn hold_recording_for_close_test(
        self: &Arc<Self>,
        slot: SlotRef,
    ) -> (CancellationToken, Retirement) {
        let stop = CancellationToken::new();
        let mut all = self.joins.lock(slot);
        let pending = all.entry(slot).or_default();
        pending.writes += 1;
        pending
            .offers
            .insert(OriginalId::new("test-release").unwrap(), stop.clone());
        (
            stop,
            Retirement {
                owner: self.clone(),
                slot,
                committed: false,
            },
        )
    }
}
