//! Register and withdraw physical workers inside the same turn that owns
//! the offer. Signal them only after the route fence, outside the shard.
use super::*;
use connect_session_runtime::Negotiation;

#[derive(Default)]
struct Pending {
    offers: HashMap<OriginalId, CancellationToken>,
    finished: Option<oneshot::Sender<()>>,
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
            if pending.offers.is_empty() && pending.finished.is_none() {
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

    pub(in crate::session_runtime) fn retired(&self, slot: SlotRef, observed: bool) {
        let pending = self.lock(slot).remove(&slot);
        if let Some(pending) = pending {
            for stop in pending.offers.into_values() {
                stop.cancel();
            }
            if let Some(sender) = pending.finished.filter(|_| observed) {
                let _ = sender.send(());
            }
        }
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
