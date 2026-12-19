//! The owner's published route view (RT-6 step 5).
//!
//! Media delivery asks one question per packet: may `source`'s `track` reach
//! `receiver` now? It answers from an immutable [`RouteTable`] loaded from a
//! [`RouteView`] without a lock, SQL or owner message. The owner publishes a
//! new table at the end of any turn that changed routes or sending, so a
//! fence takes effect in the turn that decides it.
//!
//! A cut in flight also publishes the table that holds after the cut. The
//! adapter switches its media to that table in the same step as its physical
//! publication (make-before-break, as `RTCRtpSender.replaceTrack` or a SIP
//! re-INVITE does), and reports the outcome to the owner afterwards. An
//! unpublished cut withdraws its pending table; a revocation while it is in
//! flight withdraws it too.
use crate::{ConnectionId, CutAttempt, Edge, TrackId};
use arc_swap::{ArcSwap, ArcSwapOption};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// One immutable route state. `version` increases with every publication of
/// the Session's current table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RouteTable {
    pub version: u64,
    pub route_generation: u64,
    edges: BTreeSet<Edge>,
    senders: BTreeSet<ConnectionId>,
    /// Every attachment the owner knows, retired ones included.
    known: BTreeSet<ConnectionId>,
    /// Attachments that may receive media (every state but Retired).
    receivers: BTreeSet<ConnectionId>,
}

impl RouteTable {
    pub(crate) fn new(
        route_generation: u64,
        edges: BTreeSet<Edge>,
        senders: BTreeSet<ConnectionId>,
        known: BTreeSet<ConnectionId>,
        receivers: BTreeSet<ConnectionId>,
    ) -> Self {
        Self {
            version: 0,
            route_generation,
            edges,
            senders,
            known,
            receivers,
        }
    }

    /// The owner knows this attachment and has fenced its sending. An
    /// attachment the owner does not know is not fenced by this table.
    pub fn fences_send(&self, connection: &str) -> bool {
        self.known.contains(connection) && !self.senders.contains(connection)
    }

    /// The owner knows this attachment and it may no longer receive.
    pub fn fences_receive(&self, connection: &str) -> bool {
        self.known.contains(connection) && !self.receivers.contains(connection)
    }

    /// The per-packet question: the edge exists, its source may send and its
    /// receiver may receive (a receive fence holds even while a route into
    /// the receiver is still listed, as during a cut in flight).
    pub fn admits(&self, source: &ConnectionId, receiver: &ConnectionId, track: &TrackId) -> bool {
        self.senders.contains(source)
            && self.receivers.contains(receiver)
            && self.edges.contains(&Edge {
                source: source.clone(),
                receiver: receiver.clone(),
                track: track.clone(),
            })
    }

    pub fn sends(&self, connection: &ConnectionId) -> bool {
        self.senders.contains(connection)
    }

    pub fn edges(&self) -> impl Iterator<Item = &Edge> {
        self.edges.iter()
    }

    /// Same routes and senders, ignoring the publication counter.
    pub(crate) fn same_routes(&self, other: &Self) -> bool {
        self.route_generation == other.route_generation
            && self.edges == other.edges
            && self.senders == other.senders
            && self.known == other.known
            && self.receivers == other.receivers
    }
}

/// The lock-free publication point for one Session. Readers hold an `Arc` of
/// it for the life of a media binding; the owner swaps tables into it.
#[derive(Debug, Default)]
pub struct RouteView {
    // One topology clock per incarnation. Only a turn holding the Session
    // writes it. The membership reader already holds this view weakly.
    topology: std::sync::atomic::AtomicU64,
    current: ArcSwap<RouteTable>,
    pending: ArcSwapOption<BTreeMap<CutAttempt, Arc<RouteTable>>>,
}

impl RouteView {
    pub(crate) fn for_session() -> Self {
        Self {
            topology: 1.into(),
            ..Self::default()
        }
    }

    pub(crate) fn revision(&self) -> u64 {
        self.topology.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn set_revision(&self, revision: u64) {
        self.topology
            .store(revision, std::sync::atomic::Ordering::Release);
    }

    pub fn current(&self) -> Arc<RouteTable> {
        self.current.load_full()
    }

    /// The table that holds once this exact cut attempt is published.
    pub fn pending(&self, attempt: &CutAttempt) -> Option<Arc<RouteTable>> {
        self.pending
            .load()
            .as_ref()
            .and_then(|map| map.get(attempt).cloned())
    }

    /// Final admission under Core's publication guards. A previously loaded
    /// table can outlive a withdrawal. Check the live map without retaining
    /// that snapshot, reacquiring the Session or allocating on this path.
    pub fn cut_pending(&self, attempt: &CutAttempt) -> bool {
        self.pending
            .load()
            .as_ref()
            .is_some_and(|map| map.contains_key(attempt))
    }

    pub fn admits(&self, source: &ConnectionId, receiver: &ConnectionId, track: &TrackId) -> bool {
        self.current.load().admits(source, receiver, track)
    }

    /// Publish if anything changed. Returns whether the current table changed.
    pub(crate) fn publish(
        &self,
        mut current: RouteTable,
        pending: BTreeMap<CutAttempt, RouteTable>,
    ) -> bool {
        let previous = self.current.load();
        let changed = !previous.same_routes(&current);
        if changed {
            current.version = previous.version + 1;
            self.current.store(Arc::new(current));
        }
        let previous_pending = self.pending.load();
        let same_pending = match previous_pending.as_ref() {
            None => pending.is_empty(),
            Some(old) => {
                old.len() == pending.len()
                    && pending
                        .iter()
                        .all(|(o, t)| old.get(o).is_some_and(|p| p.same_routes(t)))
            }
        };
        if !same_pending {
            self.pending.store(if pending.is_empty() {
                None
            } else {
                Some(Arc::new(
                    pending.into_iter().map(|(o, t)| (o, Arc::new(t))).collect(),
                ))
            });
        }
        changed
    }
}
