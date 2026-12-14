//! Project only directed pairs with an installed publisher and receiver.
//! Identity is weak. Session state never keeps a packet route alive.
use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock, Weak,
};

#[cfg(any(test, feature = "store-projection"))]
mod observation;
#[cfg(any(test, feature = "store-projection"))]
pub use observation::DirectionObservation;

/// Host-side read of one immutable authority generation. Implementations
/// must be wait-free, retain no SQL or scoped readers and rely solely on
/// their published lifetime, expiry and revocation metadata.
pub trait ProjectionEpoch: Send + Sync {
    fn projection_current(&self) -> bool;
}

type Pair = [Weak<dyn ProjectionEpoch>; 2];

fn active(pair: &Pair) -> bool {
    pair.iter().all(|epoch| {
        epoch
            .upgrade()
            .is_some_and(|grant| grant.projection_current())
    })
}

/// An observation of a particular upstream-to-downstream track selection.
/// No lock, owner or authorization reader is retained. The witness may only
/// veto a packet. It cannot grant a route or a credential.
#[derive(Clone)]
pub struct DirectedEdgeWitness(Arc<Observed>);

struct Observed {
    live: AtomicBool,
    generation: u64,
    physical: Option<Pair>,
}

impl DirectedEdgeWitness {
    pub fn generation(&self) -> u64 {
        self.0.generation
    }

    pub fn current(&self) -> bool {
        self.0.physical.as_ref().is_none_or(active) && self.0.live.load(Ordering::Acquire)
    }
}

pub(super) struct EdgeVersion {
    number: u64,
    physical: Option<Pair>,
    observed: OnceLock<Arc<Observed>>,
}

impl Drop for EdgeVersion {
    fn drop(&mut self) {
        if let Some(state) = self.observed.get() {
            state.live.store(false, Ordering::Release);
        }
    }
}

impl EdgeVersion {
    pub(super) fn new(number: u64) -> Self {
        Self {
            number,
            physical: None,
            observed: OnceLock::new(),
        }
    }

    fn current(&self) -> bool {
        self.physical.as_ref().is_none_or(active)
    }
}

/// An exact pair observed by the service after selected media enrollment.
/// There are no Store or Core objects in the Session owner's interface.
#[cfg(any(test, feature = "store-projection"))]
pub struct ProjectedEdge {
    edge: Edge,
    source_generation: u64,
    receiver_generation: u64,
    physical: Pair,
}

#[cfg(any(test, feature = "store-projection"))]
impl ProjectedEdge {
    pub fn new<T: ProjectionEpoch + 'static>(
        edge: Edge,
        source_generation: u64,
        receiver_generation: u64,
        publisher: &Arc<T>,
        receiver: &Arc<T>,
    ) -> Self {
        Self {
            edge,
            source_generation,
            receiver_generation,
            physical: [
                Arc::downgrade(publisher) as Weak<dyn ProjectionEpoch>,
                Arc::downgrade(receiver) as Weak<dyn ProjectionEpoch>,
            ],
        }
    }
}

impl Session {
    pub(super) fn current_edge(&self, edge: &Edge) -> bool {
        self.edges.get(edge).is_some_and(EdgeVersion::current)
    }

    /// Exact pair used for a private receive reservation. Re-subscribing
    /// with the same public names never revives a former generation.
    pub fn directed_audio_generation(
        &self,
        source: &ConnectionId,
        receiver: &ConnectionId,
    ) -> Option<u64> {
        self.edge_version(source, receiver, &TrackId::new("audio").ok()?)
            .map(|v| v.number)
    }

    pub fn directed_audio_witness(
        &self,
        source: &ConnectionId,
        receiver: &ConnectionId,
    ) -> Option<DirectedEdgeWitness> {
        self.directed_witness(source, receiver, &TrackId::new("audio").ok()?)
    }

    /// Capture one exact media selection. Separate tracks can be withdrawn
    /// independently, even when both endpoints are the same.
    pub fn directed_witness(
        &self,
        source: &ConnectionId,
        receiver: &ConnectionId,
        track: &TrackId,
    ) -> Option<DirectedEdgeWitness> {
        let version = self.edge_version(source, receiver, track)?;
        let observed = version.observed.get_or_init(|| {
            Arc::new(Observed {
                generation: version.number,
                physical: version.physical.clone(),
                live: AtomicBool::new(true),
            })
        });
        Some(DirectedEdgeWitness(observed.clone()))
    }

    fn edge_version(
        &self,
        source: &ConnectionId,
        receiver: &ConnectionId,
        track: &TrackId,
    ) -> Option<&EdgeVersion> {
        if self.ended
            || self.pending_detach.contains(source)
            || self.pending_detach.contains(receiver)
            || !self.route_permitted(source, receiver)
            || !self.floor_admits(source, receiver)
        {
            return None;
        }
        let edge = Edge {
            source: source.clone(),
            receiver: receiver.clone(),
            track: track.clone(),
        };
        self.edges.get(&edge).filter(|v| v.current())
    }

    /// A floor or outstanding cut can suspend an edge without removing
    /// its topology yet. Retire the old witness before yielding the turn.
    pub(super) fn retire_blocked_witnesses(&mut self, connection: &ConnectionId) {
        for edge in self.edges_of(connection) {
            if self
                .edge_version(&edge.source, &edge.receiver, &edge.track)
                .is_some()
            {
                continue;
            }
            if let Some(version) = self.edges.get_mut(&edge) {
                self.last_edge_version += 1;
                *version = EdgeVersion {
                    physical: version.physical.take(),
                    number: self.last_edge_version,
                    observed: OnceLock::new(),
                };
            }
        }
    }
}

#[cfg(any(test, feature = "store-projection"))]
impl Session {
    /// Reconcile the complete set of physically selected native routes
    /// touching one endpoint. Missing directions are withdrawn, including
    /// an empty selection. Other endpoints' programmes are independent.
    pub fn project_selected(
        &mut self,
        anchor: &ConnectionId,
        generation: u64,
        selected: Vec<ProjectedEdge>,
    ) -> Result<Vec<Effect>, MoveError> {
        let exact = |id: &ConnectionId, generation: u64| {
            self.attachment(id)
                .is_some_and(|a| a.generation == generation && a.state == AttachmentState::Active)
        };
        if self.ended || !exact(anchor, generation) {
            return Err(MoveError::UnknownAttachment);
        }
        if self.cut_in_flight(anchor) {
            return Err(MoveError::Busy);
        }
        let mut next = BTreeMap::new();
        for item in selected {
            let edge = item.edge;
            if (&edge.source != anchor && &edge.receiver != anchor)
                || edge.source == edge.receiver
                || !exact(&edge.source, item.source_generation)
                || !exact(&edge.receiver, item.receiver_generation)
                || !self.route_permitted(&edge.source, &edge.receiver)
                || !self.floor_admits(&edge.source, &edge.receiver)
                || !active(&item.physical)
            {
                return Err(MoveError::NotPermitted);
            }
            if self.cut_in_flight(&edge.source) || self.cut_in_flight(&edge.receiver) {
                return Err(MoveError::Busy);
            }
            if next.insert(edge, item.physical).is_some() {
                return Err(MoveError::Conflict);
            }
        }
        let current = self
            .edges_of(anchor)
            .into_iter()
            .filter(|edge| self.edges[edge].physical.is_some() || next.contains_key(edge))
            .collect();
        let effects = self.replace_edges(current, next.keys().cloned().collect())?;
        for (edge, physical) in next {
            let version = self.edges.get_mut(&edge).expect("selection installed");
            if version
                .physical
                .as_ref()
                .is_none_or(|old| old.iter().zip(&physical).any(|(a, b)| !a.ptr_eq(b)))
            {
                self.last_edge_version += 1;
                *version = EdgeVersion {
                    physical: Some(physical),
                    number: self.last_edge_version,
                    observed: OnceLock::new(),
                };
            }
        }
        Ok(effects)
    }

    /// Role demotion removes the participant's outgoing RTP immediately.
    /// Restoring the role alone never manufactures another grant.
    pub fn restrict_observer(
        &mut self,
        participant: &ParticipantId,
    ) -> Result<Vec<Effect>, MoveError> {
        let removed = self
            .attachments
            .iter()
            .filter(|(_, a)| &a.participant == participant)
            .flat_map(|(id, _)| {
                self.edges_of(id).into_iter().filter(move |e| {
                    &e.source == id && matches!(e.track.as_str(), "audio" | "video" | "screen")
                })
            })
            .collect();
        self.replace_edges(removed, BTreeSet::new())
    }
}
