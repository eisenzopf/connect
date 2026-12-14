//! Observe the actual installed one-way media leases after enrollment.
//! Port identity or a selector hint on its own confers no authority.
use super::*;
use connect_session_runtime::{ConnectionId as RuntimeId, Edge, ProjectedEdge, SlotRef, TrackId};

pub(in crate::canonical_media) struct InstalledPair {
    ports: SelectedRtpEdge,
    publisher: Route,
    receiver: Route,
    source_generation: u64,
    receiver_generation: u64,
}

// Unavailable metadata cannot authorize a retired physical port. Keep
// only weak routes in Session witnesses, and check the exact selection
// and live epoch even if a retry has not yet projected a new roster.
impl connect_session_runtime::ProjectionEpoch for InstalledRoute {
    fn projection_current(&self) -> bool {
        self.lease.epoch.current() && !self.selection.is_retired()
    }
}

impl NativeQuicBindings {
    fn installed(
        &self,
        selection: RtpRouteSelection,
        source: Option<(&Arc<NativeMediaOrigin>, &NativeQuicBindings)>,
    ) -> Option<Route> {
        if !self.is_ordinary() {
            return None;
        }
        let source_id =
            source.map(|(origin, _)| ConnectionId::from_string(origin.runtime_connection_id()));
        let port = selection.target_port()?;
        let routes = self.routes.snapshot().ok()?;
        let mut exact = routes
            .selected(source_id.as_ref(), &port.binding.transport_id)
            .iter()
            .filter_map(|route| {
                if !route.selection.same_port(&selection)
                    || !route.lease.epoch.current()
                    || !same_source_lifetime(
                        route.lease.epoch.source.as_ref(),
                        source.map(|(_, s)| &s.alive),
                    )
                {
                    return None;
                }
                let packet = route.authority.admit().ok()?;
                match (&packet.source, source) {
                    (Some(a), Some((b, _))) if Arc::ptr_eq(a, b) => {}
                    (None, None) if packet.may_publish => {}
                    _ => return None,
                }
                Some(route.clone())
            });
        let one = exact.next()?;
        exact.next().is_none().then_some(one)
    }
}

impl InstalledPair {
    pub(in crate::canonical_media) fn observe(
        slot: SlotRef,
        source: &Connection,
        target: &Connection,
        ports: SelectedRtpEdge,
    ) -> Option<Self> {
        let &(from, source_generation) = source.owner_attachment.get()?;
        let &(to, receiver_generation) = target.owner_attachment.get()?;
        if from != slot
            || to != slot
            || ports.source.connection.as_str() != source.origin.runtime_connection_id()
            || ports.target.connection.as_str() != target.origin.runtime_connection_id()
            || ports.source.binding.connection_generation != source.origin.generation()
            || ports.target.binding.connection_generation != target.origin.generation()
            || ports.source.binding.negotiated.requested.medium
                != ports.target.binding.negotiated.requested.medium
        {
            return None;
        }
        let source_bindings = source.established_quic.as_ref()?;
        let publisher = source_bindings
            .installed(RtpRouteSelection::Publish(vec![ports.source.clone()]), None)?;
        let receiver = target.established_quic.as_ref()?.installed(
            RtpRouteSelection::Receive(vec![ports.clone()]),
            Some((&source.origin, source_bindings)),
        )?;
        Some(Self {
            ports,
            publisher,
            receiver,
            source_generation,
            receiver_generation,
        })
    }

    pub(in crate::canonical_media) fn project(&self) -> Option<ProjectedEdge> {
        if self.ports.source.is_retired()
            || self.ports.target.is_retired()
            || !self.publisher.lease.epoch.current()
            || !self.receiver.lease.epoch.current()
            || chrono::Utc::now()
                >= self
                    .publisher
                    .lease
                    .expires_at
                    .min(self.receiver.lease.expires_at)
        {
            return None;
        }
        let medium = self.ports.source.binding.negotiated.requested.medium;
        let edge = Edge {
            source: RuntimeId::new(self.ports.source.connection.as_str()).ok()?,
            receiver: RuntimeId::new(self.ports.target.connection.as_str()).ok()?,
            track: TrackId::new(kind(medium)).ok()?,
        };
        Some(ProjectedEdge::new(
            edge,
            self.source_generation,
            self.receiver_generation,
            &self.publisher,
            &self.receiver,
        ))
    }
}
