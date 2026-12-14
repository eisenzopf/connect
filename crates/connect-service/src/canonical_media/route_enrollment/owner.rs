//! The Core selection for one native endpoint is complete only after
//! enrollment of both its publishing and receiving routes has settled.
use super::*;
use crate::session_runtime::SessionRuntime;
use connect_protocol::{Error, Result};
use connect_session_runtime::{ConnectionId as RuntimeId, SlotRef};
use established_native::projection::InstalledPair;
use rvoip_core::staged_streams::SelectedRtpEdge;

struct PeerEdge {
    source: Arc<Connection>,
    receiver: Arc<Connection>,
    ports: SelectedRtpEdge,
}

pub(super) struct Selection {
    owner: Arc<SessionRuntime>,
    slot: SlotRef,
    topology: u64,
    anchor: RuntimeId,
    generation: u64,
    selected: Vec<PeerEdge>,
}

fn changed() -> Error {
    Error::new(
        "authority-busy",
        "The selected media bindings changed during projection",
    )
}

impl Selection {
    pub(super) fn begin(
        runtime: &Runtime,
        session: &SessionId,
        id: &ConnectionId,
        attempt: &EnrollmentGeneration,
    ) -> Result<Option<Self>> {
        let Some(owner) = runtime.session_owner.get() else {
            return Ok(None);
        };
        let Ok(connection) = runtime.media.entry(id) else {
            return Ok(None);
        };
        let Some(&(slot, generation)) = connection.owner_attachment.get() else {
            return Ok(None);
        };
        if !connection.has_ordinary_established_rtp() {
            return Ok(None);
        }
        if connection.origin.session_id() != session.as_str()
            || !std::ptr::eq(&connection.enrollment, attempt)
        {
            return Err(changed());
        }
        let topology = owner
            .read(slot, |s| s.topology_revision())
            .map_err(|_| changed())?;
        let anchor = RuntimeId::new(id.as_str()).map_err(|_| changed())?;
        Ok(Some(Self {
            owner: owner.clone(),
            slot,
            topology,
            anchor,
            generation,
            selected: Vec::new(),
        }))
    }

    pub(super) fn pair(
        &mut self,
        source: &Arc<Connection>,
        receiver: &Arc<Connection>,
        edges: Vec<SelectedRtpEdge>,
    ) {
        self.selected
            .extend(edges.into_iter().map(|ports| PeerEdge {
                source: source.clone(),
                receiver: receiver.clone(),
                ports,
            }));
    }

    /// Check the physical leases after the complete registration pass. The
    /// publisher can sort after a receiver. No registry lock crosses the turn.
    pub(super) fn finish(self, still_selected: impl Fn() -> bool) -> Result<()> {
        let mut retry = false;
        let installed: Vec<_> = self
            .selected
            .into_iter()
            .filter_map(|edge| {
                let observed =
                    InstalledPair::observe(self.slot, &edge.source, &edge.receiver, edge.ports);
                retry |= observed.is_none();
                observed
            })
            .collect();
        self.owner
            .turn(self.slot, |s| {
                if s.topology_revision() != self.topology || !still_selected() {
                    return (Err(changed()), Vec::new());
                }
                let selected = installed
                    .iter()
                    .filter_map(|pair| {
                        let route = pair.project();
                        retry |= route.is_none();
                        route
                    })
                    .collect();
                match s.project_selected(&self.anchor, self.generation, selected) {
                    Ok(effects) => (if retry { Err(changed()) } else { Ok(()) }, effects),
                    Err(_) => (Err(changed()), Vec::new()),
                }
            })
            .map_err(|_| changed())?
    }
}

#[cfg(feature = "test-support")]
impl crate::Service {
    /// Inspect the two directions of one live Session without introducing
    /// a route, refreshing any authorization, or probing SQL.
    pub fn native_audio_pair_for_test(
        &self,
        a: &str,
        b: &str,
    ) -> Option<(Option<u64>, Option<u64>)> {
        let owner = self.canonical_runtime.get()?.session_owner.get()?;
        let from = owner.attached(a)?;
        let to = owner.attached(b)?;
        if from.slot != to.slot || from.runtime == to.runtime {
            return None;
        }
        owner
            .read(from.slot, |s| {
                (
                    s.directed_audio_generation(&from.runtime, &to.runtime),
                    s.directed_audio_generation(&to.runtime, &from.runtime),
                )
            })
            .ok()
    }
}
