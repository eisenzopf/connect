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

/// A positively empty set withdraws the selection. A missing observation
/// keeps this enrollment pending. The physical lifetime remains independent.
fn complete<T>(entries: impl Iterator<Item = Option<T>>) -> Result<Vec<T>> {
    entries.collect::<Option<Vec<T>>>().ok_or_else(changed)
}

#[test]
fn partial_pair_is_not_a_withdrawal_and_empty_selection_is() {
    let mut installed = vec![2, 4];
    for attempt in [[None, Some(4)], [Some(2), None], [None, None]] {
        let result = complete(attempt.into_iter()).map(|routes| installed = routes);
        assert_eq!(result.unwrap_err().code, "authority-busy");
        assert_eq!(installed, [2, 4]);
    }
    installed = complete([Some(4)].into_iter()).unwrap();
    assert_eq!(installed, [4]);
    installed = complete(std::iter::empty()).unwrap();
    assert!(installed.is_empty());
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
        // A native port can remain ordinary for restoration while the
        // consultation owns both selected audio directions. Ordinary route
        // enrollment cannot publish (even an empty) selection for this pair.
        if !connection.has_ordinary_established_rtp() || runtime.media.in_private_audio(id) {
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
    pub(super) fn finish(
        self,
        still_selected: impl Fn() -> bool,
        private_owner: impl Fn() -> bool,
    ) -> Result<()> {
        let installed = complete(self.selected.into_iter().map(|edge| {
            InstalledPair::observe(self.slot, &edge.source, &edge.receiver, edge.ports)
        }))?;
        self.owner
            .turn(self.slot, |s| {
                if s.topology_revision() != self.topology || !still_selected() {
                    return (Err(changed()), Vec::new());
                }
                // An activation may have won after begin, even though
                // the ordinary selector itself did not change. Do not let
                // that delayed projection retire the new private witness.
                if private_owner() {
                    return (Ok(()), Vec::new());
                }
                // This second check belongs inside the Session turn. Even
                // one lost projection means we cannot infer an unsubscribe.
                let selected = match complete(installed.iter().map(InstalledPair::project)) {
                    Ok(selected) => selected,
                    Err(error) => return (Err(error), Vec::new()),
                };
                match s.project_selected(&self.anchor, self.generation, selected) {
                    Ok(effects) => (Ok(()), effects),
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
