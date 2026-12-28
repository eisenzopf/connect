//! The Core selection for one native endpoint is complete only after
//! enrollment of both its publishing and receiving routes has settled.
use super::*;
use crate::session_runtime::SessionRuntime;
use connect_protocol::{Error, Result};
use connect_session_runtime::{
    AttachmentState, ConnectionId as RuntimeId, Edge, MoveError, Session, SlotRef, TrackId,
};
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
    /// The anchor's generation, if its own installed ports are complete here.
    /// A moved device has none for audio.
    installed: Option<u64>,
    selected: Vec<PeerEdge>,
    moved: Vec<[Arc<Connection>; 2]>,
}

/// The device took over a call in a move that is saved. Its audio keeps no
/// installed port, so the move itself recorded who hears whom.
fn has_moved(connection: &Connection) -> bool {
    connection.origin.successor_stream_revision().is_some()
}

/// At least one of these two devices came from a saved move, and both take
/// part in the public call.
pub(super) fn after_move(a: &Connection, b: &Connection) -> bool {
    (has_moved(a) || has_moved(b))
        && [a, b]
            .iter()
            .all(|c| has_moved(c) || c.has_ordinary_established_rtp())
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

/// Both devices as this Session names them.
fn audio_edge(slot: SlotRef, source: &Connection, receiver: &Connection) -> Option<Edge> {
    let id = |c: &Connection| {
        c.session_attachment()
            .filter(|(at, _)| *at == slot)
            .and_then(|_| RuntimeId::new(c.origin.runtime_connection_id()).ok())
    };
    Some(Edge {
        source: id(source)?,
        receiver: id(receiver)?,
        track: TrackId::new("audio").ok()?,
    })
}

/// An entry that still stands keeps its number. The Session refuses a person
/// without the right to speak or to hear, and any device that has left.
fn restore(s: &mut Session, edge: Edge) -> std::result::Result<(), MoveError> {
    let active = |id: &RuntimeId| {
        s.attachment(id)
            .is_some_and(|a| a.state == AttachmentState::Active)
    };
    if !active(&edge.source) || !active(&edge.receiver) {
        return Err(MoveError::UnknownAttachment);
    }
    s.subscribe(edge).map(drop)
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
        let Some((slot, generation)) = connection.session_attachment() else {
            return Ok(None);
        };
        // A native port can remain ordinary for restoration while the
        // consultation owns both selected audio directions. Ordinary route
        // enrollment cannot publish (even an empty) selection for this pair.
        let ordinary = connection.has_ordinary_established_rtp();
        if !(ordinary || has_moved(&connection)) || runtime.media.in_private_audio(id) {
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
            installed: ordinary.then_some(generation),
            selected: Vec::new(),
            moved: Vec::new(),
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

    /// The role change that silenced a moved device also ended its entry in the
    /// Session. Only Core's current selection can bring that entry back.
    pub(super) fn moved(
        &mut self,
        source: &Arc<Connection>,
        receiver: &Arc<Connection>,
        edges: &[SelectedRtpEdge],
    ) {
        if edges
            .iter()
            .any(|edge| edge.source.binding.negotiated.requested.medium == Medium::Audio)
        {
            self.moved.push([source.clone(), receiver.clone()]);
        }
    }

    /// Check the physical leases after the complete registration pass. The
    /// publisher can sort after a receiver. No registry lock crosses the turn.
    pub(super) fn finish(
        self,
        still_selected: impl Fn() -> bool,
        private_owner: impl Fn(&str) -> bool,
    ) -> Result<()> {
        let moved = complete(
            self.moved
                .iter()
                .map(|[source, receiver]| audio_edge(self.slot, source, receiver)),
        )?;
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
                if private_owner(self.anchor.as_str()) {
                    return (Ok(()), Vec::new());
                }
                // A person in a private conversation is not heard here. The
                // return to the call changes the selection and asks again.
                let restored = moved
                    .into_iter()
                    .filter(|edge| {
                        !private_owner(edge.source.as_str())
                            && !private_owner(edge.receiver.as_str())
                    })
                    .try_for_each(|edge| restore(s, edge));
                if restored.is_err() {
                    return (Err(changed()), Vec::new());
                }
                let Some(generation) = self.installed else {
                    return (Ok(()), Vec::new());
                };
                // This second check belongs inside the Session turn. Even
                // one lost projection means we cannot infer an unsubscribe.
                let selected = match complete(installed.iter().map(InstalledPair::project)) {
                    Ok(selected) => selected,
                    Err(error) => return (Err(error), Vec::new()),
                };
                match s.project_selected(&self.anchor, generation, selected) {
                    Ok(effects) => (Ok(()), effects),
                    Err(_) => (Err(changed()), Vec::new()),
                }
            })
            .map_err(|_| changed())?
    }
}

#[test]
fn a_restored_entry_needs_the_right_to_speak_and_a_standing_one_keeps_its_number() {
    use connect_session_runtime::{ParticipantId, Permit};
    let mut s = Session::new(4);
    let permit = |s: &mut Session, name: &str, may_send| {
        let permit = Permit {
            epoch: 1,
            may_send,
            may_receive: true,
        };
        s.permit_for_test(&ParticipantId::new(name).unwrap(), Some(permit));
    };
    for name in ["moved", "peer"] {
        permit(&mut s, name, true);
        s.attach(
            RuntimeId::new(name).unwrap(),
            ParticipantId::new(name).unwrap(),
        )
        .unwrap();
    }
    let edge = Edge {
        source: RuntimeId::new("moved").unwrap(),
        receiver: RuntimeId::new("peer").unwrap(),
        track: TrackId::new("audio").unwrap(),
    };
    let number = |s: &Session| s.directed_audio_generation(&edge.source, &edge.receiver);
    restore(&mut s, edge.clone()).unwrap();
    let first = number(&s).unwrap();
    restore(&mut s, edge.clone()).unwrap();
    assert_eq!(number(&s), Some(first));
    // The membership owner takes the right to speak, then the routes end.
    permit(&mut s, "moved", false);
    s.restrict_observer(&ParticipantId::new("moved").unwrap())
        .unwrap();
    assert!(restore(&mut s, edge.clone()).is_err());
    assert_eq!(number(&s), None);
    s.detach(&edge.source);
    assert!(restore(&mut s, edge.clone()).is_err());
    assert_eq!(number(&s), None);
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
