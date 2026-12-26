//! Mirror the selected private audio pair into the normal movement owner.
use super::*;
use crate::canonical_runtime::Runtime;
use connect_protocol::{Error, Result};
use connect_session_runtime::{
    ConnectionId as Attachment, Edge, ProjectedEdge, ProjectionEpoch, SlotRef, TrackId,
};
use rvoip_core::staged_streams::consultation::PrivateConsultationHandle;

pub(in crate::canonical_media) struct PrivateMove {
    pub(in crate::canonical_media) grant: Arc<connect_store::NativePrivateReplacement>,
    pub(in crate::canonical_media) handle: PrivateConsultationHandle,
    // Core observes every controller when applying an audience. This
    // connection stays outside the selected private pair and its routes.
    held_native: Option<Arc<Connection>>,
    group: Arc<PrivateGroup>,
}

impl ProjectionEpoch for PrivateGroup {
    fn projection_current(&self) -> bool {
        self.selected() && self.alive.load(Ordering::Acquire)
    }
}

// A consultant's immutable offer still names its private audience after a
// handoff. Only the sealed, published replacement routes can prove that the
// exact physical pair has become public. An absent group alone proves nothing.
fn public_audio_cut(receiver: &Connection, sender: &Connection) -> Result<Arc<CutVisibility>> {
    let incoming = receiver
        .established_quic
        .as_ref()
        .ok_or_else(Error::forbidden)?;
    let outgoing = sender
        .established_quic
        .as_ref()
        .ok_or_else(Error::forbidden)?;
    let id = ConnectionId::from_string(sender.origin.runtime_connection_id());
    let routes = incoming.routes.snapshot().map_err(|_| Error::forbidden())?;
    let ports = routes
        .selected_receive
        .get(&id)
        .ok_or_else(Error::forbidden)?;
    let now = chrono::Utc::now();
    let mut published = None;
    for route in ports.values().flatten() {
        let epoch = &route.lease.epoch;
        let Some(cut) = epoch.cut.as_ref() else {
            continue;
        };
        if !epoch.current()
            || route.lease.expires_at <= now
            || !Arc::ptr_eq(&epoch.target, &incoming.alive)
            || !same_source_lifetime(epoch.source.as_ref(), Some(&outgoing.alive))
        {
            continue;
        }
        let RtpRouteSelection::Receive(edges) = route.selection.as_ref() else {
            continue;
        };
        if !edges.iter().any(|edge| {
            edge.source.connection == id
                && edge.target.connection.as_str() == receiver.origin.runtime_connection_id()
                && edge.source.binding.connection_generation == sender.origin.generation()
                && edge.target.binding.connection_generation == receiver.origin.generation()
                && edge.source.binding.negotiated.requested.medium == Medium::Audio
                && edge.target.binding.negotiated.requested.medium == Medium::Audio
                && !edge.source.is_retired()
                && !edge.target.is_retired()
        }) {
            continue;
        }
        let packet = route.authority.admit()?;
        if !packet
            .source
            .as_ref()
            .is_some_and(|origin| Arc::ptr_eq(origin, &sender.origin))
            || published
                .as_ref()
                .is_some_and(|prior| !Arc::ptr_eq(prior, cut))
        {
            return Err(Error::forbidden());
        }
        published = Some(cut.clone());
    }
    published.ok_or_else(Error::forbidden)
}

impl PrivateMove {
    pub(in crate::canonical_media) fn current(&self) -> bool {
        self.group.projection_current()
            && self.grant.custody_current()
            && self
                .held_native
                .as_ref()
                .is_none_or(|entry| !entry.physical_retirement.peer_ended())
    }

    pub(in crate::canonical_media) fn held_controller(
        &self,
        id: &ConnectionId,
    ) -> Option<&Arc<Connection>> {
        self.held_native
            .as_ref()
            .filter(|entry| entry.origin.runtime_connection_id() == id.as_str())
    }

    pub(in crate::canonical_media) fn witness(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        let selected = Arc::downgrade(&self.group);
        let grant = self.grant.clone();
        let held = self
            .held_native
            .as_ref()
            .map(|entry| entry.physical_retirement.clone());
        move || {
            grant.custody_current()
                && held.as_ref().is_none_or(|p| !p.peer_ended())
                && selected.upgrade().is_some_and(|g| g.projection_current())
        }
    }

    fn require_public(runtime: &Runtime, source: &Connection, retained: &Connection) -> Result<()> {
        for member in [source, retained] {
            let id = ConnectionId::from_string(member.origin.runtime_connection_id());
            if runtime.media.in_private_audio(&id) {
                return Err(Error::forbidden());
            }
        }
        Ok(())
    }

    // The original offer can predate the consultation. A public handoff
    // always requires both current directions of the same physical cut.
    pub(in crate::canonical_media) fn public_handoff(
        runtime: &Runtime,
        source: &Connection,
        retained: &Connection,
    ) -> Result<()> {
        Self::require_public(runtime, source, retained)?;
        if !Arc::ptr_eq(
            &public_audio_cut(source, retained)?,
            &public_audio_cut(retained, source)?,
        ) {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    // Check the same physical pair at admission and preparation. Return
    // true only when a published handoff supersedes an original private leg.
    pub(in crate::canonical_media) fn public_pair(
        runtime: &Runtime,
        source: &Connection,
        retained: &Connection,
        supported: bool,
    ) -> Result<bool> {
        if source.original_view.private_consultation.is_none()
            && retained.original_view.private_consultation.is_none()
        {
            Self::require_public(runtime, source, retained)?;
            return Ok(false);
        }
        if !supported {
            return Err(Error::forbidden());
        }
        Self::public_handoff(runtime, source, retained)?;
        Ok(true)
    }

    pub(in crate::canonical_media) fn capture(
        runtime: &Runtime,
        slot: SlotRef,
        source: &Arc<Connection>,
        retained: &Arc<Connection>,
        supported: bool,
    ) -> Result<Option<Self>> {
        let old = ConnectionId::from_string(source.origin.runtime_connection_id());
        let peer = ConnectionId::from_string(retained.origin.runtime_connection_id());
        let groups = runtime.media.private_rtp.snapshot();
        let selected = |id: &ConnectionId| {
            groups
                .get(id)
                .into_iter()
                .flatten()
                .find(|g| g.selected())
                .cloned()
        };
        let Some(group) = selected(&old) else {
            Self::public_pair(runtime, source, retained, supported)?;
            return Ok(None);
        };
        if !supported
            || group.primary != old
            || group.members.len() != 2
            || !group.projection_current()
            || !selected(&peer).is_some_and(|g| Arc::ptr_eq(&group, &g))
            || ![(&old, source), (&peer, retained)]
                .into_iter()
                .all(|(id, entry)| {
                    group
                        .members
                        .get(id)
                        .and_then(Member::native)
                        .is_some_and(|c| Arc::ptr_eq(&c, entry))
                })
        {
            return Err(Error::forbidden());
        }
        let handle = {
            let active = runtime
                .consultation_audiences
                .lock()
                .map_err(|_| Error::storage())?;
            let prior = active.get(&group.record).ok_or_else(Error::forbidden)?;
            if prior.session != source.origin.session_id()
                || prior.handle.primary_connection() != &old
                || prior.handle.audience().operation_id() != group.record
            {
                return Err(Error::forbidden());
            }
            prior.handle.clone()
        };
        let grant = runtime.media.store.native_private_replacement(
            &group.seal,
            &source.origin,
            &retained.origin,
        )?;
        if grant.consultation() != group.record {
            return Err(Error::forbidden());
        }
        let held_native = grant
            .held_native_runtime_id()
            .map(|remote| {
                let id = ConnectionId::from_string(remote);
                let entry = runtime.media.entry(&id).map_err(|_| Error::forbidden())?;
                if group.members.contains_key(&id)
                    || entry.physical_retirement.peer_ended()
                    || !grant.matches_held_native(&entry.origin)
                {
                    return Err(Error::forbidden());
                }
                Ok(entry)
            })
            .transpose()?;
        // The selected ports and their host attachment epochs, never a
        // requested pair or a general permission to hear a participant.
        let binding = |entry: &Connection| {
            let (at, generation) = entry.session_attachment().ok_or_else(Error::forbidden)?;
            if at != slot {
                return Err(Error::forbidden());
            }
            let id = Attachment::new(entry.origin.runtime_connection_id())
                .map_err(|_| Error::forbidden())?;
            Ok((id, generation))
        };
        let (a, ag) = binding(source)?;
        let (b, bg) = binding(retained)?;
        let routes = group.routes.snapshot().map_err(|_| Error::forbidden())?;
        let previous = if routes.is_empty() && group.successor {
            Some([
                source
                    .routes
                    .private_witness(&group, &b, &a)
                    .ok_or_else(Error::forbidden)?,
                retained
                    .routes
                    .private_witness(&group, &a, &b)
                    .ok_or_else(Error::forbidden)?,
            ])
        } else if routes.len() == 4 && routes.values().all(PrivateRoute::ready) {
            None
        } else {
            return Err(Error::forbidden());
        };
        let track = TrackId::new("audio").map_err(|_| Error::forbidden())?;
        let selected = [(&a, ag, &b, bg), (&b, bg, &a, ag)]
            .into_iter()
            .map(|(from, fg, to, tg)| {
                ProjectedEdge::new(
                    Edge {
                        source: from.clone(),
                        receiver: to.clone(),
                        track: track.clone(),
                    },
                    fg,
                    tg,
                    &group,
                    &group,
                )
            })
            .collect();
        runtime
            .session_owner
            .get()
            .ok_or_else(Error::forbidden)?
            .turn(slot, |session| {
                if session.in_move(&a)
                    || session.in_move(&b)
                    || session.edges().any(|e| {
                        (e.source == b && e.receiver != a) || (e.receiver == b && e.source != a)
                    })
                {
                    return (Err(Error::forbidden()), Vec::new());
                }
                if let Some([incoming, outgoing]) = previous {
                    let sealed =
                        |from, to, witness: &connect_session_runtime::DirectedEdgeWitness| {
                            witness.current()
                                && session
                                    .directed_audio_witness(from, to)
                                    .is_some_and(|w| w.generation() == witness.generation())
                        };
                    return (
                        (sealed(&b, &a, &incoming) && sealed(&a, &b, &outgoing))
                            .then_some(())
                            .ok_or_else(Error::forbidden),
                        Vec::new(),
                    );
                }
                match session.project_selected(&a, ag, selected) {
                    Ok(effects) => (Ok(()), effects),
                    Err(_) => (Err(Error::forbidden()), Vec::new()),
                }
            })
            .map_err(|_| Error::forbidden())??;
        Ok(Some(Self {
            grant,
            group,
            handle,
            held_native,
        }))
    }
    /// Core's single publication signal selects the new pair and retires
    /// the predecessor. Dropping an unpublished attempt restores the latter.
    pub(in crate::canonical_media) fn stage(
        &self,
        policy: &Arc<Policy>,
        target: &Arc<Connection>,
        retained: &Arc<Connection>,
        signal: PeerCutPublication,
    ) -> ControlResult<(Reselection, Arc<PrivateGroup>)> {
        let id = ConnectionId::from_string(target.origin.runtime_connection_id());
        let peer = ConnectionId::from_string(retained.origin.runtime_connection_id());
        if self.group.members.contains_key(&id)
            || !self.current()
            || !self
                .group
                .members
                .get(&peer)
                .and_then(Member::native)
                .is_some_and(|c| Arc::ptr_eq(&c, retained))
        {
            return Err(StreamControlError::Authority);
        }
        let previous = policy.stage_private_exit(
            self.group.clone(),
            BTreeSet::from([peer.clone()]),
            signal.clone(),
        )?;
        let next = policy.register_private_group(
            PrivateGroup {
                record: self.group.record.clone(),
                primary: id.clone(),
                members: BTreeMap::from([(id, Member::new(target)), (peer, Member::new(retained))]),
                cut: Arc::new(CutVisibility {
                    publication: signal,
                    staged: AtomicBool::new(true),
                }),
                restoration: Arc::new(ArcSwapOption::empty()),
                // The Session owner's two checked programmes carry the packet
                // leases. A miss on either programme cannot use ordinary media.
                routes: Published::new(BTreeMap::new()),
                previous: Default::default(),
                seal: self.group.seal.clone(),
                successor: true,
                alive: Arc::new(AtomicBool::new(true)),
            },
            Some(&self.group),
            || self.current(),
        )?;
        let group = next.group.clone();
        Ok((Reselection { next, previous }, group))
    }
}

impl PrivateGroup {
    pub(in crate::canonical_media) fn permits_program(&self) -> bool {
        self.alive.load(Ordering::Acquire)
            && !self.restored()
            && self.cut.staged.load(Ordering::Acquire)
    }

    pub(in crate::canonical_media) fn released(&self) -> bool {
        self.restored()
    }
}
