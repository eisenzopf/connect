//! The physical switch and packet permission share Core's publication bit.
//! The Session publishes the exact future route table before dispatching
//! the cut. Until the owner acknowledges it, only that pending table can
//! authorize media on the newly selected ports.
use super::{owner_continuation::Invocation, *};
use connect_session_runtime::{
    ConnectionId as AttachmentId, CutAttempt, DirectedEdgeWitness, RouteView, Session, TrackId,
};
use rvoip_core::{
    orchestrator::participant_control::PeerCutPublication,
    staged_streams::{
        reliable_data::same_credential, PacketEpoch, SelectedRtpEdge, SelectedRtpPort,
    },
    stream_lifecycle::ReadyMediaBinding,
};
use std::sync::OnceLock;

#[derive(Default)]
pub(super) struct Routes(Published<Slots>);

#[derive(Clone, Default)]
struct Slots {
    active: Option<Arc<Program>>,
    prepared: Option<Arc<Program>>,
}

impl Slots {
    fn visible(&self) -> Option<&Arc<Program>> {
        self.prepared
            .as_ref()
            .filter(|p| p.epoch.audio.publication.is_published())
            .or(self.active.as_ref())
    }
}

struct Program {
    principal: AuthenticatedPrincipal,
    owner: MediaOwner,
    peer: MediaOwner,
    incoming: Vec<SelectedRtpEdge>,
    outgoing: Vec<SelectedRtpPort>,
    epoch: Tracks,
    send: OnceLock<Tracks>,
}

#[derive(Clone)]
struct Tracks {
    audio: Arc<Direction>,
    video: Option<Arc<Direction>>,
}

impl Tracks {
    fn for_port(&self, medium: Medium) -> ControlResult<&Arc<Direction>> {
        match medium {
            Medium::Audio => Ok(&self.audio),
            Medium::Video => self.video.as_ref().ok_or(StreamControlError::Authority),
            _ => Err(StreamControlError::Authority),
        }
    }
}

struct Direction {
    publication: PeerCutPublication,
    attempt: CutAttempt,
    view: Arc<RouteView>,
    from: AttachmentId,
    to: AttachmentId,
    track: TrackId,
    granted: OnceLock<DirectedEdgeWitness>,
    retained: Weak<Connection>,
    physical: Weak<crate::canonical_runtime::Physical>,
    successor: Arc<NativeMediaOrigin>,
    expires: chrono::DateTime<chrono::Utc>,
}

impl Direction {
    fn authorized(&self) -> bool {
        chrono::Utc::now() < self.expires
            && self.successor.runtime_successor_current() == Some(true)
            && self
                .physical
                .upgrade()
                .is_some_and(|p| !p.lifetime.is_cancelled())
            && self.retained.upgrade().is_some_and(|remote| {
                !remote.physical_retirement.peer_ended()
                    && remote
                        .origin
                        .runtime_successor_current()
                        .unwrap_or_else(|| {
                            remote.lifetime.snapshot().is_ok_and(|lifetime| {
                                lifetime.as_ref().as_ref().is_some_and(|lease| {
                                    lease.observe_original(&remote.origin).is_ok()
                                })
                            })
                        })
            })
    }

    fn selected(&self) -> bool {
        if let Some(edge) = self.granted.get() {
            return edge.current() && self.view.admits(&self.from, &self.to, &self.track);
        }
        self.view
            .pending(&self.attempt)
            .is_some_and(|routes| routes.admits(&self.from, &self.to, &self.track))
    }
}

impl PacketEpoch for Direction {
    fn current(&self) -> bool {
        self.publication.is_published() && self.selected() && self.authorized()
    }
}

impl Program {
    fn admit(
        self: &Arc<Self>,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        let publishing = matches!(scope.purpose, MediaPurpose::Publish);
        let epoch = if publishing {
            self.send.get().ok_or(StreamControlError::Authority)?
        } else {
            &self.epoch
        }
        .for_port(binding.negotiated.requested.medium)?;
        let matching = match scope.purpose {
            MediaPurpose::Publish => self.outgoing.iter().any(|p| p.matches(transport, binding)),
            MediaPurpose::Receive { source } => {
                source.conversation == *self.peer.member.conversation()
                    && source.session == *self.peer.presence.session()
                    && source.participant == *self.peer.member.participant()
                    && source.membership_epoch == self.peer.member.epoch()
                    && source.connection == *self.peer.connection.connection()
                    && source.connection_generation == self.peer.connection.generation()
                    && self.incoming.iter().any(|edge| {
                        edge.target.matches(transport, binding)
                            && edge.source.matches_source(source)
                    })
            }
            MediaPurpose::Control => false,
        };
        if !matching
            || scope.connection != self.owner.connection.connection()
            || scope.conversation != self.owner.member.conversation()
            || scope.session != self.owner.presence.session()
            || !same_credential(scope.principal, &self.principal)
            || !epoch.current()
        {
            return Err(StreamControlError::Authority);
        }
        Ok(Arc::new(Lease {
            program: self.clone(),
            epoch: epoch.clone(),
        }))
    }
}

struct Lease {
    program: Arc<Program>,
    epoch: Arc<Direction>,
}

impl MediaAuthorityLease for Lease {
    fn authority(&self) -> &MediaOwner {
        &self.program.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.epoch.expires)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}

impl Routes {
    pub(super) fn admit(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        match self.0.snapshot() {
            Ok(slots) => Some(slots.visible()?.admit(scope, transport, binding)),
            Err(_) => Some(Err(StreamControlError::Authority)),
        }
    }
    fn prepare(&self, program: Arc<Program>) -> ControlResult<()> {
        let mut slots = self
            .0
            .try_lock()
            .map_err(|_| StreamControlError::MetadataBusy)?;
        if slots
            .prepared
            .as_ref()
            .is_some_and(|p| !p.epoch.audio.publication.is_published())
        {
            return Err(StreamControlError::Authority);
        }
        slots.active = slots.visible().cloned();
        slots.prepared = Some(program);
        Ok(())
    }
    fn withdraw(&self, program: &Arc<Program>) {
        if let Ok(mut slots) = self.0.lock() {
            if slots
                .prepared
                .as_ref()
                .is_some_and(|p| Arc::ptr_eq(p, program))
            {
                slots.prepared = None;
            }
        }
    }
}

/// A staged pair is invisible to both peers until the one Core release.
pub(super) struct Pair {
    pub(super) publication: PeerCutPublication,
    programs: Vec<(Arc<Routes>, Arc<Program>)>,
}

impl Drop for Pair {
    fn drop(&mut self) {
        if !self.publication.is_published() {
            for (routes, program) in &self.programs {
                routes.withdraw(program);
            }
        }
    }
}

impl Pair {
    pub(super) fn stage(
        held: &Invocation,
        attempt: &CutAttempt,
        successor: &Arc<NativeMediaOrigin>,
        edges: &[SelectedRtpEdge],
        ports: &[SelectedRtpPort],
    ) -> ControlResult<Self> {
        let denied = || StreamControlError::Authority;
        let start = &held.started()?.start;
        let root = &held.root;
        let allocation = root.allocated.get().ok_or_else(denied)?;
        let view = root.retained.owner_view.get().ok_or_else(denied)?;
        let expires = start
            .principal
            .expires_at
            .ok_or_else(denied)?
            .min(root.retained.principal.expires_at.ok_or_else(denied)?);
        let mut pair = Self {
            publication: PeerCutPublication::default(),
            programs: Vec::new(),
        };
        let target = &root.candidate;
        let remote = ConnectionId::from_string(root.retained.origin.runtime_connection_id());
        for (this, peer, principal, routes) in [
            (target, &remote, &start.principal, &start.routes),
            (
                &remote,
                target,
                &root.retained.principal,
                &root.retained.routes,
            ),
        ] {
            let mut owner = held.owner(this)?;
            let other = held.owner(peer)?;
            let incoming: Vec<_> = edges
                .iter()
                .filter(|e| &e.target.connection == this && &e.source.connection == peer)
                .cloned()
                .collect();
            // Core separately enumerates the candidate publishers. For
            // the retained peer only the concrete selected edge is proof.
            let outgoing: Vec<_> = edges
                .iter()
                .filter(|e| &e.source.connection == this && &e.target.connection == peer)
                .map(|e| e.source.clone())
                .filter(|p| {
                    this != target
                        || ports.iter().any(|candidate| {
                            &candidate.connection == this
                                && candidate.matches(p.transport, &p.binding)
                        })
                })
                .collect();
            let direction = |track: &str| -> ControlResult<Arc<Direction>> {
                let epoch = Arc::new(Direction {
                    publication: pair.publication.clone(),
                    attempt: attempt.clone(),
                    view: view.clone(),
                    from: AttachmentId::new(peer.as_str()).map_err(|_| denied())?,
                    to: AttachmentId::new(this.as_str()).map_err(|_| denied())?,
                    track: TrackId::new(track).map_err(|_| denied())?,
                    granted: OnceLock::new(),
                    retained: Arc::downgrade(&root.retained),
                    successor: successor.clone(),
                    physical: allocation.physical.clone(),
                    expires,
                });
                if !epoch.selected() || !epoch.authorized() {
                    return Err(denied());
                }
                Ok(epoch)
            };
            let needs_video = if this == target {
                root.receives_video()
            } else {
                root.publishes_video()
            };
            if !incoming
                .iter()
                .any(|e| e.source.binding.negotiated.requested.medium == Medium::Audio)
                || !outgoing
                    .iter()
                    .any(|p| p.binding.negotiated.requested.medium == Medium::Audio)
                || !incoming.iter().all(|edge| root.selected_ports(edge))
                || needs_video
                    != incoming
                        .iter()
                        .any(|e| e.source.binding.negotiated.requested.medium == Medium::Video)
                || (needs_video
                    && (!owner.receive_media.contains(&Medium::Video)
                        || !other.send_media.contains(&Medium::Video)))
                || !owner.send_media.contains(&Medium::Audio)
                || !owner.receive_media.contains(&Medium::Audio)
            {
                return Err(denied());
            }
            let epoch = Tracks {
                audio: direction("audio")?,
                video: needs_video.then(|| direction("video")).transpose()?,
            };
            owner.may_route_source = true;
            let program = Arc::new(Program {
                principal: principal.clone(),
                owner,
                peer: other,
                incoming,
                outgoing,
                epoch,
                send: OnceLock::new(),
            });
            routes.prepare(program.clone())?;
            pair.programs.push((routes.clone(), program));
        }
        let [(_, target), (_, remote)] = pair.programs.as_slice() else {
            return Err(denied());
        };
        target
            .send
            .set(remote.epoch.clone())
            .map_err(|_| denied())?;
        remote
            .send
            .set(target.epoch.clone())
            .map_err(|_| denied())?;
        Ok(pair)
    }

    /// Called in the same owner turn that installs the published edges.
    pub(super) fn seal(&self, session: &Session) -> bool {
        self.publication.is_published()
            && self.programs.iter().all(|(_, p)| {
                std::iter::once(&p.epoch.audio)
                    .chain(p.epoch.video.iter())
                    .all(|epoch| {
                        session
                            .directed_witness(&epoch.from, &epoch.to, &epoch.track)
                            .is_some_and(|w| epoch.granted.set(w).is_ok())
                    })
            })
    }
}

impl Routes {
    /// Select from the programme Core actually published. The warm ports
    /// belong to this conversation but cannot authorize release themselves.
    pub(super) fn released_video(
        &self,
        target: &rvoip_core::staged_streams::direct_subscriptions::PublicVideoWarmTarget,
        source: &MediaSource,
    ) -> ControlResult<(
        ReadyMediaBinding,
        Arc<dyn PacketEpoch>,
        chrono::DateTime<chrono::Utc>,
    )> {
        let deny = || StreamControlError::Authority;
        let slots = self.0.snapshot().map_err(|_| deny())?;
        let program = slots.visible().ok_or_else(deny)?;
        let epoch = program
            .epoch
            .video
            .as_ref()
            .filter(|p| p.current())
            .ok_or_else(deny)?;
        let mut matches = program.incoming.iter().filter(|edge| {
            let b = &edge.target.binding;
            edge.target.transport == Transport::WebRtc
                && edge.source.matches_source(source)
                && b.negotiated.requested.medium == Medium::Video
                && b.negotiated.requested.logical_id == target.logical_id
                && b.transport_id == target.transport_id
                && b.generation == target.stream_generation
                && b.connection_generation == target.connection_generation
        });
        let binding = matches.next().ok_or_else(deny)?.target.binding.clone();
        if matches.next().is_some() {
            return Err(deny());
        }
        Ok((binding, epoch.clone(), epoch.expires))
    }
}
