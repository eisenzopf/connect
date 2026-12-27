//! A native device cut may retain an already installed, duplex initial SIP
//! participant. The old selections authorize preparation only. The successor
//! binds Core's new ports to the same SIP publisher and a new signed device.
use super::*;
use crate::canonical_media::owner_move::NativeMove;
use rvoip_core::staged_streams::{
    audience::AudioAudienceCommit, reliable_data::same_credential, StreamController,
};

pub(in crate::canonical_media) struct Retained {
    pub(in crate::canonical_media) phone: CutOwner,
    leg: std::sync::Weak<crate::initial_telephone::policy::Leg>,
    controller: std::sync::Weak<StreamController>,
    into: Route,
    out: Route,
}

impl Policy {
    pub(in crate::canonical_media) fn retained_sip(
        &self,
        incumbent: &Arc<Connection>,
    ) -> ControlResult<Option<Retained>> {
        let legs = self
            .initial_targets
            .snapshot()
            .map_err(denied)?
            .session(incumbent.origin.session_id());
        let old = ConnectionId::from_string(incumbent.origin.runtime_connection_id());
        let mut selected = None;
        for leg in legs.owners() {
            if !leg.uses_installed_rtp() {
                continue;
            }
            let routes = leg.installed_routes();
            let paths = routes.paths.snapshot().map_err(denied)?;
            let original = |direction| {
                paths
                    .routes(direction, Some(&old))
                    .iter()
                    .filter(|route| {
                        route
                            .native
                            .as_ref()
                            .is_some_and(|native| native.is(incumbent))
                            && route.lease.epoch.current()
                    })
                    .cloned()
                    .collect::<Vec<_>>()
            };
            let into = original(Direction::IntoSip);
            let out = original(Direction::OutOfSip);
            if into.is_empty() && out.is_empty() {
                continue;
            }
            let ([into], [out]) = (into.as_slice(), out.as_slice()) else {
                return Err(StreamControlError::Authority);
            };
            let phone = routes.current_cut_owner()?;
            let id = phone.owner.connection.connection();
            if selected.is_some()
                || leg.connection() != *id
                || routes.private_audio_is_retired()
                || phone.owner.presence.session().as_str() != incumbent.origin.session_id()
                || phone.owner.member.conversation().as_str() != incumbent.origin.conversation_id()
                || phone.owner.member.participant().as_str() == incumbent.origin.participant_id()
                || into.target.connection != *id
                || out.target.connection != old
                || !into.source.as_ref().is_some_and(|p| p.connection == old)
                || !out.source.as_ref().is_some_and(|p| {
                    p.connection == *id && phone.names(id, std::slice::from_ref(&p.binding))
                })
                || !phone.names(id, std::slice::from_ref(&into.target.binding))
            {
                return Err(StreamControlError::Authority);
            }
            selected = Some(Retained {
                leg: Arc::downgrade(&leg),
                controller: leg
                    .controller
                    .get()
                    .cloned()
                    .ok_or(StreamControlError::NotReady)?,
                phone,
                into: into.clone(),
                out: out.clone(),
            });
        }
        Ok(selected)
    }
}

impl NativeMove {
    pub(in crate::canonical_media) fn phone(&self, id: &ConnectionId) -> Option<&Retained> {
        self.sip
            .as_ref()
            .filter(|sip| sip.phone.owner.connection.connection() == id && sip.current())
    }
}

impl Retained {
    pub(in crate::canonical_media) fn names(&self, id: &ConnectionId) -> bool {
        self.phone.owner.connection.connection() == id
    }

    pub(in crate::canonical_media) fn controller(&self) -> Option<Arc<StreamController>> {
        self.controller
            .upgrade()
            .filter(|_| self.phone.epoch.current())
    }

    /// Somebody else in the call keeps exactly the direction with this phone
    /// that is installed for them now. The move neither gives nor takes one.
    pub(in crate::canonical_media) fn joined_to(
        &self,
        other: &Arc<Connection>,
        heard: bool,
    ) -> bool {
        let Some(leg) = self.leg.upgrade().filter(|_| self.phone.epoch.current()) else {
            return false;
        };
        let direction = if heard {
            Direction::OutOfSip
        } else {
            Direction::IntoSip
        };
        let id = ConnectionId::from_string(other.origin.runtime_connection_id());
        leg.installed_routes().paths.snapshot().is_ok_and(|paths| {
            paths.routes(direction, Some(&id)).iter().any(|route| {
                route.native.as_ref().is_some_and(|native| native.is(other))
                    && route.lease.epoch.current()
            })
        })
    }

    /// A SIP leg never has a native counteroffer. Core's opaque commit
    /// validates this exact controller, credential, revision and active ports.
    /// After a cut the old native selections no longer certify live media.
    pub(in crate::canonical_media) fn observe_audience(
        &self,
        commit: &AudioAudienceCommit,
    ) -> Option<(u64, u64)> {
        let controller = self.controller()?;
        let (before, after) = commit.revisions_for(&controller).ok()?;
        (before != 0
            && (before == after || before.checked_add(1) == Some(after))
            && controller.revision() == after
            && self.phone.epoch.current())
        .then_some((before, after))
    }

    /// The Store follows what Core did to this phone, so that a private talk or
    /// a handoff can begin from there. A failure never undoes the switch.
    pub(in crate::canonical_media) fn follow(
        &self,
        store: &connect_store::Store,
        (before, after): (u64, u64),
    ) {
        let followed = self
            .leg
            .upgrade()
            .and_then(|leg| leg.origin().ok())
            .ok_or_else(connect_protocol::Error::forbidden)
            .and_then(|phone| store.observe_phone_beside_move(&phone, before, after));
        if let Err(error) = followed {
            tracing::error!(
                code = error.code,
                "A completed move left the phone's stream revision behind"
            );
        }
    }

    pub(in crate::canonical_media) fn current(&self) -> bool {
        self.phone.epoch.current()
            && self.into.lease.epoch.current()
            && self.out.lease.epoch.current()
    }

    /// Core validates every receiver even for a muted singleton activation.
    /// Only the original, unchanged SIP leg can confirm its own programme.
    pub(in crate::canonical_media) fn control_owner(&self) -> ControlResult<MediaOwner> {
        let mut owner = self.phone.owner.clone();
        if !self.phone.epoch.publisher_control
            || !self.current()
            || self
                .controller()
                .is_none_or(|controller| !controller.is_bound_to(&owner.member, &owner.endpoint))
        {
            return Err(StreamControlError::Authority);
        }
        owner.may_control = self.phone.epoch.publisher_control;
        Ok(owner)
    }

    pub(in crate::canonical_media) fn source(&self, source: &MediaSource) -> bool {
        let owner = &self.phone.owner;
        self.current()
            && self
                .out
                .source
                .as_ref()
                .is_some_and(|p| p.matches_source(source))
            && source.conversation == *owner.member.conversation()
            && source.session == *owner.presence.session()
            && source.participant == *owner.member.participant()
            && source.membership_epoch == owner.member.epoch()
    }

    pub(in crate::canonical_media) fn stage(
        &self,
        old: &Connection,
        candidate: &Arc<Connection>,
        owner: &MediaOwner,
        edges: &[SelectedRtpEdge],
        publication: PeerCutPublication,
    ) -> ControlResult<RetainedProgramme> {
        let phone = &self.phone.owner;
        let id = phone.connection.connection();
        let target = owner.connection.connection();
        let member = &phone.member;
        if !self.current()
            || owner.member.participant().as_str() != old.origin.participant_id()
            || owner.member.epoch() != old.origin.membership_epoch()
            || owner.member.conversation() != member.conversation()
            || owner.presence.session() != phone.presence.session()
            || target.as_str() != candidate.origin.runtime_connection_id()
            || owner.connection.generation() != candidate.origin.generation()
            || !owner.receive_media.contains(&Medium::Audio)
            || !owner.send_media.contains(&Medium::Audio)
        {
            return Err(StreamControlError::Authority);
        }
        let role = candidate
            .origin
            .retained_sip_direction(
                old.origin.connection_id(),
                member.identity().as_str(),
                member.participant().as_str(),
                member.epoch(),
            )
            .map_err(denied)?;
        let expires = self
            .phone
            .principal
            .expires_at
            .ok_or(StreamControlError::Authority)?
            .min(
                candidate
                    .principal
                    .expires_at
                    .ok_or(StreamControlError::Authority)?,
            );
        let route = |incoming: bool| -> ControlResult<Arc<RetainedLease>> {
            let (from, to, peer, receiving, principal) = if incoming {
                (id, target, phone, owner, &candidate.principal)
            } else {
                (target, id, owner, phone, &self.phone.principal)
            };
            let mut selected = edges
                .iter()
                .filter(|e| &e.source.connection == from && &e.target.connection == to);
            let edge = selected.next().ok_or(StreamControlError::Authority)?;
            let (sip, native) = if incoming {
                (&edge.source, &edge.target)
            } else {
                (&edge.target, &edge.source)
            };
            if selected.next().is_some()
                || sip.transport != Transport::Sip
                || !self.phone.names(id, std::slice::from_ref(&sip.binding))
                || native.binding.connection_generation != owner.connection.generation()
                || native.binding.negotiated.requested.medium != Medium::Audio
                || audio(native).map_err(denied)? != audio(sip).map_err(denied)?
            {
                return Err(StreamControlError::Authority);
            }
            let mut receiving = receiving.clone();
            receiving.may_route_source = true;
            Ok(Arc::new(RetainedLease {
                #[cfg(feature = "test-support")]
                counters: Default::default(),
                owner: receiving,
                principal: principal.clone(),
                source: peer.member.clone(),
                epoch: Arc::new(RetainedEpoch {
                    edge: edge.clone(),
                    phone: self.phone.clone(),
                    candidate: Arc::downgrade(candidate),
                    role: role.clone(),
                    expires,
                    publication: publication.clone(),
                }),
            }))
        };
        let into = route(false)?;
        let out = route(true)?;
        // Ingress to the native source is independent of the other native
        // listener. Bind it to this exact, already selected SIP delivery.
        let mut publisher = owner.clone();
        publisher.may_control = false;
        publisher.may_route_source = false;
        let publish = Arc::new(RetainedPublisher {
            owner: publisher,
            epoch: into.epoch.clone(),
        });
        Ok(RetainedProgramme { into, out, publish })
    }
}

#[cfg_attr(feature = "test-support", derive(Clone))]
struct RetainedEpoch {
    edge: SelectedRtpEdge,
    phone: CutOwner,
    candidate: std::sync::Weak<Connection>,
    role: connect_store::SessionLifetime,
    expires: chrono::DateTime<chrono::Utc>,
    publication: PeerCutPublication,
}
impl PacketEpoch for RetainedEpoch {
    fn current(&self) -> bool {
        self.publication.is_published()
            && chrono::Utc::now() < self.expires
            && self.phone.epoch.current()
            && self.role.publication_direction_current()
            && !self.edge.source.is_retired()
            && !self.edge.target.is_retired()
            && self.candidate.upgrade().is_some_and(|native| {
                !native.physical_retirement.peer_ended()
                    && native.origin.runtime_successor_current() == Some(true)
            })
    }
}

struct RetainedLease {
    #[cfg(feature = "test-support")]
    counters: [std::sync::atomic::AtomicUsize; 2],
    owner: MediaOwner,
    principal: AuthenticatedPrincipal,
    source: Membership,
    epoch: Arc<RetainedEpoch>,
}

struct RetainedPublisher {
    owner: MediaOwner,
    epoch: Arc<RetainedEpoch>,
}

impl MediaAuthorityLease for RetainedPublisher {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.epoch.expires)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}
impl MediaAuthorityLease for RetainedLease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.epoch.expires)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}

pub(in crate::canonical_media) struct RetainedProgramme {
    into: Arc<RetainedLease>,
    out: Arc<RetainedLease>,
    publish: Arc<RetainedPublisher>,
}
impl RetainedProgramme {
    #[cfg(feature = "test-support")]
    pub(in crate::canonical_media) fn check_publisher_limits(
        &self,
        scope: &MediaScope<'_>,
        port: &SelectedRtpPort,
        other: &ConnectionId,
    ) {
        let binding = &port.binding;
        let transport = port.transport;
        let publisher = self
            .publish(scope, transport, binding)
            .expect("live SIP direction");
        assert!(!publisher.authority().may_control && !publisher.authority().may_route_source);
        assert_ne!(other, &self.into.epoch.edge.target.connection);
        let mut changed = binding.clone();
        changed.generation ^= 1;
        assert!(self.publish(scope, transport, &changed).is_err());
        changed = binding.clone();
        changed.stream_local_id ^= 1;
        assert!(self.publish(scope, transport, &changed).is_err());
        let source = MediaSource {
            conversation: scope.conversation.clone(),
            session: scope.session.clone(),
            connection: scope.connection.clone(),
            participant: self.publish.owner.member.participant().clone(),
            membership_epoch: self.publish.owner.member.epoch(),
            connection_generation: binding.connection_generation,
            logical_id: binding.negotiated.requested.logical_id.clone(),
            transport_id: binding.transport_id.clone(),
            stream_generation: binding.generation,
        };
        let foreign = MediaScope {
            conversation: scope.conversation,
            session: scope.session,
            connection: other,
            principal: &self.into.principal,
            purpose: MediaPurpose::Receive { source: &source },
        };
        let target = &self.into.epoch.edge.target;
        assert!(self
            .admit(&foreign, target.transport, &target.binding)
            .is_none());
        assert!(self.publish(&foreign, transport, binding).is_err());
        let mut expired = self.publish.epoch.as_ref().clone();
        expired.expires = chrono::Utc::now();
        let expired = Self {
            into: self.into.clone(),
            out: self.out.clone(),
            publish: Arc::new(RetainedPublisher {
                owner: self.publish.owner.clone(),
                epoch: Arc::new(expired),
            }),
        };
        assert!(expired.publish(scope, transport, binding).is_err());
    }

    /// One exact signed sender may still have an independent SIP receiver.
    /// Every egress continues to require its own live packet lease.
    pub(in crate::canonical_media) fn publish(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Admit {
        let lease = &self.publish;
        let source = &lease.epoch.edge.source;
        if !matches!(scope.purpose, MediaPurpose::Publish)
            || scope.connection != &source.connection
            || scope.connection != lease.owner.connection.connection()
            || scope.session != lease.owner.presence.session()
            || scope.conversation != lease.owner.member.conversation()
            || !same_credential(scope.principal, &self.out.principal)
            || !source.matches(transport, binding)
            || !lease.epoch.current()
        {
            return Err(StreamControlError::Authority);
        }
        Ok(lease.clone())
    }

    #[cfg(feature = "test-support")]
    pub(in crate::canonical_media) fn evidence(&self) -> serde_json::Value {
        let inspect = |leg: &RetainedLease| {
            let epoch = &leg.epoch;
            serde_json::json!({
                "matched":leg.counters[0].load(std::sync::atomic::Ordering::Relaxed),
                "admitted":leg.counters[1].load(std::sync::atomic::Ordering::Relaxed),
                "live":epoch.current(),
                "publisher":epoch.phone.epoch.current(),
                "published":epoch.publication.is_published(),
                "role":epoch.role.publication_direction_current(),
                "retired":[epoch.edge.source.is_retired(),epoch.edge.target.is_retired()],
                "candidate":epoch.candidate.upgrade().map(|c|
                    (c.origin.runtime_successor_current(),c.physical_retirement.peer_ended())),
            })
        };
        serde_json::json!({"from_phone":inspect(&self.out),"to_phone":inspect(&self.into)})
    }

    /// The direction between these two lines, whatever its state.
    fn direction(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
    ) -> Option<&Arc<RetainedLease>> {
        let MediaPurpose::Receive { source } = &scope.purpose else {
            return None;
        };
        let lease = if transport == Transport::Sip {
            &self.into
        } else {
            &self.out
        };
        let edge = &lease.epoch.edge;
        (&edge.target.connection == scope.connection && edge.source.connection == source.connection)
            .then_some(lease)
    }

    pub(in crate::canonical_media) fn concerns(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
    ) -> bool {
        self.direction(scope, transport).is_some()
    }

    pub(in crate::canonical_media) fn admit(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<Admit> {
        let MediaPurpose::Receive { source } = &scope.purpose else {
            return None;
        };
        let lease = self.direction(scope, transport)?;
        let edge = &lease.epoch.edge;
        #[cfg(feature = "test-support")]
        lease.counters[0].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if scope.conversation != lease.owner.member.conversation()
            || scope.session != lease.owner.presence.session()
            || !same_credential(scope.principal, &lease.principal)
            || source.conversation != *lease.source.conversation()
            || source.session != *scope.session
            || source.participant != *lease.source.participant()
            || source.membership_epoch != lease.source.epoch()
            || !edge.source.matches_source(source)
            || !edge.target.matches(transport, binding)
            || !lease.epoch.current()
        {
            return Some(Err(StreamControlError::Authority));
        }
        #[cfg(feature = "test-support")]
        lease.counters[1].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(Ok(lease.clone()))
    }
}
