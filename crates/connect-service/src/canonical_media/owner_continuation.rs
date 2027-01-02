//! Current per-phase authority for Core's private audio preparation.
//! Each call is bound to the same original, direction and physical owner.
use super::{owner_members, owner_move::NativeMove, owner_start::Started, *};
use crate::session_runtime::replace_participant_control::{HeldAuthority, HeldPhase};
use connect_media::replace::LiveRefusal;
use rvoip_core::{
    orchestrator::participant_control::{
        ControlResult as RoleResult, DeviceReplacementEndpointEvent, DeviceReplacementSignalScope,
        DeviceReplacementSignalSource, ParticipantControlError, ParticipantReplacementAuthority,
        ParticipantReplacementControl, ParticipantReplacementLease, ParticipantReplacementScope,
        ReplacementPhase,
    },
    staged_streams::{reliable_data::same_credential, MediaParticipantSource},
};

pub(super) struct Authority(pub(super) Weak<NativeMove>);

impl HeldAuthority for Authority {
    fn video(&self, worker: &tokio::runtime::Handle) -> Result<Option<()>, LiveRefusal> {
        self.0
            .upgrade()
            .ok_or(LiveRefusal::Stale)?
            .prepare_video(worker)
    }

    fn held(&self, phase: HeldPhase) -> Result<Box<dyn Any + Send + Sync>, LiveRefusal> {
        let root = self.0.upgrade().ok_or(LiveRefusal::Stale)?;
        let i = Invocation { root, phase };
        i.started().map_err(|_| LiveRefusal::Forbidden)?;
        // The preparation copies what the old device hears at this moment.
        if matches!(i.phase, HeldPhase::AudioPreroll { .. }) {
            let runtime = i.root.runtime.upgrade().ok_or(LiveRefusal::Stale)?;
            i.root
                .recapture_others(&runtime)
                .map_err(|_| LiveRefusal::Forbidden)?;
        }
        Ok(Box::new(i))
    }
}

#[derive(Clone)]
pub(super) struct Invocation {
    pub(super) root: Arc<NativeMove>,
    pub(super) phase: HeldPhase,
}

impl Invocation {
    fn preroll_stage(&self, stage: &'static str) {
        if matches!(self.phase, HeldPhase::AudioPreroll { .. }) && self.root.private.is_some() {
            if let Some(handle) = self.root.prepared.get() {
                tracing::debug!(target: "connect_service::session_runtime::replacement",
                    record = %handle.intent().operation_id, stage, "Closed-pair audio preparation");
            }
        }
    }
    pub(super) fn started(&self) -> ControlResult<&Started> {
        let root = &self.root;
        let deny = || StreamControlError::Authority;
        let runtime = root.current().map_err(denied)?;
        let saved = root.started.get().ok_or_else(deny)?;
        let allocated = root.allocated.get().ok_or_else(deny)?;
        let handle = root.prepared.get().ok_or_else(deny)?;
        if handle.is_committed()
            || handle.cancellation().is_cancelled()
            || !runtime.native_connection_live(&root.candidate)
            || allocated
                .physical
                .upgrade()
                .is_none_or(|p| p.lifetime.is_cancelled())
            || !runtime
                .replacer
                .get()
                .and_then(|r| r.native_plan(&saved.start.record))
                .is_some_and(|p| Arc::ptr_eq(&p, root))
        {
            return Err(deny());
        }
        Ok(saved)
    }

    pub(super) fn owner(&self, id: &ConnectionId) -> ControlResult<MediaOwner> {
        let start = &self.started()?.start;
        if id == &self.root.candidate {
            let (new, old) = start.owners()?;
            return start
                .activation
                .get()
                .ok_or(StreamControlError::NotReady)?
                .current_replacement(new, &old, &start.pending);
        }
        if self.root.source.names_phone(id) {
            return self.root.source.active();
        }
        if let Some(sip) = self.root.phone(id) {
            if matches!(self.phase, HeldPhase::Activate(_) | HeldPhase::Commit(_)) {
                return sip.control_owner();
            }
            return Ok(sip.phone.owner.clone());
        }
        owner_members::active(&*self.entry(id)?)
    }

    pub(super) fn entry(&self, id: &ConnectionId) -> ControlResult<Arc<Connection>> {
        if let Ok(incumbent) = self.root.incumbent(id) {
            return Ok(incumbent.clone());
        }
        // Applying an audience checks everyone in the call, and the audio and
        // video preparation everyone whom the old device hears or watches. No other phase may
        // answer for somebody whose device is not moving.
        let preparing = matches!(
            self.phase,
            HeldPhase::AudioPreroll { .. } | HeldPhase::VideoPreroll { .. }
        );
        if !matches!(self.phase, HeldPhase::Activate(_) | HeldPhase::Commit(_))
            && !(preparing && self.root.moves_others())
        {
            return Err(StreamControlError::Authority);
        }
        let runtime = self
            .root
            .runtime
            .upgrade()
            .ok_or(StreamControlError::Authority)?;
        let current = self.root.member(&runtime, id)?;
        // A private move answers only for the held remote that it captured,
        // which never becomes a member of the private programme.
        if self.root.private.as_ref().is_some_and(|pair| {
            !pair
                .held_controller(id)
                .is_some_and(|held| Arc::ptr_eq(held, &current))
        }) {
            return Err(StreamControlError::Authority);
        }
        Ok(current)
    }

    /// Pure scope check. This is also used while Core holds its final locks.
    pub(super) fn matches_role(
        &self,
        scope: &ParticipantReplacementScope<'_>,
        start: &super::owner_start::Start,
    ) -> bool {
        scope.intent == start.pending.intent()
            && same_credential(scope.principal, self.root.credential.principal())
            && scope.conversation.as_str() == start.target.connection.conversation_id
            && scope.session.as_str() == start.target.connection.session_id
            && match (&self.phase, scope.phase, scope.plan) {
                (HeldPhase::Attach, ReplacementPhase::Attach, None)
                | (HeldPhase::Activate(_), ReplacementPhase::Activate, None)
                | (HeldPhase::AudioPreroll { .. }, ReplacementPhase::Preroll, None)
                | (HeldPhase::VideoPreroll { .. }, ReplacementPhase::Preroll, None)
                | (HeldPhase::ReserveVideo, ReplacementPhase::ReserveVideo, None) => true,
                (HeldPhase::BridgeVideo(expected), ReplacementPhase::BridgeVideo, Some(plan))
                | (HeldPhase::WarmVideo(expected), ReplacementPhase::WarmVideo, Some(plan))
                | (HeldPhase::FreezeVideo(expected), ReplacementPhase::FreezeVideo, Some(plan))
                | (HeldPhase::Commit(expected), ReplacementPhase::Commit, Some(plan)) => {
                    expected.media().audience().same_intent(plan.audience())
                }
                _ => false,
            }
    }

    pub(super) fn role_control(
        &self,
        policy: &Policy,
        scope: &ParticipantReplacementScope<'_>,
    ) -> RoleResult<ParticipantReplacementControl> {
        let active = self
            .started()
            .map_err(|_| ParticipantControlError::Authority)?;
        if !std::ptr::eq(policy, Arc::as_ptr(&active.start.policy)) {
            return Err(ParticipantControlError::Authority);
        }
        self.current(scope)?;
        ParticipantReplacementControl::new(
            Box::new(self.clone()),
            self.root.cancel.clone(),
            self.root.deadline,
        )
    }

    pub(super) fn media_control(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        self.preroll_stage("candidate-control");
        let active = self.started()?;
        let candidate = scope.connection == &self.root.candidate;
        let valid = match (&self.phase, intent) {
            (
                HeldPhase::VideoPreroll {
                    request: original,
                    expected_revision,
                },
                MediaControlIntent::PrepareReplacementVideo {
                    source,
                    expected,
                    request,
                },
            ) => {
                candidate
                    && self.root.video_selected()
                    && source.as_str() == self.root.source.origin.runtime_connection_id()
                    && expected == expected_revision
                    && *request == original
            }
            (
                HeldPhase::Commit(planned)
                | HeldPhase::BridgeVideo(planned)
                | HeldPhase::WarmVideo(planned)
                | HeldPhase::FreezeVideo(planned),
                MediaControlIntent::DeviceReplacement { plan },
            ) => planned.media().audience().same_intent(plan),
            (HeldPhase::Attach, MediaControlIntent::PreparePrivateAudio { expected, .. }) => {
                candidate && *expected == 2
            }
            (HeldPhase::Activate(planned), MediaControlIntent::AudioAudience { plan }) => {
                planned.same_intent(plan)
            }
            (
                HeldPhase::AudioPreroll { expected_revision },
                MediaControlIntent::PrepareReplacementAudio { source, expected },
            ) => {
                candidate
                    && source.as_str() == self.root.source.origin.runtime_connection_id()
                    && expected == expected_revision
            }
            _ => false,
        };
        if !valid || !std::ptr::eq(policy, Arc::as_ptr(&active.start.policy)) {
            return Err(StreamControlError::Authority);
        }
        let entry;
        let principal = if candidate {
            &active.start.principal
        } else if self.root.source.names_phone(scope.connection) {
            &self.root.source.principal
        } else if let Some(sip) = self.root.phone(scope.connection) {
            &sip.phone.principal
        } else {
            entry = self.entry(scope.connection)?;
            &entry.principal
        };
        let owner = self.owner(scope.connection)?;
        owner_members::require_scope(scope, &owner, principal)?;
        self.preroll_stage("candidate-authorized");
        MediaControl::new(
            Box::new(Held {
                invocation: self.clone(),
                target: scope.connection.clone(),
                owner,
            }),
            self.root.cancel.clone(),
            self.root.deadline,
        )
    }

    pub(super) fn signal(
        &self,
        policy: &Policy,
        scope: &DeviceReplacementSignalScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let start = &self.started()?.start;
        let DeviceReplacementSignalSource::NativePeer(peer) = scope.source else {
            return Err(StreamControlError::Authority);
        };
        if !std::ptr::eq(policy, Arc::as_ptr(&start.policy))
            || !matches!(self.phase, HeldPhase::Signal)
            || !matches!(scope.event, DeviceReplacementEndpointEvent::MediaObserved)
            || !self
                .root
                .allocated
                .get()
                .is_some_and(|a| Weak::ptr_eq(&a.peer, &Arc::downgrade(peer)))
            || scope.pending.intent() != start.pending.intent()
            || scope.pending.binding().connection() != &self.root.candidate
            || scope.pending.generation() != start.pending.generation()
            || scope.conversation.as_str() != start.target.connection.conversation_id
            || scope.session.as_str() != start.target.connection.session_id
            || !same_credential(scope.principal, &start.principal)
            || scope
                .target_principal
                .is_none_or(|p| !same_credential(p, &start.principal))
        {
            return Err(StreamControlError::Authority);
        }
        Ok(Box::new(Held {
            invocation: self.clone(),
            target: self.root.candidate.clone(),
            owner: self.owner(&self.root.candidate)?,
        }))
    }
}

impl ParticipantReplacementLease for Invocation {
    fn current(
        &self,
        scope: &ParticipantReplacementScope<'_>,
    ) -> RoleResult<ParticipantReplacementAuthority> {
        let refuse = || ParticipantControlError::Authority;
        let active = self.started().map_err(|_| refuse())?;
        let start = &active.start;
        let controller = self.root.credential.principal();
        if !self.matches_role(scope, start) {
            return Err(refuse());
        }
        // Preserve a transient metadata refusal until the caller holding the
        // unconsumed token can register for the exact release notification.
        let owner = self.owner(&self.root.candidate)?;
        Ok(ParticipantReplacementAuthority {
            actor: current_member(controller, &self.root.source.original_view.session)
                .map_err(|_| refuse())?,
            target: owner.member,
            endpoint: owner.endpoint,
            may_send_audio: start.target.presence_role != "observer"
                && owner.send_media.contains(&Medium::Audio),
            may_receive_audio: owner.receive_media.contains(&Medium::Audio),
        })
    }
}

struct Held {
    invocation: Invocation,
    target: ConnectionId,
    owner: MediaOwner,
}

impl Held {
    fn receive(&self, source: &ConnectionId, medium: Medium) -> ControlResult<Box<MediaOwner>> {
        let root = &self.invocation.root;
        let runtime = root.current().map_err(denied)?;
        if !root.hearing_member(source)
            || !root.hearing_member(&self.target)
            || !matches!(medium, Medium::Audio | Medium::Video)
            || (medium == Medium::Video && root.video.is_none())
        {
            return Err(StreamControlError::Authority);
        }
        self.invocation.preroll_stage("source-member");
        root.hears(&runtime, source, &self.target, medium)?;
        self.invocation.preroll_stage("source-selected");
        let mut target = self.invocation.owner(&self.target)?;
        target.may_route_source = true;
        Ok(Box::new(target))
    }
}

impl MediaAuthorityLease for Held {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        self.invocation.owner(&self.target).map(Box::new)
    }
    fn control_receive(&self, source: &MediaSource) -> ControlResult<Box<MediaOwner>> {
        let i = &self.invocation;
        i.preroll_stage("source-descriptor");
        let medium = if source.connection == i.root.candidate {
            let owner = i.owner(&source.connection)?;
            let start = &i.started()?.start;
            if source.conversation != *owner.member.conversation()
                || source.session != *owner.presence.session()
                || source.participant != *owner.member.participant()
                || source.membership_epoch != owner.member.epoch()
                || source.connection_generation != owner.connection.generation()
            {
                return Err(StreamControlError::Authority);
            }
            start
                .plan
                .selected()
                .iter()
                .find(|s| {
                    s.requested.logical_id == source.logical_id
                        && allows(&start.target, s.requested.medium, &s.format)
                })
                .ok_or(StreamControlError::Authority)?
                .requested
                .medium
        } else if i.root.source.names_phone(&source.connection) {
            if !i.root.source.phone_stream(source) {
                return Err(StreamControlError::Authority);
            }
            Medium::Audio
        } else if let Some(sip) = i.root.phone(&source.connection) {
            if !sip.source(source) {
                return Err(StreamControlError::Authority);
            }
            Medium::Audio
        } else {
            // owner() checks both incumbents' current lifetimes and
            // membership. receive() checks the selected edge.
            let entry = i.entry(&source.connection)?;
            owner_members::published_medium(source, &entry, &i.owner(&source.connection)?)?
        };
        i.preroll_stage("source-authorized");
        let result = self.receive(&source.connection, medium)?;
        i.preroll_stage("edge-authorized");
        Ok(result)
    }

    fn control_listens_only(&self, source: &MediaParticipantSource) -> ControlResult<Option<u64>> {
        let root = &self.invocation.root;
        // Anyone who does not match goes on to the ordinary grant.
        if !root.hearing_member(&source.connection)
            || !root.hearing_member(&self.target)
            || (self.participant(source).is_err() && self.prepared_for(source).is_err())
        {
            return Ok(None);
        }
        Ok(root.listens_only(source))
    }

    fn control_participant_receive(
        &self,
        source: &MediaParticipantSource,
    ) -> ControlResult<Box<MediaOwner>> {
        self.participant(source)?;
        self.receive(&source.connection, source.medium)
    }
}

impl Held {
    /// Somebody else in the call whom the old device had chosen, asked about
    /// while the new device's audio is prepared. This names them and grants
    /// nothing: that phase answers for no third person otherwise.
    fn prepared_for(&self, source: &MediaParticipantSource) -> ControlResult<()> {
        let root = &self.invocation.root;
        if !matches!(self.invocation.phase, HeldPhase::AudioPreroll { .. }) {
            return Err(StreamControlError::Authority);
        }
        let runtime = root.current().map_err(denied)?;
        let entry = root.member(&runtime, &source.connection)?;
        owner_members::require_participant(source, &owner_members::active(&entry)?)
    }

    fn participant(&self, source: &MediaParticipantSource) -> ControlResult<()> {
        let origin = self.invocation.owner(&source.connection)?;
        if self.invocation.root.source.names_phone(&source.connection) {
            if !self.invocation.root.source.phone_participant(source) {
                return Err(StreamControlError::Authority);
            }
        } else if let Some(sip) = self.invocation.root.phone(&source.connection) {
            // SIP signs for this installed call on behalf of its exact party.
            if !sip.participant_source(source) {
                return Err(StreamControlError::Authority);
            }
        } else {
            owner_members::require_participant(source, &origin)?;
        }
        Ok(())
    }
}
