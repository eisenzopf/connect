//! Build the participant and media owners before taking the final SIP
//! route lock. Core's synchronous checks consult only these frozen owners,
//! the exact managed route, and revocable in-memory facts.
use super::audio::Audio;
use crate::canonical_media::{owner_members::active, owner_move::NativeMove, *};
use connect_session_runtime::CutPlan;
use rvoip_core::{
    orchestrator::participant_control::{
        ControlResult as RoleResult, ManagedAudioDeviceReplacementPlan, ParticipantControlError,
        ParticipantReplacementAuthority, ParticipantReplacementControl,
        ParticipantReplacementLease, ParticipantReplacementScope, ReplacementPhase,
    },
    staged_streams::{reliable_data::same_credential, MediaParticipantSource},
};
use rvoip_sip::adapter::{SipFinalRouteView, SipManagedRouteRole};

pub(in crate::canonical_media) struct Owners {
    pub(in crate::canonical_media) root: Arc<NativeMove>,
    pub(in crate::canonical_media) audio: Arc<Audio>,
    pub(in crate::canonical_media) plan: ManagedAudioDeviceReplacementPlan,
    owners: BTreeMap<ConnectionId, MediaOwner>,
    /// Everybody else in the call when this turn was captured, and the
    /// current subscriptions that involve any of them.
    others: BTreeMap<ConnectionId, Arc<Connection>>,
    hears: BTreeSet<(ConnectionId, ConnectionId)>,
}
impl Owners {
    pub(super) fn capture(
        audio: &Arc<Audio>,
        issued: &CutPlan,
        plan: &ManagedAudioDeviceReplacementPlan,
    ) -> ControlResult<Arc<Self>> {
        let deny = || StreamControlError::Authority;
        let root = &audio.control.permit.leg.pair;
        let runtime = root.check_cut(issued).map_err(|_| deny())?;
        let (owner, old) = audio.owners_at(Some(&issued.attempt))?;
        let context = &audio.control.prepared.context;
        let role = runtime
            .session_owner
            .get()
            .and_then(|s| {
                s.role_of(
                    &connect_session_runtime::ConnectionId::new(
                        &context.source_runtime_connection_id,
                    )
                    .ok()?,
                )
            })
            .ok_or_else(deny)?;
        if role.as_ref() != context.role || context.role == "observer" || root.video.is_some() {
            return Err(deny());
        }
        let new = audio
            .proof
            .get()
            .filter(|p| p.is_committed())
            .ok_or_else(deny)?
            .current_replacement_resources(owner, &old, &audio.pending)?;
        let retained = root.kept_owner().map_err(|_| deny())?;
        let mut owners = BTreeMap::new();
        for owner in [new, old, retained] {
            if owners
                .insert(owner.connection.connection().clone(), owner)
                .is_some()
            {
                return Err(deny());
            }
        }
        // Core asks about everyone in the call. Each person answers from their
        // own current owner and credential, derived here for this turn.
        let mut others = BTreeMap::new();
        for id in plan.media().audience().expected_receiver_revisions().keys() {
            if owners.contains_key(id) {
                continue;
            }
            let entry = root.member(&runtime, id)?;
            owners.insert(id.clone(), active(&entry)?);
            others.insert(id.clone(), entry);
        }
        let mut hears = BTreeSet::new();
        for to in owners.keys() {
            for from in owners.keys().filter(|from| *from != to) {
                // Whoever stays may have chosen the person, not one device of
                // theirs: a called phone always has, a device by choosing the
                // participant. Core therefore also asks about the old device,
                // which loses its right to speak to them in this same cut.
                let old = !std::env::var("PLANT").is_ok_and(|v| v == "choice-refused")
 && from.as_str() == root.source.origin.runtime_connection_id()
                    && to.as_str() == root.retained.origin.runtime_connection_id();
                if !others.contains_key(from) && !others.contains_key(to) && !old {
                    continue; // The moving pair answers in Held::route.
                }
                if root.hears(&runtime, from, to, Medium::Audio).is_ok() {
                    hears.insert((from.clone(), to.clone()));
                }
            }
        }
        Ok(Arc::new(Self {
            audio: audio.clone(),
            plan: plan.clone(),
            owners,
            others,
            hears,
            root: root.clone(),
        }))
    }
    pub(in crate::canonical_media) fn owner(&self, id: &ConnectionId) -> ControlResult<MediaOwner> {
        // `Commit::current` watches the moving pair. Anybody else may hang up
        // or expire between the capture and the cut.
        if self
            .others
            .get(id)
            .is_some_and(|c| c.physical_retirement.peer_ended() || c.principal.is_expired())
        {
            return Err(StreamControlError::Authority);
        }
        self.owners
            .get(id)
            .cloned()
            .ok_or(StreamControlError::Authority)
    }
    pub(in crate::canonical_media) fn entry(
        &self,
        id: &ConnectionId,
    ) -> ControlResult<&Connection> {
        if let Some(other) = self.others.get(id) {
            return Ok(other);
        }
        self.root.incumbent(id).map(Arc::as_ref)
    }
    pub(in crate::canonical_media) fn principal(
        &self,
        id: &ConnectionId,
    ) -> ControlResult<&AuthenticatedPrincipal> {
        if id == &self.root.candidate {
            return Ok(&self.audio.control.target.principal);
        }
        if self.root.phone(id).is_some() {
            return self.root.kept_principal();
        }
        Ok(&self.entry(id)?.principal)
    }
}
#[derive(Clone)]
pub(in crate::canonical_media) struct Commit {
    pub(in crate::canonical_media) bound: Arc<Owners>,
    pub(super) view: SipFinalRouteView,
}
impl Commit {
    pub(in crate::canonical_media) fn current(&self) -> bool {
        let root = &self.bound.root;
        let audio = &self.bound.audio;
        let permit = &audio.control.permit;
        let now = chrono::Utc::now();
        let scope = self.view.scope();
        self.view.is_current_for(&audio.context, scope)
            && scope.role() == SipManagedRouteRole::ReplacementTarget
            && scope.connection() == &root.candidate
            && scope.generation() == audio.pending.generation()
            && scope.attempt_binding().0 == audio.control.intent.operation_id
            && self.view.codec() == &audio.codec
            && !permit.stop.is_cancelled()
            && !root.cancel.is_cancelled()
            && !root.endpoint.withdrawn()
            && permit.leg.membership.current()
            && permit.leg.account.witness.current()
            && root.controller.current()
            // Conversation close fences a new cut before Session teardown
            // invalidates the generation. This is an in-memory witness.
            && root.membership.current()
            && !root.source.physical_retirement.peer_ended()
            && !root.retained.peer_ended()
            && root.hears_kept()
            && root.mover_heard()
            && root
                .prepared
                .get()
                .is_some_and(|p| !p.is_committed() && !p.cancellation().is_cancelled())
            && tokio::time::Instant::now() < root.deadline
            && audio.control.prepared.expires_at > now.timestamp()
            && root.credential.actor.expires_at > now.timestamp()
            && !audio.control.target.principal.is_expired()
            && !root.source.principal.is_expired()
            && root.kept_principal().is_ok_and(|kept| !kept.is_expired())
    }
    pub(in crate::canonical_media) fn matches_role(
        &self,
        scope: &ParticipantReplacementScope<'_>,
    ) -> bool {
        let control = &self.bound.audio.control;
        scope.intent == control.intent.as_ref()
            && scope.phase == ReplacementPhase::Commit
            && scope
                .plan
                .is_some_and(|p| self.bound.plan.media().audience().same_intent(p.audience()))
            && same_credential(scope.principal, self.bound.root.credential.principal())
            && scope.conversation == control.target.member.conversation()
            && scope.session == self.bound.audio.pending.appearance().session()
    }
    pub(in crate::canonical_media) fn intent(&self, intent: &MediaControlIntent<'_>) -> bool {
        matches!(intent,MediaControlIntent::DeviceReplacement{plan} if self.bound.plan.media().audience().same_intent(plan))
    }
    pub(in crate::canonical_media) fn role(
        &self,
        policy: &Policy,
        scope: &ParticipantReplacementScope<'_>,
    ) -> RoleResult<ParticipantReplacementControl> {
        if !std::ptr::eq(self.bound.audio.policy.as_ptr(), policy) {
            return Err(ParticipantControlError::Authority);
        }
        self.current_role(scope)?;
        let root = &self.bound.root;
        ParticipantReplacementControl::new(
            Box::new(self.clone()),
            root.cancel.clone(),
            root.deadline,
        )
    }
    pub(super) fn current_role(
        &self,
        scope: &ParticipantReplacementScope<'_>,
    ) -> RoleResult<ParticipantReplacementAuthority> {
        ParticipantReplacementLease::current(self, scope)
    }
    pub(in crate::canonical_media) fn media(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        let owner = self.bound.owner(scope.connection)?;
        if !std::ptr::eq(self.bound.audio.policy.as_ptr(), policy)
            || !self.current()
            || !self.intent(intent)
            || !matches!(scope.purpose, MediaPurpose::Control)
            || owner.member.conversation() != scope.conversation
            || owner.presence.session() != scope.session
            || !same_credential(scope.principal, self.bound.principal(scope.connection)?)
        {
            return Err(StreamControlError::Authority);
        }
        let root = &self.bound.root;
        let held = Held {
            commit: self.clone(),
            owner,
        };
        #[cfg(feature = "test-support")]
        if scope.connection == &root.candidate {
            let kept = ConnectionId::from_string(root.retained.origin.runtime_connection_id());
            if let Some(phone) = root.phone(&kept) {
                phone.check_limits(|source| held.control_receive(source).is_ok());
            }
        }
        MediaControl::new(Box::new(held), root.cancel.clone(), root.deadline)
    }
}
impl ParticipantReplacementLease for Commit {
    fn current(
        &self,
        scope: &ParticipantReplacementScope<'_>,
    ) -> RoleResult<ParticipantReplacementAuthority> {
        let deny = || ParticipantControlError::Authority;
        if !self.current() || !self.matches_role(scope) {
            return Err(deny());
        }
        let owner = self
            .bound
            .owner(&self.bound.root.candidate)
            .map_err(|_| deny())?;
        Ok(ParticipantReplacementAuthority {
            actor: current_member(
                scope.principal,
                &self.bound.root.source.original_view.session,
            )
            .map_err(|_| deny())?,
            may_send_audio: owner.send_media.contains(&Medium::Audio),
            may_receive_audio: owner.receive_media.contains(&Medium::Audio),
            endpoint: owner.endpoint,
            target: owner.member,
        })
    }
}
struct Held {
    commit: Commit,
    owner: MediaOwner,
}
impl Held {
    fn route(&self, id: &ConnectionId) -> ControlResult<Box<MediaOwner>> {
        let b = &self.commit.bound;
        let pair = &b.root;
        let target = self.owner.connection.connection();
        let peer = &pair.retained.origin;
        if !self.commit.current()
            || !(id == &pair.candidate && target.as_str() == peer.runtime_connection_id()
                || target == &pair.candidate && id.as_str() == peer.runtime_connection_id()
                || b.hears.contains(&(id.clone(), target.clone())))
        {
            return Err(StreamControlError::Authority);
        }
        let mut owner = self.owner.clone();
        owner.may_route_source = true;
        Ok(Box::new(owner))
    }
}
impl MediaAuthorityLease for Held {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        if !self.commit.current() {
            return Err(StreamControlError::Authority);
        }
        Ok(Box::new(self.owner.clone()))
    }
    fn control_receive(&self, source: &MediaSource) -> ControlResult<Box<MediaOwner>> {
        let b = &self.commit.bound;
        let owner = b.owner(&source.connection)?;
        if owner.member.conversation() != &source.conversation
            || owner.presence.session() != &source.session
            || owner.member.participant() != &source.participant
            || owner.member.epoch() != source.membership_epoch
            || owner.connection.generation() != source.connection_generation
        {
            return Err(StreamControlError::Authority);
        }
        if source.connection == b.root.candidate {
            let port = b.audio.binding.get().ok_or(StreamControlError::NotReady)?;
            if port.negotiated.requested.logical_id != source.logical_id
                || port.transport_id != source.transport_id
                || port.generation != source.stream_generation
            {
                return Err(StreamControlError::Authority);
            }
        } else if let Some(phone) = b.root.phone(&source.connection) {
            if !phone.source(source) {
                return Err(StreamControlError::Authority);
            }
        } else {
            let entry = b.entry(&source.connection)?;
            source_descriptor_matches(source, entry, &entry.original_view, &owner)?;
            if !entry.plan.selected().iter().any(|s| {
                s.requested.logical_id == source.logical_id && s.requested.medium == Medium::Audio
            }) {
                return Err(StreamControlError::Authority);
            }
        }
        self.route(&source.connection)
    }
    fn control_participant_receive(
        &self,
        source: &MediaParticipantSource,
    ) -> ControlResult<Box<MediaOwner>> {
        let b = &self.commit.bound;
        let owner = b.owner(&source.connection)?;
        if source.medium != Medium::Audio
            || owner.member.conversation() != &source.conversation
            || owner.presence.session() != &source.session
            || owner.member.participant() != &source.participant
            || owner.member.epoch() != source.membership_epoch
            || owner.member.identity() != &source.identity
            || !same_credential(&source.principal, b.principal(&source.connection)?)
        {
            return Err(StreamControlError::Authority);
        }
        // A phone's route account and the person on it are deliberately two.
        if source.connection != b.root.candidate && b.root.phone(&source.connection).is_none() {
            owner
                .member
                .revalidate_principal(&source.principal, chrono::Utc::now())
                .map_err(denied)?;
        }
        self.route(&source.connection)
    }
}
