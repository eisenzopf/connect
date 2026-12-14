//! Currentness inside the managed cut. Resolve registry entries, physical
//! owners and principals before Core acquires final guards. The callbacks
//! below use only pinned resources and revocable in-memory witnesses.
use super::{owner_continuation::Invocation, owner_start::Start, *};
use crate::session_runtime::replace_participant_control::HeldPhase;
use rvoip_core::orchestrator::participant_control::{
    ManagedAttemptBinding, ParticipantReplacementScope, PeerCutPublication, ReplacementFinalCurrent,
};
use rvoip_core::staged_streams::{MediaParticipantSource, StreamController};
use tokio_util::sync::CancellationToken;

pub(super) struct Current<'a> {
    invocation: &'a Invocation,
    start: &'a Start,
    attempt: ManagedAttemptBinding<'a>,
    resources: &'a FinalResourceBank,
    publication: &'a PeerCutPublication,
    cancelled: CancellationToken,
    owners: BTreeMap<ConnectionId, MediaOwner>,
    principals: BTreeMap<ConnectionId, AuthenticatedPrincipal>,
}

impl<'a> Current<'a> {
    pub(super) fn capture(
        invocation: &'a Invocation,
        attempt: ManagedAttemptBinding<'a>,
        resources: &'a FinalResourceBank,
        publication: &'a PeerCutPublication,
    ) -> ControlResult<Self> {
        let start = &invocation.started()?.start;
        if attempt.record != start.record
            || !matches!(invocation.phase, HeldPhase::Commit(_))
            || publication.is_published()
        {
            return Err(StreamControlError::Authority);
        }
        let mut owners = BTreeMap::new();
        let mut principals = BTreeMap::new();
        for id in resources.connections() {
            let principal = if id == &invocation.root.candidate {
                &start.principal
            } else {
                &invocation.entry(id)?.principal
            };
            owners.insert(id.clone(), invocation.owner(id)?);
            principals.insert(id.clone(), principal.clone());
        }
        let cancelled = invocation
            .root
            .prepared
            .get()
            .ok_or(StreamControlError::Authority)?
            .cancellation();
        Ok(Self {
            invocation,
            start,
            attempt,
            resources,
            publication,
            cancelled,
            owners,
            principals,
        })
    }

    fn current(&self, attempt: ManagedAttemptBinding<'_>) -> bool {
        let root = &self.invocation.root;
        let now = chrono::Utc::now();
        attempt.record == self.attempt.record
            && attempt.attempt_id == self.attempt.attempt_id
            && attempt.effect_id == self.attempt.effect_id
            && !self.publication.is_published()
            && !self.cancelled.is_cancelled()
            && !root.cancel.is_cancelled()
            && tokio::time::Instant::now() < root.deadline
            && root.credential.actor.expires_at > now.timestamp()
            && root.controller.current()
            && !root.endpoint.withdrawn()
            && root.edges.remote_current()
            && root.edges.local_current()
            && root.video_selected()
            && !root.source.physical_retirement.peer_ended()
            && !root.retained.physical_retirement.peer_ended()
            && root.allocated.get().is_some_and(|target| {
                target.credentials.current()
                    && target.session.current()
                    && target
                        .physical
                        .upgrade()
                        .is_some_and(|p| !p.lifetime.is_cancelled())
            })
            && self
                .principals
                .values()
                .all(|p| p.expires_at.is_some_and(|expiry| now < expiry))
    }

    fn intent(&self, intent: &MediaControlIntent<'_>) -> bool {
        matches!((&self.invocation.phase, intent),
            (HeldPhase::Commit(expected), MediaControlIntent::DeviceReplacement {plan})
                if expected.media().audience().same_intent(plan))
    }

    fn owner_matches(&self, source: &MediaSource) -> bool {
        self.owners.get(&source.connection).is_some_and(|owner| {
            owner.member.conversation() == &source.conversation
                && owner.presence.session() == &source.session
                && owner.member.participant() == &source.participant
                && owner.member.epoch() == source.membership_epoch
                && owner.connection.connection() == &source.connection
                && owner.connection.generation() == source.connection_generation
        })
    }
}
impl ReplacementFinalCurrent for Current<'_> {
    fn peer_cut_publication(&self) -> ControlResult<Option<PeerCutPublication>> {
        if !self.current(self.attempt) {
            return Err(StreamControlError::Authority);
        }
        Ok(Some(self.publication.clone()))
    }

    fn is_current(
        &self,
        scope: &ParticipantReplacementScope<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt) && self.invocation.matches_role(scope, self.start)
    }

    fn media_is_current(
        &self,
        controller: &Arc<StreamController>,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt)
            && self.intent(intent)
            && matches!(scope.purpose, MediaPurpose::Control)
            && self.owners.get(scope.connection).is_some_and(|owner| {
                scope.conversation == owner.member.conversation()
                    && scope.session == owner.presence.session()
            })
            && self
                .principals
                .get(scope.connection)
                .is_some_and(|principal| {
                    rvoip_core::staged_streams::reliable_data::same_credential(
                        scope.principal,
                        principal,
                    )
                })
            && self
                .resources
                .control_current(scope.connection, controller, None)
    }
    fn source_is_current(
        &self,
        controller: &Arc<StreamController>,
        source: &MediaSource,
        intent: &MediaControlIntent<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt)
            && self.intent(intent)
            && self.owner_matches(source)
            && self.resources.source_current(controller, source, None)
    }
    fn participant_source_is_current(
        &self,
        controller: &Arc<StreamController>,
        source: &MediaParticipantSource,
        intent: &MediaControlIntent<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt)
            && self.intent(intent)
            && (source.medium == Medium::Audio
                || (source.medium == Medium::Video
                    && if source.connection == self.invocation.root.candidate {
                        self.invocation.root.publishes_video()
                    } else {
                        self.invocation.root.receives_video()
                    }))
            && self.owners.get(&source.connection).is_some_and(|owner| {
                owner.member.conversation() == &source.conversation
                    && owner.presence.session() == &source.session
                    && owner.member.participant() == &source.participant
                    && owner.member.identity() == &source.identity
                    && owner.member.epoch() == source.membership_epoch
                    && owner.connection.connection() == &source.connection
                    && owner
                        .member
                        .revalidate_principal(&source.principal, chrono::Utc::now())
                        .is_ok()
            })
            && self.resources.participant_current(controller, source, None)
    }
}
