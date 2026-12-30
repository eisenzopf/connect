//! Currentness inside the managed cut. Resolve registry entries, physical
//! owners and principals before Core acquires final guards. The callbacks
//! below use only pinned resources and revocable in-memory witnesses.
use super::{owner_continuation::Invocation, owner_program::Pair, owner_start::Start, *};
use crate::session_runtime::replace_participant_control::HeldPhase;
use rvoip_core::orchestrator::participant_control::{
    ManagedAttemptBinding, ParticipantReplacementScope, PeerCutPublication, ReplacementFinalCurrent,
};
use rvoip_core::staged_streams::{MediaParticipantSource, StreamController};
use tokio_util::sync::CancellationToken;

use super::owner_telephone::commit::Commit;
use rvoip_sip::adapter::SipCurrentMediaRoute;

enum Adapter<'a> {
    Native {
        invocation: &'a Invocation,
        start: &'a Start,
        source: Option<&'a SipCurrentMediaRoute<'a>>,
    },
    Telephone {
        invocation: &'a Commit,
        route: &'a SipCurrentMediaRoute<'a>,
    },
}
pub(super) struct Current<'a> {
    adapter: Adapter<'a>,
    attempt: ManagedAttemptBinding<'a>,
    resources: &'a FinalResourceBank,
    pair: &'a Pair,
    cancelled: CancellationToken,
    owners: BTreeMap<ConnectionId, MediaOwner>,
    principals: BTreeMap<ConnectionId, AuthenticatedPrincipal>,
    /// The rights of everybody else who is carried along, still held.
    proofs: &'a [NativeMediaRead],
}

impl<'a> Current<'a> {
    pub(super) fn capture(
        invocation: &'a Invocation,
        attempt: ManagedAttemptBinding<'a>,
        resources: &'a FinalResourceBank,
        pair: &'a Pair,
        proofs: &'a [NativeMediaRead],
        source: Option<&'a SipCurrentMediaRoute<'a>>,
    ) -> ControlResult<Self> {
        let start = &invocation.started()?.start;
        match (invocation.root.source.phone(), source) {
            (Some(line), Some(proof))
                if proof.is_current()
                    && proof.scope().attempt_binding()
                        == (attempt.record, attempt.attempt_id, attempt.effect_id)
                    && proof.scope().role()
                        == rvoip_sip::adapter::SipManagedRouteRole::ReplacementSource
                    && proof.scope().connection() == line.connection()
                    && proof.scope().generation() == line.generation
                    && proof.codec() == &line.codec => {}
            (None, None) => {}
            _ => return Err(StreamControlError::Authority),
        }
        if attempt.record != start.record
            || !matches!(invocation.phase, HeldPhase::Commit(_))
            || !pair.pending()
        {
            return Err(StreamControlError::Authority);
        }
        let mut owners = BTreeMap::new();
        let mut principals = BTreeMap::new();
        for id in resources.connections() {
            let principal = if id == &invocation.root.candidate {
                start.principal.clone()
            } else if invocation.root.source.names_phone(id) {
                invocation.root.source.principal.clone()
            } else if let Some(sip) = invocation.root.phone(id) {
                sip.phone.principal.clone()
            } else {
                invocation.entry(id)?.principal.clone()
            };
            owners.insert(id.clone(), invocation.owner(id)?);
            principals.insert(id.clone(), principal);
        }
        let cancelled = invocation
            .root
            .prepared
            .get()
            .ok_or(StreamControlError::Authority)?
            .cancellation();
        Ok(Self {
            adapter: Adapter::Native {
                invocation,
                start,
                source,
            },
            attempt,
            resources,
            pair,
            cancelled,
            owners,
            principals,
            proofs,
        })
    }

    pub(super) fn telephone(
        invocation: &'a Commit,
        route: &'a SipCurrentMediaRoute<'a>,
        attempt: ManagedAttemptBinding<'a>,
        resources: &'a FinalResourceBank,
        pair: &'a Pair,
    ) -> ControlResult<Self> {
        let bound = &invocation.bound;
        if route.scope().attempt_binding()
            != (attempt.record, attempt.attempt_id, attempt.effect_id)
            || !route.is_current()
            || !invocation.current()
            || !pair.pending()
        {
            return Err(StreamControlError::Authority);
        }
        let mut owners = BTreeMap::new();
        let mut principals = BTreeMap::new();
        for id in resources.connections() {
            owners.insert(id.clone(), bound.owner(id)?);
            principals.insert(id.clone(), bound.principal(id)?.clone());
        }
        Ok(Self {
            adapter: Adapter::Telephone { invocation, route },
            attempt,
            resources,
            pair,
            cancelled: bound
                .root
                .prepared
                .get()
                .ok_or(StreamControlError::Authority)?
                .cancellation(),
            owners,
            principals,
            proofs: &[],
        })
    }
    fn sip(&self) -> Option<&'a SipCurrentMediaRoute<'a>> {
        match self.adapter {
            Adapter::Telephone { route, .. } => Some(route),
            Adapter::Native { source, .. } => source,
        }
    }
    fn current(&self, attempt: ManagedAttemptBinding<'_>) -> bool {
        let (root, observer) = match self.adapter {
            Adapter::Native {
                invocation, start, ..
            } => (&invocation.root, start.target.presence_role == "observer"),
            Adapter::Telephone { invocation, route } => {
                let now = chrono::Utc::now();
                return attempt.record == self.attempt.record
                    && attempt.attempt_id == self.attempt.attempt_id
                    && attempt.effect_id == self.attempt.effect_id
                    && self.pair.pending()
                    && !self.cancelled.is_cancelled()
                    && route.is_current()
                    && invocation.current()
                    // The phone line has its own route credential. Everybody
                    // else answers with one that must not have expired.
                    && self.principals.iter().all(|(id, principal)| {
                        id == &invocation.bound.root.candidate
                            || principal.expires_at.is_some_and(|expiry| now < expiry)
                    });
            }
        };
        let now = chrono::Utc::now();
        attempt.record == self.attempt.record
            && attempt.attempt_id == self.attempt.attempt_id
            && attempt.effect_id == self.attempt.effect_id
            && self.pair.pending()
            && !self.cancelled.is_cancelled()
            && !root.cancel.is_cancelled()
            && tokio::time::Instant::now() < root.deadline
            && root.credential.actor.expires_at > now.timestamp()
            && root.private.as_ref().is_none_or(|pair| pair.current())
            && root.sip.as_ref().is_none_or(|sip| sip.current())
            && root.controller.current()
            // Conversation close fences a new cut before Session teardown
            // invalidates the generation. This is an in-memory witness.
            && root.membership.current()
            && !root.endpoint.withdrawn()
            && root.hears_kept()
            && (!root.moves_others() || root.edges.others().current())
            && self.proofs.iter().all(NativeMediaRead::current)
            && (if observer { !root.publishes_video() } else { root.mover_heard() })
            && root.video_selected()
            && self.sip().is_none_or(SipCurrentMediaRoute::is_current)
            && root.source.current_phone()
            && !root.source.physical_retirement.peer_ended()
            && !root.retained.peer_ended()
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
        let invocation = match self.adapter {
            Adapter::Native { invocation, .. } => invocation,
            Adapter::Telephone { invocation, .. } => return invocation.intent(intent),
        };
        matches!((&invocation.phase, intent),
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

    fn media_member(&self, id: &ConnectionId) -> bool {
        match self.adapter {
            Adapter::Native { invocation, .. } => invocation.root.hearing_member(id),
            Adapter::Telephone { .. } => true,
        }
    }
}
impl ReplacementFinalCurrent for Current<'_> {
    fn peer_cut_publication(&self) -> ControlResult<Option<PeerCutPublication>> {
        if !self.current(self.attempt) {
            return Err(StreamControlError::Authority);
        }
        Ok(Some(self.pair.publication.clone()))
    }

    fn is_current(
        &self,
        scope: &ParticipantReplacementScope<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt)
            && match self.adapter {
                Adapter::Native {
                    invocation, start, ..
                } => invocation.matches_role(scope, start),
                Adapter::Telephone { invocation, .. } => invocation.matches_role(scope),
            }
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
                .control_current(scope.connection, controller, self.sip())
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
            && self.media_member(&source.connection)
            && self.owner_matches(source)
            && self
                .resources
                .source_current(controller, source, self.sip())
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
            && self.media_member(&source.connection)
            && (source.medium == Medium::Audio
                || (source.medium == Medium::Video
                    && matches!(self.adapter,Adapter::Native{invocation,..} if if source.connection == invocation.root.candidate {
                        invocation.root.publishes_video()
                    } else {
                        invocation.root.receives_video()
                    })))
            && self.owners.get(&source.connection).is_some_and(|owner| {
                owner.member.conversation() == &source.conversation
                    && owner.presence.session() == &source.session
                    && owner.member.participant() == &source.participant
                    && owner.member.identity() == &source.identity
                    && owner.member.epoch() == source.membership_epoch
                    && owner.connection.connection() == &source.connection
                    && match self.adapter {
                        // The installed SIP route principal and logical
                        // participant are deliberately distinct.
                        Adapter::Native { invocation, .. }
                            if invocation.root.phone(&source.connection).is_some()
                                || invocation.root.source.names_phone(&source.connection) =>
                        {
                            source.medium == Medium::Audio
                                && self
                                    .principals
                                    .get(&source.connection)
                                    .is_some_and(|route| {
                                        rvoip_core::staged_streams::reliable_data::same_credential(
                                            route,
                                            &source.principal,
                                        )
                                    })
                        }
                        Adapter::Telephone { invocation, .. }
                            if source.connection == invocation.bound.root.candidate =>
                        {
                            self.principals
                                .get(&source.connection)
                                .is_some_and(|route| {
                                    rvoip_core::staged_streams::reliable_data::same_credential(
                                        route,
                                        &source.principal,
                                    )
                                })
                        }
                        Adapter::Telephone { invocation, .. }
                            if invocation.bound.root.phone(&source.connection).is_some() =>
                        {
                            self.principals
                                .get(&source.connection)
                                .is_some_and(|route| {
                                    rvoip_core::staged_streams::reliable_data::same_credential(
                                        route,
                                        &source.principal,
                                    )
                                })
                        }
                        _ => owner
                            .member
                            .revalidate_principal(&source.principal, chrono::Utc::now())
                            .is_ok(),
                    }
            })
            && self
                .resources
                .participant_current(controller, source, self.sip())
    }
}
