//! Core control for a privately staged SIP leg. No Store reader survives
//! setup, signaling, network waits, or entry to Core's registry.
use super::permit::Permit;
use crate::canonical_media::{Connection, Policy};
use crate::canonical_runtime::current_member;
use crate::telephone_replacement::authority::Target;
use connect_media::replace::{live::Preparation, telephone as c4};
use connect_protocol::{Error, Result};
use rvoip_core::{
    orchestrator::participant_control::{
        ControlResult, ParticipantControlError, ParticipantReplacementAuthority,
        ParticipantReplacementControl, ParticipantReplacementLease, ParticipantReplacementScope,
        ReplacementPhase,
    },
    participant_transitions::ParticipantReplacementMutation,
    staged_streams::{MediaActivation, MediaOwner},
    stream_lifecycle::Medium,
};
use std::sync::Arc;

pub(super) fn active(entry: &Connection) -> Result<MediaOwner> {
    let old = entry
        .owner(&entry.original_view, &entry.principal, false)
        .map_err(|_| Error::forbidden())?;
    entry
        .activation()
        .map_err(|_| Error::forbidden())?
        .ok_or_else(Error::forbidden)?
        .current(old)
        .map_err(|_| Error::forbidden())
}

pub(super) fn member(owner: &MediaOwner) -> c4::Member {
    c4::Member {
        identity_id: owner.member.identity().as_str().into(),
        participant_id: owner.member.participant().as_str().into(),
        epoch: owner.member.epoch(),
    }
}

#[derive(Clone)]
pub(crate) struct Invocation {
    pub(super) permit: Arc<Permit>,
    pub(crate) target: Arc<Target>,
    pub(crate) phase: ReplacementPhase,
    pub(crate) intent: Arc<ParticipantReplacementMutation>,
    pub(crate) prepared: Arc<Preparation>,
    pub(super) resolved: Arc<c4::Target>,
}

impl Invocation {
    pub(in crate::canonical_media) fn control(
        &self,
        policy: &Policy,
        scope: &ParticipantReplacementScope<'_>,
    ) -> ControlResult<ParticipantReplacementControl> {
        let runtime = self
            .permit
            .leg
            .pair
            .runtime
            .upgrade()
            .ok_or(ParticipantControlError::Authority)?;
        if !std::ptr::eq(policy, Arc::as_ptr(&runtime.media)) {
            return Err(ParticipantControlError::Authority);
        }
        self.current(scope)?;
        ParticipantReplacementControl::new(
            Box::new(self.clone()),
            self.permit.leg.pair.cancel.clone(),
            self.permit.leg.pair.deadline,
        )
    }
}

impl ParticipantReplacementLease for Invocation {
    fn current(
        &self,
        scope: &ParticipantReplacementScope<'_>,
    ) -> ControlResult<ParticipantReplacementAuthority> {
        let deny = || ParticipantControlError::Authority;
        let runtime = self.permit.current().map_err(|_| deny())?;
        let pair = &self.permit.leg.pair;
        let ctx = &self.prepared.context;
        let owner = runtime.session_owner.get().ok_or_else(deny)?;
        let id = connect_session_runtime::ConnectionId::new(&ctx.source_runtime_connection_id)
            .map_err(|_| deny())?;
        let role = owner.role_of(&id).ok_or_else(deny)?;
        let old = active(&pair.source).map_err(|_| deny())?;
        active(&pair.retained).map_err(|_| deny())?;
        if self.phase != scope.phase
            || role.as_ref() != ctx.role
            || self.target.member.participant() != old.member.participant()
            || self.target.member.epoch() != old.member.epoch()
            || self.target.member.identity() != old.member.identity()
            || self.target.endpoint.endpoint().as_str() != ctx.target_endpoint_id
            || self.target.endpoint.device().as_str() != ctx.target_device_id
            || self.target.endpoint.address() != self.resolved.destination
        {
            return Err(deny());
        }
        let principal = pair.credential.principal();
        let now = chrono::Utc::now().timestamp();
        let grant = c4::control_authority(
            &self.permit.leg.route,
            &c4::ControlScope {
                now,
                stopping: runtime.stop.is_cancelled(),
                cancelled: pair.cancel.is_cancelled(),
                committed: pair.prepared.get().is_some_and(|h| h.is_committed()),
                expired: now >= self.prepared.expires_at
                    || tokio::time::Instant::now() >= pair.deadline,
                has_plan: scope.plan.is_some(),
                intent_matches: scope.intent == self.intent.as_ref(),
                conversation_id: scope.conversation.as_str().into(),
                session_id: scope.session.as_str().into(),
                same_operator_credential:
                    rvoip_core::staged_streams::reliable_data::same_credential(
                        principal,
                        scope.principal,
                    ),
            },
            &c4::ControlFacts {
                conversation_id: pair.source.origin.conversation_id().into(),
                session_id: pair.source.origin.session_id().into(),
                target_principal_id: self.target.principal.subject.clone(),
                target_principal_expired: self.target.principal.is_expired(),
                source: member(&old),
                role: role.to_string(),
                source_receives_audio: old.receive_media.contains(&Medium::Audio),
                source_sends_audio: old.send_media.contains(&Medium::Audio),
            },
            ctx,
            &self.resolved,
        )
        .map_err(|_| deny())?;
        // The managed route replaces both audio directions. Reject a
        // receive-only grant at reservation, before a recorded dial.
        if !grant.may_send_audio || !grant.may_receive_audio {
            return Err(deny());
        }
        Ok(ParticipantReplacementAuthority {
            actor: current_member(principal, &pair.source.original_view.session)
                .map_err(|_| deny())?,
            target: self.target.member.clone(),
            endpoint: self.target.endpoint.clone(),
            may_send_audio: grant.may_send_audio,
            may_receive_audio: grant.may_receive_audio,
        })
    }
}
