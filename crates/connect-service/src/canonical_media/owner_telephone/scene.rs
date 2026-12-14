//! Fresh controls for the exact closed candidate scene. Core rechecks
//! its sealed adapter event before asking us for the current logical owner.
use super::audio::Audio;
use crate::canonical_media::Policy;
use rvoip_core::{
    orchestrator::participant_control::{
        ControlResult as RoleResult, DeviceReplacementEndpointEvent, DeviceReplacementSignalScope,
        DeviceReplacementSignalSource, ParticipantControlError, ParticipantReplacementControl,
        ParticipantReplacementScope, ReplacementPhase,
    },
    staged_streams::{audience::AudioAudiencePlan, *},
};
use std::sync::Arc;
#[derive(Clone)]
pub(super) enum Phase {
    Attach,
    Activate(AudioAudiencePlan),
    Signal(DeviceReplacementEndpointEvent),
}
#[derive(Clone)]
pub(in crate::canonical_media) struct Scene {
    pub(super) audio: Arc<Audio>,
    pub(super) phase: Phase,
}
impl Scene {
    pub(in crate::canonical_media) fn role(
        &self,
        policy: &Policy,
        scope: &ParticipantReplacementScope<'_>,
    ) -> RoleResult<ParticipantReplacementControl> {
        let mut command = self.audio.control.clone();
        command.phase = match &self.phase {
            Phase::Attach => ReplacementPhase::Attach,
            Phase::Activate(plan) if plan.is_muted_endpoint_preparation() => {
                ReplacementPhase::Activate
            }
            _ => return Err(ParticipantControlError::Authority),
        };
        command.control(policy, scope)
    }
    pub(in crate::canonical_media) fn media(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        if !std::ptr::eq(self.audio.policy.as_ptr(), policy) || self.audio.binding.get().is_none() {
            return Err(StreamControlError::Authority);
        }
        self.audio.scope(scope)?;
        let ok = match (&self.phase, intent) {
            (Phase::Attach, MediaControlIntent::PreparePrivateAudio { expected, .. }) => {
                *expected == 2
            }
            (Phase::Activate(initial), MediaControlIntent::AudioAudience { plan }) => {
                initial.is_muted_endpoint_preparation() && initial.same_intent(plan)
            }
            _ => false,
        };
        if !ok {
            return Err(StreamControlError::Authority);
        }
        let pair = &self.audio.control.permit.leg.pair;
        MediaControl::new(
            self.held()?,
            pair.prepared
                .get()
                .ok_or(StreamControlError::Authority)?
                .cancellation(),
            pair.deadline,
        )
    }
    pub(in crate::canonical_media) fn signal(
        &self,
        policy: &Policy,
        scope: &DeviceReplacementSignalScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let audio = &self.audio;
        let principal = &audio.control.target.principal;
        if !std::ptr::eq(audio.policy.as_ptr(), policy)
            || !audio.line.current()
            || !matches!(&self.phase,Phase::Signal(e) if e==scope.event)
            || !matches!(scope.source, DeviceReplacementSignalSource::Adapter(_))
            || scope.pending.intent() != audio.pending.intent()
            || scope.pending.binding().connection() != audio.pending.binding().connection()
            || scope.pending.generation() != audio.pending.generation()
            || scope.session != audio.pending.appearance().session()
            || scope.conversation != audio.control.target.member.conversation()
            || !reliable_data::same_credential(scope.principal, principal)
            || scope
                .target_principal
                .is_some_and(|p| !reliable_data::same_credential(p, principal))
        {
            return Err(StreamControlError::Authority);
        }
        self.held()
    }
    fn held(&self) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        Ok(Box::new(Held {
            audio: self.audio.clone(),
            owner: self.audio.owner()?,
        }))
    }
}
struct Held {
    audio: Arc<Audio>,
    owner: MediaOwner,
}
impl MediaAuthorityLease for Held {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        self.audio.owner().map(Box::new)
    }
}
