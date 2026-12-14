//! Per-controller permissions for an isolated, muted replacement target.
//! Packet callbacks consult immutable grants and their revocation fences.
//! They never enter a Session turn, Core lookup or SQLite transaction.
use super::{owner_move::NativeMove, owner_start::Start, *};
use connect_protocol::{Error, Result};
use rvoip_core::staged_streams::{
    audio_subscriptions::AudioReplacementPreparation, local_audio::LocalAudioPurpose,
    reliable_data::same_credential, PacketEpoch,
};
use tokio_util::sync::CancellationToken;

pub(super) struct PrivateAudio {
    operation: String,
    root: Weak<NativeMove>,
    route: Weak<AudioReplacementPreparation>,
    owner: MediaOwner,
    cancelled: CancellationToken,
    until: chrono::DateTime<chrono::Utc>,
}

impl NativeMove {
    pub(crate) fn install_private_audio(self: &Arc<Self>) -> Result<()> {
        self.current()?;
        let control = self.audio.get().ok_or_else(Error::forbidden)?;
        let id = self.original.as_str();
        let operation = control
            .preparation_operation(id)
            .ok_or_else(Error::forbidden)?;
        let audio = control.audio_preparation(id).ok_or_else(Error::forbidden)?;
        let start = &self.started.get().ok_or_else(Error::forbidden)?.start;
        let (owner, source) = start.owners().map_err(|_| Error::forbidden())?;
        let activation = start.activation.get().ok_or_else(Error::forbidden)?;
        let owner = activation
            .current_replacement(owner, &source, &start.pending)
            .map_err(|_| Error::forbidden())?;
        let remaining = self
            .deadline
            .saturating_duration_since(tokio::time::Instant::now());
        let until = chrono::Utc::now()
            + chrono::Duration::from_std(remaining).map_err(|_| Error::forbidden())?;
        let grant = Arc::new(PrivateAudio {
            operation,
            root: Arc::downgrade(self),
            route: Arc::downgrade(&audio),
            owner,
            cancelled: self
                .prepared
                .get()
                .ok_or_else(Error::forbidden)?
                .cancellation(),
            until,
        });
        if !grant.current() {
            return Err(Error::forbidden());
        }
        start.private.set(grant).map_err(|_| Error::forbidden())
    }
}

impl PacketEpoch for PrivateAudio {
    fn current(&self) -> bool {
        let Some(root) = self.root.upgrade() else {
            return false;
        };
        !self.cancelled.is_cancelled()
            && !root.cancel.is_cancelled()
            && tokio::time::Instant::now() < root.deadline
            && root.controller.current()
            && !root.endpoint.withdrawn()
            && root.edges.remote_current()
            && root.allocated.get().is_some_and(|grant| {
                grant.session.current()
                    && grant.credentials.current()
                    && grant
                        .physical
                        .upgrade()
                        .is_some_and(|p| !p.lifetime.is_cancelled())
            })
            && root.prepared.get().is_some_and(|p| !p.is_committed())
            && !root.source.physical_retirement.peer_ended()
            && !root.retained.physical_retirement.peer_ended()
            && self.route.upgrade().is_some_and(|route| route.is_current())
    }
}

struct AudioLease {
    owner: MediaOwner,
    epoch: Arc<PrivateAudio>,
}

impl MediaAuthorityLease for AudioLease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.epoch.until)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}

impl Start {
    fn lease(
        &self,
        scope: &MediaScope<'_>,
        purpose: Option<&LocalAudioPurpose>,
        output: bool,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let grant = self.private.get().ok_or(StreamControlError::NotReady)?;
        if scope.connection != self.pending.binding().connection()
            || scope.session != self.pending.appearance().session()
            || scope.conversation.as_str() != self.target.session.session.conversation_id
            || !same_credential(scope.principal, &self.principal)
            || !grant.current()
        {
            return Err(StreamControlError::Authority);
        }
        match (purpose, &scope.purpose) {
            (
                Some(LocalAudioPurpose::EndpointPreparation { operation_id }),
                MediaPurpose::Control,
            ) if operation_id == &grant.operation => {}
            (None, MediaPurpose::Receive { source }) => {
                let root = grant.root.upgrade().ok_or(StreamControlError::Authority)?;
                let remote = &root.retained;
                if source.conversation.as_str() != remote.origin.conversation_id()
                    || source.session.as_str() != remote.origin.session_id()
                    || source.connection.as_str() != remote.origin.runtime_connection_id()
                    || source.participant.as_str() != remote.origin.participant_id()
                    || source.membership_epoch != remote.origin.membership_epoch()
                    || source.connection_generation != remote.origin.generation()
                    || !grant
                        .route
                        .upgrade()
                        .is_some_and(|route| route.permits(source))
                {
                    return Err(StreamControlError::Authority);
                }
            }
            (None, MediaPurpose::Control) => {}
            _ => return Err(StreamControlError::Authority),
        }
        let mut owner = grant.owner.clone();
        owner.may_route_source = output;
        Ok(Box::new(AudioLease {
            owner,
            epoch: grant.clone(),
        }))
    }
}

impl MediaPolicy for Start {
    fn current_established_rtp_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &rvoip_core::stream_lifecycle::ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        self.routes.admit(scope, transport, binding)
    }

    fn current_control(
        &self,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<MediaControl> {
        self.policy.current_control(scope, intent, held)
    }
    fn current_device_replacement_signal(
        &self,
        scope: &rvoip_core::orchestrator::participant_control::DeviceReplacementSignalScope<'_>,
        held: Option<&(dyn Any + Send + Sync)>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.policy.current_device_replacement_signal(scope, held)
    }
    fn current_audio_preparation(
        &self,
        scope: &MediaScope<'_>,
        purpose: &LocalAudioPurpose,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.lease(scope, Some(purpose), false)
    }
    fn current_local_audio(
        &self,
        scope: &MediaScope<'_>,
        purpose: &LocalAudioPurpose,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.lease(scope, Some(purpose), true)
    }
    fn current(&self, scope: &MediaScope<'_>) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.lease(
            scope,
            None,
            matches!(scope.purpose, MediaPurpose::Receive { .. }),
        )
    }
}
