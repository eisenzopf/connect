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
    root: crate::back_reference::BackRef<NativeMove>,
    route: Weak<AudioReplacementPreparation>,
    video: std::sync::OnceLock<Arc<PrivateVideo>>,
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
            root: Arc::downgrade(self).into(),
            route: Arc::downgrade(&audio),
            video: Default::default(),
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

impl PrivateAudio {
    fn common_current(&self) -> bool {
        let Some(root) = self.root.upgrade() else {
            return false;
        };
        !self.cancelled.is_cancelled()
            && !root.cancel.is_cancelled()
            && tokio::time::Instant::now() < root.deadline
            && root.controller.current()
            // A held remote has no selected port. Its credential or physical
            // loss can therefore precede any change to the directed edge.
            // Veto queued private delivery before the watcher gets a turn.
            && root.private.as_ref().is_none_or(|pair| pair.current())
            && !root.endpoint.withdrawn()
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
    }
}
impl PacketEpoch for PrivateAudio {
    fn current(&self) -> bool {
        self.common_current()
            && self
                .root
                .upgrade()
                .is_some_and(|root| root.edges.remote_current())
            && self.route.upgrade().is_some_and(|route| route.is_current())
    }
}

struct PrivateVideo(Weak<PrivateAudio>);
impl PacketEpoch for PrivateVideo {
    fn current(&self) -> bool {
        let Some(grant) = self.0.upgrade() else {
            return false;
        };
        grant.common_current()
            && grant.root.upgrade().is_some_and(|root| {
                root.edges.video_from_remote()
                    && root
                        .video
                        .as_ref()
                        .and_then(|v| v.preview())
                        .is_some_and(|route| route.is_current())
            })
    }
}

struct PrivateLease {
    owner: MediaOwner,
    epoch: Arc<dyn PacketEpoch>,
    until: chrono::DateTime<chrono::Utc>,
}

impl MediaAuthorityLease for PrivateLease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.until)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}

impl Start {
    pub(super) fn lease(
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
        {
            return Err(StreamControlError::Authority);
        }
        let mut epoch: Arc<dyn PacketEpoch> = grant.clone();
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
                {
                    return Err(StreamControlError::Authority);
                }
                if grant
                    .route
                    .upgrade()
                    .is_some_and(|route| route.permits(source))
                {
                    // C022: the isolated, muted public native endpoint may
                    // decode the independently authorized local probe. Its
                    // future retained programme is not preparation audio.
                    // Private consultation and separately mapped preview
                    // retain their own exact grants. After the cut the
                    // installed packet programme owns the live direction.
                    use connect_protocol::provisioning::EndpointTransport;
                    if root.private.is_none()
                        && matches!(
                            root.endpoint.transport,
                            EndpointTransport::Quic | EndpointTransport::Webtransport
                        )
                    {
                        return Err(StreamControlError::Authority);
                    }
                } else {
                    if !root
                        .video
                        .as_ref()
                        .and_then(|v| v.preview())
                        .is_some_and(|route| route.permits(source))
                    {
                        return Err(StreamControlError::Authority);
                    }
                    epoch = grant
                        .video
                        .get_or_init(|| Arc::new(PrivateVideo(Arc::downgrade(grant))))
                        .clone();
                }
            }
            (None, MediaPurpose::Control) => {}
            _ => return Err(StreamControlError::Authority),
        }
        if !epoch.current() {
            return Err(StreamControlError::Authority);
        }
        let mut owner = grant.owner.clone();
        owner.may_route_source = output;
        Ok(Box::new(PrivateLease {
            owner,
            epoch,
            until: grant.until,
        }))
    }
}
