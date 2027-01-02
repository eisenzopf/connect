//! Per-controller permissions for an isolated, muted replacement target.
//! Packet callbacks consult immutable grants and their revocation fences.
//! They never enter a Session turn, Core lookup or SQLite transaction.
use super::{owner_move::NativeMove, owner_start::Start, *};
use connect_protocol::{Error, Result};
use rvoip_core::staged_streams::{
    audio_subscriptions::AudioReplacementPreparation, local_audio::LocalAudioPurpose,
    reliable_data::same_credential, PacketEpoch,
};
use rvoip_uctp::v2::native_lifecycle::{NativeLifecycleScope, VideoEpochObservation};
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
        let started = self.started.get().ok_or_else(Error::forbidden)?;
        let start = &started.start;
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
        if self.video.is_some() {
            // Without this grant no private packet passes. So the notice of
            // where a picture begins is always ready before the picture.
            started.lifecycle.start_moving(self)?;
            #[cfg(feature = "test-support")]
            if let Some(notices) = started.lifecycle.registration_for_test() {
                let runtime = self.current().map_err(|_| Error::forbidden())?;
                runtime.media.switch_faults.watch_notices(notices);
            }
        }
        start.private.set(grant).map_err(|_| Error::forbidden())
    }

    pub(crate) fn committed(&self) -> bool {
        self.prepared.get().is_some_and(|p| p.is_committed())
    }

    /// Whether this notice tells the new device about the picture that it is
    /// shown privately, and how long that stays true. Nothing about the call
    /// itself and nothing about its own camera is announced before the switch.
    pub(crate) fn private_receiver_epoch(
        &self,
        scope: &NativeLifecycleScope,
        observation: &VideoEpochObservation,
    ) -> ControlResult<(MediaOwner, Arc<dyn PacketEpoch>, tokio::time::Instant)> {
        let deny = || StreamControlError::Authority;
        let start = &self.started.get().ok_or_else(deny)?.start;
        let grant = start
            .private
            .get()
            .ok_or(StreamControlError::MetadataBusy)?;
        let video = self.video.as_ref().ok_or_else(deny)?;
        let (session, connection) = (&start.target.session.session, &start.target.connection);
        let (owner, wire, binding) = (&grant.owner, &scope.media, observation.binding());
        if observation.epoch().publisher
            || wire.connection != *start.pending.binding().connection()
            || wire.session != *start.pending.appearance().session()
            || wire.wire_conversation.as_deref() != Some(session.conversation_id.as_str())
            || wire.wire_session != session.id
            || wire.wire_connection != connection.connection_id
            || wire.owner != start.principal.ownership_key()
            || scope.participant != *owner.member.participant()
            || scope.membership_epoch != owner.member.epoch()
            || scope.identity != *owner.member.identity()
            || scope.device != *owner.endpoint.device()
            || scope.endpoint != *owner.endpoint.endpoint()
            || !same_credential(&scope.principal, &start.principal)
            || binding.negotiated.requested.medium != Medium::Video
            || binding.connection_generation != start.pending.generation()
            || !video.shows(&binding.negotiated.requested.logical_id)
        {
            return Err(deny());
        }
        let shown = grant.shown();
        if !shown.current() {
            // Either the move is over, or its preview is not installed yet or
            // is changing.
            let over = self.cancel.is_cancelled()
                || grant.cancelled.is_cancelled()
                || tokio::time::Instant::now() >= self.deadline;
            return Err(match over {
                true => StreamControlError::Cancelled,
                false => StreamControlError::MetadataBusy,
            });
        }
        Ok((owner.clone(), shown, self.deadline))
    }
}

impl PrivateAudio {
    /// The private picture, for as long as the new device may be shown it.
    fn shown(self: &Arc<Self>) -> Arc<PrivateVideo> {
        let shown = || Arc::new(PrivateVideo(Arc::downgrade(self)));
        self.video.get_or_init(shown).clone()
    }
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
            && root.source.current_phone()
            && !root.source.physical_retirement.peer_ended()
            && !root.retained.peer_ended()
    }
}
impl PacketEpoch for PrivateAudio {
    fn current(&self) -> bool {
        self.common_current()
            && self.root.upgrade().is_some_and(|root| root.hears_kept())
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

pub(super) struct PrivateLease {
    owner: MediaOwner,
    pub(super) epoch: Arc<dyn PacketEpoch>,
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
        Ok(Box::new(self.private_lease(scope, purpose, output)?))
    }

    pub(super) fn private_lease(
        &self,
        scope: &MediaScope<'_>,
        purpose: Option<&LocalAudioPurpose>,
        output: bool,
    ) -> ControlResult<PrivateLease> {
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
                    epoch = grant.shown();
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
        Ok(PrivateLease {
            owner,
            epoch,
            until: grant.until,
        })
    }
}
