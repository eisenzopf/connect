//! Target-owned readiness uses fresh own policy, without a caller's grant.
use super::*;
use rvoip_core::staged_streams::{
    endpoint_preparation::AudioEndpointPreparation, local_audio::LocalAudioPurpose,
};
impl Policy {
    pub(super) fn preparation_authority(
        &self,
        scope: &MediaScope<'_>,
        purpose: &LocalAudioPurpose,
        output: bool,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let LocalAudioPurpose::EndpointPreparation { operation_id } = purpose;
        let entry = self.entry(scope.connection)?;
        self.scope(scope, &entry)?;
        if operation_id != entry.origin.offer_record_id()
            || !matches!(scope.purpose, MediaPurpose::Control)
        {
            return Err(StreamControlError::Authority);
        }
        if output && entry.preparation()?.audience().operation_id() != operation_id {
            return Err(StreamControlError::Authority);
        }
        let read = entry
            .snapshot_read_for(None, None, None, None)
            .map_err(packet_authority_error)?;
        if !read.current()
            || !read.target().handoff_preparation
            || read.target().private_consultation.is_some()
            || !matches!(read.target().connection.state.as_str(), "ready" | "active")
        {
            return Err(StreamControlError::NotReady);
        }
        // An explicit host-generated silence output is separate from receiving
        // any remote source. The exact closed engine preparation checks it again.
        let owner = entry.owner(read.target(), scope.principal, output)?;
        let owner = entry
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(owner)?;
        if output {
            let epoch = read.handoff_silence_epoch().map_err(denied)?;
            return Ok(Box::new(HandoffSilence { owner, read, epoch }));
        }
        Ok(Box::new(Fresh::new(owner, read, None)))
    }
}
impl Connection {
    pub(crate) fn preparation(&self) -> ControlResult<Arc<AudioEndpointPreparation>> {
        self.preparation
            .snapshot()
            .map_err(denied)?
            .as_ref()
            .clone()
            .ok_or(StreamControlError::NotReady)
    }
    pub(crate) fn set_preparation(&self, value: AudioEndpointPreparation) -> ControlResult<()> {
        let mut slot = self.preparation.try_lock().map_err(denied)?;
        if slot.is_some() {
            return Err(StreamControlError::Authority);
        }
        *slot = Some(Arc::new(value));
        Ok(())
    }
}

/// The server's own silence for a prepared connection, never remote media.
struct HandoffSilence {
    owner: MediaOwner,
    read: NativeMediaRead,
    epoch: connect_store::HandoffSilenceEpoch,
}
struct SilenceEpoch(connect_store::HandoffSilenceEpoch);
impl rvoip_core::staged_streams::PacketEpoch for SilenceEpoch {
    fn current(&self) -> bool {
        self.0.current()
    }
}
impl MediaAuthorityLease for HandoffSilence {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(
            chrono::DateTime::from_timestamp(self.read.expires_at(), 0)
                .unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC),
        )
    }
    fn packet_epoch(&self) -> Option<Arc<dyn rvoip_core::staged_streams::PacketEpoch>> {
        Some(Arc::new(SilenceEpoch(self.epoch.clone())))
    }
}

pub(crate) struct CandidateAudio {
    pub(crate) owner: MediaOwner,
    pub(crate) read: connect_store::ReplacementPreparationLease,
}
struct CandidateAudioEpoch(connect_store::ReplacementPreparationEpoch);
impl rvoip_core::staged_streams::PacketEpoch for CandidateAudioEpoch {
    fn current(&self) -> bool {
        self.0.current()
    }
}
impl MediaAuthorityLease for CandidateAudio {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        chrono::DateTime::from_timestamp(self.read.expires_at(), 0)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn rvoip_core::staged_streams::PacketEpoch>> {
        Some(Arc::new(CandidateAudioEpoch(self.read.packet_epoch())))
    }
}
