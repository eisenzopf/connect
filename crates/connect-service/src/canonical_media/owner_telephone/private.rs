//! Muted preparation permits only this Core activation's local probe.
//! Normal RTP cannot use the private epoch, even with a matching target.
use super::audio::Audio;
use rvoip_core::staged_streams::{local_audio::LocalAudioPurpose, *};
use std::sync::{Arc, Weak};

pub(super) struct Probe {
    operation: String,
    owner: MediaOwner,
    epoch: Arc<Epoch>,
}
struct Epoch(Weak<Audio>);
impl PacketEpoch for Epoch {
    fn current(&self) -> bool {
        let Some(audio) = self.0.upgrade() else {
            return false;
        };
        let permit = &audio.control.permit;
        let leg = &permit.leg;
        let pair = &leg.pair;
        !permit.stop.is_cancelled()
            && !pair.cancel.is_cancelled()
            && tokio::time::Instant::now() < pair.deadline
            && chrono::Utc::now().timestamp() < audio.control.prepared.expires_at
            && !leg.pair.endpoint.withdrawn()
            && leg.membership.current()
            && leg.account.witness.current()
            && !audio.control.target.principal.is_expired()
            && pair.controller.current()
            && !pair.source.physical_retirement.peer_ended()
            && !pair.retained.physical_retirement.peer_ended()
            && pair
                .prepared
                .get()
                .is_some_and(|p| !p.is_committed() && !p.cancellation().is_cancelled())
    }
}
struct PrivateLease {
    owner: MediaOwner,
    epoch: Arc<Epoch>,
}
impl MediaAuthorityLease for PrivateLease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}
impl Audio {
    pub(super) fn open_probe(self: &Arc<Self>, operation: &str) -> ControlResult<()> {
        if operation.is_empty() || self.binding.get().is_none() {
            return Err(StreamControlError::Authority);
        }
        self.probe
            .set(Probe {
                operation: operation.to_owned(),
                owner: self.owner()?,
                epoch: Arc::new(Epoch(Arc::downgrade(self))),
            })
            .map_err(|_| StreamControlError::Authority)
    }
    pub(in crate::canonical_media) fn lease(
        &self,
        scope: &MediaScope<'_>,
        purpose: Option<&LocalAudioPurpose>,
        output: bool,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.scope(scope)?;
        let probe = self.probe.get().ok_or(StreamControlError::NotReady)?;
        if !matches!(purpose,Some(LocalAudioPurpose::EndpointPreparation{operation_id}) if operation_id==&probe.operation)
            || !matches!(scope.purpose, MediaPurpose::Control)
            || !probe.epoch.current()
        {
            return Err(StreamControlError::Authority);
        }
        let mut owner = probe.owner.clone();
        owner.may_route_source = output;
        Ok(Box::new(PrivateLease {
            owner,
            epoch: probe.epoch.clone(),
        }))
    }
}
