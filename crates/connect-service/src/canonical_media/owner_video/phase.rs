//! Expose only the phase reached by the original native B writer. Neither
//! the target's echo nor a signed status response advances this state.
use super::{wire as intent, NativeMove, Video};
use connect_protocol::{webrtc_public_video_phase as wire, Error, Result};
use std::sync::atomic::Ordering;

impl NativeMove {
    /// A hint carries no marker or permission. The SDK re-reads the exact
    /// original under its current authority, even for an unchanged revision.
    pub(super) fn video_progress(&self, stage: &'static str) {
        if let Some(runtime) = self.runtime.upgrade() {
            if let Some(replacer) = runtime.replacer.get() {
                replacer.announce_video_progress(self, stage);
            }
        }
    }

    pub(crate) fn video_phase(&self) -> Result<Option<wire::Phase>> {
        let Some(video) = self.video.as_ref().filter(|v| v.reserved.is_some()) else {
            return Ok(None);
        };
        if video.resources.negotiated.get().is_none() {
            return Ok(None);
        }
        video.observation(self, false).map(Some)
    }
}

impl Video {
    pub(super) fn context<'a>(
        &'a self,
        root: &'a NativeMove,
        completed: bool,
    ) -> Result<wire::Context<'a>> {
        let start = &root.started.get().ok_or_else(Error::forbidden)?.start;
        let reserved = root
            .allocated
            .get()
            .and_then(|a| a.video.as_ref())
            .ok_or_else(Error::forbidden)?;
        let saved = self.reserved.as_ref().ok_or_else(Error::forbidden)?;
        if reserved.operation_record_id() != start.record || reserved.intent() != &intent(saved) {
            return Err(Error::forbidden());
        }
        Ok(wire::Context {
            intent: reserved.intent(),
            operation_record_id: &start.record,
            operation_id: &root.operation,
            target_connection_id: &start.target.connection.connection_id,
            target_generation: start.target.connection.generation,
            private_readiness_nonce: &start.nonce,
            completed,
        })
    }

    pub(super) fn binding(&self) -> Result<wire::Binding> {
        let port = self
            .resources
            .negotiated
            .get()
            .ok_or_else(Error::forbidden)?;
        let setup = self.reserved.as_ref().ok_or_else(Error::forbidden)?;
        let value = wire::Binding {
            stream_id: port.native.logical_stream_id.as_str().into(),
            preview_stream_id: setup.preview_stream_id.clone(),
            mid: port.native.mid.clone(),
            stream_generation: port.stream_generation,
            physical_writer_incarnation: format!("{:032x}", port.physical_writer_incarnation),
            connection_generation: port.connection_generation,
            primary_ssrc: port.native.primary_ssrc,
            payload_type: port.native.payload_type,
            clock_rate_hz: port.native.clock_rate_hz,
            codec: "vp8".into(),
        };
        value.validate(&intent(setup))?;
        Ok(value)
    }

    /// Construct the immutable challenge from Core's actual port. Retries
    /// continue to validate against CutBound even after the ready event.
    pub(super) fn challenge(&self, root: &NativeMove) -> Result<wire::Phase> {
        let c = self.context(root, false)?;
        let cut = self
            .public
            .cut
            .get()
            .ok_or_else(|| Error::new("not-ready", "Original B has no public cut"))?;
        let phase = wire::Phase::CutBoundPostF {
            profile: wire::PROFILE.into(),
            reservation_id: c.intent.reservation_id.clone(),
            operation_record_id: c.operation_record_id.into(),
            operation_id: c.operation_id.into(),
            target_connection_id: c.target_connection_id.into(),
            target_generation: c.target_generation,
            binding: self.binding()?,
            source_cut_id: cut.id.clone(),
            public_readiness: wire::Challenge {
                nonce: cut.nonce.clone(),
                decoder_startup: wire::DECODER_STARTUP.into(),
            },
        };
        phase.validate(&c)?;
        Ok(phase)
    }

    pub(in crate::canonical_media) fn observation(
        &self,
        root: &NativeMove,
        completed: bool,
    ) -> Result<wire::Phase> {
        let c = self.context(root, completed)?;
        if completed {
            let cut = self.public.cut.get().ok_or_else(Error::forbidden)?;
            let phase = wire::Phase::Activated {
                profile: wire::PROFILE.into(),
                reservation_id: c.intent.reservation_id.clone(),
                operation_record_id: c.operation_record_id.into(),
                operation_id: c.operation_id.into(),
                target_connection_id: c.target_connection_id.into(),
                target_generation: c.target_generation,
                binding: self.binding()?,
                source_cut_id: cut.id.clone(),
                public_readiness: wire::Challenge {
                    nonce: cut.nonce.clone(),
                    decoder_startup: wire::DECODER_STARTUP.into(),
                },
                receiver_video_release: Some(self.release(root)?),
            };
            phase.validate(&c)?;
            return Ok(phase);
        }
        if self.public.cut.get().is_none() {
            let phase = wire::Phase::NegotiatedNeverFed {
                profile: wire::PROFILE.into(),
                reservation_id: c.intent.reservation_id.clone(),
                operation_record_id: c.operation_record_id.into(),
                operation_id: c.operation_id.into(),
                target_connection_id: c.target_connection_id.into(),
                target_generation: c.target_generation,
                binding: self.binding()?,
            };
            phase.validate(&c)?;
            return Ok(phase);
        }
        let phase = self.challenge(root)?;
        if !self.public.confirmed.load(Ordering::Acquire) {
            return Ok(phase);
        }
        let wire::Phase::CutBoundPostF {
            profile,
            reservation_id,
            operation_record_id,
            operation_id,
            target_connection_id,
            target_generation,
            binding,
            source_cut_id,
            public_readiness,
        } = phase
        else {
            return Err(Error::forbidden());
        };
        let phase = wire::Phase::DecodedReady {
            profile,
            reservation_id,
            operation_record_id,
            operation_id,
            target_connection_id,
            target_generation,
            binding,
            source_cut_id,
            public_readiness,
        };
        phase.validate(&c)?;
        Ok(phase)
    }
}
