//! The driver records only complete VP8 writes for this physical writer.
//! An rVFC report must join a retained frame on the same RTP coordinate.
use super::*;
use tokio_util::sync::CancellationToken;
impl Bridge {
    pub(in crate::canonical_media::owner_video) fn decode(
        &self,
        root: &NativeMove,
        marker: wire::ReadyMarker,
    ) -> Result<()> {
        let feeding = self.feeding.get().ok_or_else(Error::forbidden)?;
        marker.validate(feeding)?;
        let conflict = || Error::new("conflict", "Original pre-cut decoder observation changed");
        if let Some(saved) = self.decoded.get() {
            return if *saved == marker {
                Ok(())
            } else {
                Err(conflict())
            };
        }
        let scope = self.scope.get().ok_or_else(Error::forbidden)?;
        let output = self.output.get().ok_or_else(|| {
            Error::new("authority-busy", "The pre-cut B writer is still starting")
        })?;
        let at = marker.bridge_readiness.decoded_rtp_timestamp;
        let frame = output.pre_cut_keyframe(at).ok_or_else(Error::forbidden)?;
        let valid = || {
            scope.is_current()
                && root.video_selected()
                && output.target() == scope.target()
                && output.primary_ssrc() == feeding.binding.primary_ssrc
                && frame.original_point().incarnation() == scope.realm_incarnation()
                && frame.rtp_timestamp() == at
                && chrono::Utc::now().timestamp() < feeding.bridge_readiness.expires_at
        };
        root.current()?;
        if !valid() {
            return Err(Error::forbidden());
        }
        match self.decoded.set(marker) {
            Ok(()) => self.progress.notify_one(),
            Err(incoming) if self.decoded.get() == Some(&incoming) => {}
            Err(_) => return Err(conflict()),
        }
        Ok(())
    }

    pub(super) async fn wait(&self, cancel: &CancellationToken, until: Instant) -> Result<()> {
        loop {
            let progress = self.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            if cancel.is_cancelled() || Instant::now() >= until {
                return Err(Error::forbidden());
            }
            if self.decoded.get().is_some() {
                return Ok(());
            }
            tokio::select! {
                _=cancel.cancelled()=>return Err(Error::forbidden()),
                _=tokio::time::sleep_until(until)=>return Err(Error::new("expired","No timely bridge decoder confirmation")),
                _=progress=>{},
            }
        }
    }
}
