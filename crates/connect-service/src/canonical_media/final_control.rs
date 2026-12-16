//! Grant-free waiting only; callers must have dropped every final-turn alias.
use super::*;

use crate::canonical_consultation::MovementWait;

impl crate::canonical_runtime::Runtime {
    /// Pure metadata hint only. It cannot authorize or reserve a final cut.
    pub(crate) fn observe_managed_retry_model(
        &self,
        session: &rvoip_core::ids::SessionId,
    ) -> connect_protocol::Result<()> {
        self.core
            .try_participant_revision(session)
            .map(|_| ())
            .map_err(crate::canonical_runtime::participant_observation_error)
    }

    pub(crate) async fn managed_cut_metadata_pause(
        &self,
        until: tokio::time::Instant,
        cancel: &tokio_util::sync::CancellationToken,
        events: &mut MovementWait<'_>,
    ) -> connect_protocol::Result<()> {
        if self.stop.is_cancelled() || cancel.is_cancelled() || tokio::time::Instant::now() >= until
        {
            return Err(connect_protocol::Error::forbidden());
        }
        tokio::select! {biased;
            _=self.stop.cancelled()=>Err(connect_protocol::Error::forbidden()),
            _=cancel.cancelled()=>Err(connect_protocol::Error::forbidden()),
            _=tokio::time::sleep_until(until)=>Err(connect_protocol::Error::forbidden()),
            _=events.changed(true)=>events.arm(),
        }
    }
}
