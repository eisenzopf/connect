//! The activated RTC observation and current proof must bind one writer.
//! Keep original Session reservations and private handoffs disjoint.
use super::*;

impl Ready {
    pub(super) async fn commit(
        &self,
        credential: &str,
        invocation: &RtcInvocation,
        lease: &OfferAttempt,
        transport: Option<&OfferTransport>,
    ) -> Result<()> {
        match (lease, transport) {
            (OfferAttempt::Session(operation), Some(offer)) => {
                invocation.check(&self.runtime.media).map_err(denied)?;
                let codecs = self.bindings()?;
                offer.ready(&self.runtime, &self.controller, &self.expected)?;
                invocation.check(&self.runtime.media).map_err(denied)?;
                operation
                    .ready(&self.runtime, &self.expected, &codecs)
                    .await?;
            }
            (OfferAttempt::Private(lease), None) => loop {
                invocation.check(&self.runtime.media).map_err(denied)?;
                // Retry only the same sealed observation and original effect; no
                // media preparation, participant mutation or SDP is repeated here.
                let mut wake = connect_store::NativeRecoveryWait::default();
                match self
                    .runtime
                    .media
                    .store
                    .complete_native_offer_with_peer_recovering(
                        credential,
                        lease,
                        invocation.proof.as_deref().ok_or_else(Error::forbidden)?,
                        self,
                        &mut wake,
                    ) {
                    Ok(_) => break,
                    // The refusal left the exact contended release armed. Only
                    // that release, cancellation or the original deadline ends it.
                    Err(e) if e.code == "authority-busy" && wake.blocked() => {
                        if !crate::canonical_webrtc::recovery::park(
                            &mut wake,
                            &[&invocation.cancel],
                            Some(invocation.deadline),
                        )
                        .await
                        {
                            return Err(e);
                        }
                    }
                    // SQLite refused BEGIN without a local release source; this
                    // keeps its previous bounded retry (no wake source exists).
                    Err(e)
                        if e.code == "storage-unavailable"
                            && Instant::now() < invocation.deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await
                    }
                    Err(e) => {
                        tracing::debug!(code=%e.code, "RTC initial receipt persistence refused");
                        return Err(e);
                    }
                }
            },
            _ => return Err(Error::forbidden()),
        }
        Ok(())
    }
}
