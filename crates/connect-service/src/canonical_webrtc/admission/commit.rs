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
                match self.runtime.media.store.complete_native_offer_with_peer(
                    credential,
                    lease,
                    invocation.proof.as_deref().ok_or_else(Error::forbidden)?,
                    self,
                ) {
                    Ok(_) => break,
                    Err(e)
                        if matches!(e.code.as_str(), "authority-busy" | "storage-unavailable")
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
