//! The activated RTC observation and current proof must bind one writer:
//! the original Session reservation.
use super::*;

impl Ready {
    pub(super) async fn commit(
        &self,
        invocation: &RtcInvocation,
        lease: &OfferAttempt,
        transport: Option<&OfferTransport>,
    ) -> Result<()> {
        let (OfferAttempt::Session(operation), Some(offer)) = (lease, transport) else {
            return Err(Error::forbidden());
        };
        invocation.check(&self.runtime.media).map_err(denied)?;
        let codecs = self.bindings()?;
        offer.ready(&self.runtime, &self.controller, &self.expected)?;
        invocation.check(&self.runtime.media).map_err(denied)?;
        operation
            .ready(&self.runtime, &self.expected, &codecs)
            .await?;
        Ok(())
    }
}
