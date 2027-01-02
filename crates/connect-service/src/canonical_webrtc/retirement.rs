//! The original physical owner and terminal receipt must both join before
//! any durable observation of retirement. A reused connection ID is inert.
use super::*;

fn unconfirmed() -> Error {
    Error::new(
        "shutdown-incomplete",
        "Original RTC retirement is not confirmed",
    )
}

impl Owned {
    async fn join_original(&mut self, runtime: &Runtime) -> Result<()> {
        // Release the quarantine permit before the controller drains.
        drop(self.quarantined.take());
        let driver = match &self.attempt {
            Some(original) => original.shutdown().await,
            None => Ok(()),
        };
        let physical = match &self.binding {
            Some(binding) => binding.shutdown().await.map_err(|_| unconfirmed()),
            None => Ok(()),
        };
        // Preserve an earlier failure while still joining the exact route.
        // An unreserved attempt cannot claim another owner's adapter entry.
        if self.reserved {
            let host = runtime.webrtc.get().ok_or_else(unconfirmed)?;
            let id = self.id.as_ref().ok_or_else(unconfirmed)?;
            let binding = self.binding.as_ref().ok_or_else(unconfirmed)?;
            host.adapter()
                .end_original_binding(id.clone(), binding, EndReason::Normal)
                .await
                .map_err(|_| unconfirmed())?;
            if host.adapter().is_connection_live(id) {
                return Err(unconfirmed());
            }
        }
        driver.and(physical).map_err(|_| unconfirmed())
    }
}

impl Runtime {
    pub(super) async fn retire_webrtc(
        &self,
        mut owned: Owned,
        explicit_end: Option<Box<dyn crate::canonical_native_streams::end::Claim>>,
    ) -> Result<()> {
        owned.join_original(self).await?;
        if let (Some(id), Some(entry)) = (&owned.id, &owned.entry) {
            entry.physical_retirement.before_detach(&self.stop).await;
            self.media.remove_physical(id, &entry.physical_retirement);
        }
        let Some(lease) = owned.lease.take() else {
            return Ok(());
        };
        let OfferAttempt::Session(operation) = lease else {
            return Err(Error::forbidden());
        };
        let retirement = owned.entry.as_ref().map(|e| e.physical_retirement.clone());
        // The exact ticket, never a fresh ID lookup, identifies the
        // retired attachment. A failed preparation may have none.
        let (fact, settlement) = owned
            .transport
            .take()
            .map(|offer| offer.released(self))
            .transpose()?
            .unwrap_or_default();
        let command = explicit_end.as_ref().map(|claim| claim.waiting());
        operation.released(self, fact.as_ref(), command).await?;
        if let Some(token) = retirement {
            token.committed();
        }
        if let (Some(claim), Some(fact)) = (explicit_end, fact) {
            claim.released(fact);
        }
        if let Some(held) = settlement {
            held.committed();
        }
        Ok(())
    }
}
