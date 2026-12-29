//! The stream reservation shares tenant budgets with ordinary moves.
//! Only the creator of a new hold can release it. Replays never replace a
//! prior unknown, including one re-held by start-up recovery.
use super::*;
use crate::session_runtime::replace_wiring::ServiceReplacer;
use connect_protocol::{Error, Result};
use connect_session_runtime::capacity::{Kind, StreamStage};

pub(crate) struct StreamHold {
    service: Arc<ServiceReplacer>,
    original: OriginalId,
    keep: bool,
}

impl ServiceReplacer {
    pub(crate) fn reserve_control(
        self: &Arc<Self>,
        original: OriginalId,
        tenant: i64,
        current_end: bool,
    ) -> Result<StreamHold> {
        let tenant = capacity_tenant(tenant).ok_or_else(Error::forbidden)?;
        let (journal, receipts) = self.carriers.budgets.budgets(&tenant);
        let mut ledger = self.carriers.capacity();
        if ledger.kind(&original).is_some() {
            return Err(Error::new(
                "conflict",
                "Earlier operation still owns this reservation",
            ));
        }
        // Every ordinary control needs one acceptance and one finish.
        if !current_end
            && self
                .carriers
                .budgets
                .journal_room()
                .is_some_and(|room| room < 2)
        {
            return Err(Error::new("capacity-exceeded", "Control journal is full"));
        }
        // Retirement of an admitted physical connection is already owed.
        // Hold its exact key like recovered work, even at the limit.
        if current_end {
            ledger.rehold(original.clone(), tenant, Kind::stream())
        } else {
            ledger.admit_kind(
                original.clone(),
                tenant.clone(),
                Kind::stream(),
                Units {
                    journal: 1,
                    receipts: 1,
                },
                Scope::All,
                journal,
                receipts,
            )
        }
        .map_err(|_| Error::new("capacity-exceeded", "Stream admission capacity exhausted"))?;
        Ok(StreamHold {
            service: self.clone(),
            original,
            keep: false,
        })
    }
}

impl StreamHold {
    pub(crate) fn accepted(&mut self) {
        self.keep = true;
    }
    pub(crate) fn completed(&mut self, unknown: bool) -> Result<()> {
        if unknown {
            self.service
                .carriers
                .capacity()
                .advance(&self.original, StreamStage::Later)
                .map_err(|_| Error::storage())?;
        } else {
            self.keep = false;
        }
        Ok(())
    }
}

impl Drop for StreamHold {
    fn drop(&mut self) {
        if !self.keep {
            self.service.carriers.capacity().release(&self.original);
        }
    }
}
