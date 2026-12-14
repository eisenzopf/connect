//! An accepted offer owns the finish fan-out and, independently, one
//! later retirement fan-out. Only a Ready or Unknown outcome retains it.
use super::*;
use durable::{OperationRecord, OperationState};

pub(super) enum Offer {
    Pending(u64),
    Live {
        receipt: Box<Receipt>,
        retiring: bool,
    },
}

// Retain the immutable binding of this original, never the negotiation
// outcome payload. The source is already shared with the live operation.
pub(super) struct Receipt {
    owner: durable::PrincipalKey,
    epoch: u64,
    journal: Option<i64>,
    accepted_at: i64,
    id: Vec<u8>,
    digest: [u8; 32],
    source: Option<Arc<durable::OperationSource>>,
    accepted: u64,
    revision: u64,
    state: OperationState,
    audience: u64,
}

impl Receipt {
    fn matches(&self, row: &OperationRecord, count: usize) -> bool {
        self.owner == row.owner
            && self.epoch == row.owner_epoch
            && self.journal == row.journal
            && self.accepted_at == row.accepted_at
            && self.id == row.operation_id
            && self.digest == row.digest
            && self.source == row.source
            && self.accepted == row.accepted_revision
            && self.revision == row.revision
            && self.state == row.state
            && self.audience == count as u64
    }
}

impl Totals {
    pub(super) fn retire(&mut self, row: &OperationRecord, count: usize) -> durable::Result<()> {
        if let Some(Offer::Live { receipt, retiring }) = self.offers.get_mut(&row.op) {
            if !*retiring && receipt.matches(row, count) {
                *retiring = true;
                return Ok(());
            }
        }
        Err(durable::Error::Conflict(
            "no matching committed offer lifetime",
        ))
    }

    pub(super) fn cancel_retirement(&mut self, key: durable::OpKey) {
        if let Some(Offer::Live { retiring, .. }) = self.offers.get_mut(&key) {
            *retiring = false;
        }
    }

    pub(super) fn finish_offer(&mut self, row: &OperationRecord) {
        let Some(Offer::Pending(reserve)) = self.offers.get(&row.op) else {
            return;
        };
        let audience = *reserve - 1;
        if audience == 0
            || !matches!(
                row.state,
                OperationState::Succeeded | OperationState::Unknown
            )
        {
            self.release(row.op);
            return;
        }
        self.charged.events -= *reserve;
        let receipt = Box::new(Receipt {
            owner: row.owner,
            epoch: row.owner_epoch,
            journal: row.journal,
            accepted_at: row.accepted_at,
            id: row.operation_id.clone(),
            digest: row.digest,
            source: row.source.clone(),
            accepted: row.accepted_revision,
            revision: row.revision,
            state: row.state,
            audience,
        });
        self.offers.insert(
            row.op,
            Offer::Live {
                receipt,
                retiring: false,
            },
        );
    }

    pub(super) fn release(&mut self, key: durable::OpKey) {
        if let Some(units) = self.held.remove(&key) {
            self.charged = self.charged.less(units);
        }
        if let Some(offer) = self.offers.remove(&key) {
            self.charged.events -= match offer {
                Offer::Pending(reserve) => 2 * reserve - 1,
                Offer::Live { receipt, .. } => receipt.audience,
            };
        }
    }

    pub(super) fn allowance(&self, row: &OperationRecord) -> u64 {
        if self.held.contains_key(&row.op) {
            // Only the issuer's operation_updated row crosses the durable
            // append boundary. The projection writes the other deliveries.
            return 1;
        }
        match self.offers.get(&row.op) {
            Some(Offer::Pending(reserve)) => *reserve,
            _ => 0,
        }
    }
}
