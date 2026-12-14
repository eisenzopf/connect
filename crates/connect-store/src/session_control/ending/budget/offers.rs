//! An accepted offer owns the finish fan-out and, independently, one
//! later retirement fan-out. Only a Ready or Unknown outcome retains it.
use super::*;
use durable::{OperationRecord, OperationState};

pub(super) enum Offer {
    Pending {
        accepted_revision: u64,
        reserve: u64,
    },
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
        let reserve = match self.offers.get_mut(&row.op) {
            Some(Offer::Pending {
                accepted_revision,
                reserve,
            }) if *accepted_revision == row.accepted_revision => *reserve,
            Some(Offer::Live { receipt, .. })
                if receipt.state == OperationState::Unknown
                    && receipt.accepted == row.accepted_revision
                    && receipt.revision.checked_add(1) == Some(row.revision) =>
            {
                // A later settlement cannot spend the finish twice. Keep
                // retirement only for the now-confirmed successful offer.
                if row.state == OperationState::Succeeded {
                    receipt.state = row.state;
                    receipt.revision = row.revision;
                } else if matches!(
                    row.state,
                    OperationState::Failed | OperationState::Cancelled
                ) {
                    self.release(row.op);
                }
                return;
            }
            _ => return,
        };
        let audience = reserve - 1;
        if audience == 0
            || !matches!(
                row.state,
                OperationState::Succeeded | OperationState::Unknown
            )
        {
            self.release(row.op);
            return;
        }
        self.charged.events -= reserve;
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
        if let Some(end) = self.held.remove(&key) {
            self.charged = self.charged.less(end.units);
        }
        if let Some(hold) = self.replacements.remove(&key) {
            self.charged.events -= hold.deliveries;
        }
        if let Some(offer) = self.offers.remove(&key) {
            self.charged.events -= match offer {
                Offer::Pending { reserve, .. } => 2 * reserve - 1,
                Offer::Live { receipt, .. } => receipt.audience,
            };
        }
    }

    pub(super) fn replacement(&self, row: &OperationRecord) -> Option<&Replacement> {
        // A retry after Interrupted keeps the same op key but advances its
        // acceptance revision. The close-out of the old attempt cannot spend
        // or release a retry admitted in the same commit group.
        let hold = self.replacements.get(&row.op)?;
        (hold.accepted_revision == row.accepted_revision).then_some(hold)
    }

    pub(super) fn owns_end(&self, row: &OperationRecord) -> bool {
        self.held
            .get(&row.op)
            .is_some_and(|end| end.accepted_revision == row.accepted_revision)
    }

    pub(super) fn allowance(&self, row: &OperationRecord) -> u64 {
        // The first finish advances once from Accepted or twice via
        // Committing. Unknown can only follow Committing, so its later
        // reconciliation cannot draw the same promise in this group.
        if !matches!(row.revision.checked_sub(row.accepted_revision), Some(1 | 2)) {
            return 0;
        }
        match row.command {
            durable::Command::ConnectionReplace => {
                self.replacement(row).map_or(0, |hold| hold.deliveries)
            }
            // Only the issuer's operation_updated crosses the durable
            // append boundary. The projection writes the other deliveries.
            durable::Command::SessionEnd if self.owns_end(row) => 1,
            durable::Command::ConnectionOffer => match self.offers.get(&row.op) {
                Some(Offer::Pending {
                    accepted_revision,
                    reserve,
                }) if *accepted_revision == row.accepted_revision => *reserve,
                _ => 0,
            },
            _ => 0,
        }
    }
}
