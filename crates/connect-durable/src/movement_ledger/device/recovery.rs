//! Exclusive startup proves that the previous local device adapters have
//! gone. It cannot establish what an uncertain offer achieved. Keep the
//! immutable outcome and release only the previous registration.
use super::*;
use std::ops::Bound::{Excluded, Unbounded};

pub struct PriorLifetime {
    writer_epoch: u64,
    row: OperationRecord,
    seed: Arc<Seed>,
    release: (u64, u64),
}

impl crate::Durable {
    /// Walk the ordered in-memory index in bounded pages. No audience lookup,
    /// SQL or device invocation is necessary to identify a lost registration.
    pub async fn prior_device_lifetimes(
        &self,
        after: Option<OpKey>,
    ) -> Result<crate::Done<Vec<PriorLifetime>>> {
        let writer_epoch = self.owner_epoch();
        self.read(move |read| {
            let ledger = read.moves.ok_or(Error::Storage)?;
            let mut page = Vec::new();
            let from = after.map_or(Unbounded, Excluded);
            for (_, original) in ledger.by_key.range((from, Unbounded)) {
                let Some(device) = &original.device else {
                    continue;
                };
                let row = &original.row;
                if row.owner_epoch == writer_epoch || !device.live_registration() {
                    continue;
                }
                if row.command != Command::ConnectionOffer
                    || !matches!(
                        (row.state, device.public),
                        (OperationState::Succeeded, Some((1, 1))) | (OperationState::Unknown, None)
                    )
                    || device.seed.target.is_none()
                    || device.seed.delivery.is_none()
                {
                    return Err(BAD);
                }
                page.push(PriorLifetime {
                    writer_epoch,
                    row: row.clone(),
                    seed: device.seed.clone(),
                    release: (
                        device
                            .generation
                            .and_then(|g| g.checked_add(1))
                            .ok_or(BAD)?,
                        2,
                    ),
                });
                if page.len() == 32 {
                    break;
                }
            }
            Ok(page)
        })
        .await
    }
}

impl PriorLifetime {
    pub fn record(&self) -> &OperationRecord {
        &self.row
    }

    pub fn release(&self) -> (u64, u64) {
        self.release
    }

    pub fn endpoint_and_device(&self) -> (&str, &str) {
        let (endpoint, device) = self.seed.target.as_ref().expect("registered offer");
        (endpoint, device)
    }

    pub fn recipients(&self) -> impl ExactSizeIterator<Item = (&str, &str, u64)> {
        let addresses = self.seed.delivery.as_deref().expect("registered offer");
        self.seed
            .subjects
            .iter()
            .zip(addresses)
            .map(|(name, address)| (name.as_str(), address.participant.as_str(), address.epoch))
    }

    /// A page is local to the exact restored writer. A changed owner,
    /// another installation, or a later registration cannot reuse it.
    pub fn stage(&self, tx: &mut Tx<'_>, entries: usize) -> Result<Retirement> {
        if self.writer_epoch != tx.epoch as u64
            || self.row.owner_epoch == self.writer_epoch
            || !tx
                .live
                .moves
                .by_key
                .get(&self.row.op)
                .and_then(|o| o.device.as_ref())
                .is_some_and(|d| Arc::ptr_eq(&d.seed, &self.seed))
        {
            return Err(BAD);
        }
        tx.retire_device(&self.row, self.release.0, self.release.1, entries)
    }
}
