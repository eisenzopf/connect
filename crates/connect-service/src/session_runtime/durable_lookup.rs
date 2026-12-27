//! One cold operation lookup for both owners. A present record belonging
//! to any other command must not become permission for a new replacement.
use super::{durable, owner_key, record_of, DurableBinding, OperationKey};
use crate::session_runtime::replace::observation::{
    Lookup, ReplacementObservation, RuntimeObservation,
};
use connect_protocol::{Error, Result};

impl DurableBinding {
    fn retired_device(&self, key: &OperationKey) -> Result<Option<RuntimeObservation>> {
        self.durable
            .expired_device(owner_key(key), key.operation.as_bytes())
            .map_err(|_| Error::storage())?
            .map(|w| {
                crate::session_runtime::offer_journal::Observation::retired(
                    key,
                    self.record_id(w.op),
                    &w,
                )
                .map(RuntimeObservation::Offer)
            })
            .transpose()
    }
}

impl Lookup for DurableBinding {
    fn expired(&self, key: &OperationKey) -> Result<Option<ReplacementObservation>> {
        self.durable
            .expired_replacement(owner_key(key), key.operation.as_bytes())
            .map_err(|e| match e {
                durable::Error::Forbidden(_) => Error::forbidden(),
                _ => Error::storage(),
            })?
            .map(|witness| {
                ReplacementObservation::expired(key, &self.record_id(witness.op), &witness)
            })
            .transpose()
    }

    fn lookup(&self, key: &OperationKey) -> Result<Option<RuntimeObservation>> {
        if let Some(retired) = self.retired_device(key)? {
            return Ok(Some(retired));
        }
        if let Some(live) = self.offers.observe(key)? {
            return Ok(Some(RuntimeObservation::Offer(live)));
        }
        let Some(row) = self.read_operation(key).map_err(|_| Error::storage())? else {
            // The ordered read may have crossed an explicit maintenance
            // commit since classification first checked the expiry index.
            if let Some(retired) = self.retired_device(key)? {
                return Ok(Some(retired));
            }
            return Ok(self.expired(key)?.map(RuntimeObservation::Replacement));
        };
        if row.owner != owner_key(key) || row.operation_id != key.operation.as_bytes() {
            return Err(Error::forbidden());
        }
        let id = self.record_id(row.op);
        Ok(Some(match row.command {
            durable::Command::SessionEnd => {
                RuntimeObservation::SessionEnd(crate::session_runtime::ending::Observation::stored(
                    key,
                    id,
                    &row,
                    self.durable.ids(),
                )?)
            }
            durable::Command::ConnectionReplace => {
                let saved =
                    record_of(&row, key, &id, self.durable.ids()).map_err(|_| Error::storage())?;
                RuntimeObservation::Replacement(ReplacementObservation::stored(key, saved)?)
            }
            durable::Command::ConnectionOffer
            | durable::Command::ConnectionEnd
            | durable::Command::ConnectionUpdate
            | durable::Command::CapabilityAdvertise
            | durable::Command::StreamSubscribe
            | durable::Command::StreamUnsubscribe
            | durable::Command::StreamReconcile => {
                RuntimeObservation::Offer(self.offers.after_read(key, id, row, &self.durable)?)
            }
            _ => return Err(Error::forbidden()),
        }))
    }
}
