//! One cold operation lookup for both owners. A present record belonging
//! to any other command must not become permission for a new replacement.
use super::{durable, owner_key, record_of, DurableBinding, OperationKey};
use crate::session_runtime::replace::observation::{
    Lookup, ReplacementObservation, RuntimeObservation,
};
use connect_protocol::{Error, Result};

impl Lookup for DurableBinding {
    fn lookup(&self, key: &OperationKey) -> Result<Option<RuntimeObservation>> {
        if let Some(live) = self.offers.observe(key)? {
            return Ok(Some(RuntimeObservation::Offer(live)));
        }
        let Some(row) = self.read_operation(key).map_err(|_| Error::storage())? else {
            return Ok(None);
        };
        if row.owner != owner_key(key) || row.operation_id != key.operation.as_bytes() {
            return Err(Error::forbidden());
        }
        let id = self.record_id(row.op);
        Ok(Some(match row.command {
            durable::Command::SessionEnd => RuntimeObservation::SessionEnd(
                crate::session_runtime::ending::Observation::stored(key, id, &row)?,
            ),
            durable::Command::ConnectionReplace => {
                let saved = record_of(&row, key, &id).map_err(|_| Error::storage())?;
                RuntimeObservation::Replacement(ReplacementObservation::stored(key, saved)?)
            }
            durable::Command::ConnectionOffer
            | durable::Command::ConnectionEnd
            | durable::Command::ConnectionUpdate
            | durable::Command::CapabilityAdvertise
            | durable::Command::StreamSubscribe
            | durable::Command::StreamUnsubscribe
            | durable::Command::StreamReconcile => RuntimeObservation::Offer(
                self.offers.after_read(key, id, row, self.durable.ids())?,
            ),
            _ => return Err(Error::forbidden()),
        }))
    }
}
