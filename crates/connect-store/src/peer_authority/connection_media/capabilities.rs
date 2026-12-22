//! Descriptor notifications use original source facts and fresh joint policy.
use super::*;

impl Store {
    /// Inspect the Session's published descriptor under the queue lock so a
    /// delayed enqueue cannot replace a newer descriptor. This grants no IO.
    pub fn native_capability_is_latest(
        &self,
        source: &NativeMediaOrigin,
        record: &str,
        payload: &serde_json::Value,
    ) -> Result<bool> {
        current_owner(self, source)?;
        source
            .session_advertisement_current(record, payload)
            .ok_or_else(Error::forbidden)
    }

    /// Fresh original source and exact current recipient fences are acquired
    /// together, outside engine locks. Keep the returned read through actual
    /// reliable IO. Core additionally enforces original/current private groups.
    pub fn try_native_capability_delivery_read(
        &self,
        target: &NativeMediaOrigin,
        source: &NativeMediaOrigin,
        record: &str,
        payload: &serde_json::Value,
    ) -> Result<NativeMediaRead> {
        self.session_capability_read(target, source, record, payload)
    }
}
