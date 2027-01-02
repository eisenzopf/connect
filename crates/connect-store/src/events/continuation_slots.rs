//! One release signal for every access to the frozen continuation pages,
//! including validation of a later page and diagnostic counts.
use super::{snapshots::Cached, BTreeMap, Store};
use crate::wake::{Notifying, NotifyingRwLock};
use std::sync::{LockResult, RwLockWriteGuard, TryLockError, TryLockResult};

type Entries = BTreeMap<String, Cached>;
type Guard<'a> = Notifying<RwLockWriteGuard<'a, Entries>>;

pub(super) struct Slots(NotifyingRwLock<Entries>);

impl Default for Slots {
    fn default() -> Self {
        Self(NotifyingRwLock::new(Entries::new()))
    }
}

impl Slots {
    // Keep the original exclusive access. The guard drops the lock before
    // notifying, even on early returns from page validation.
    pub(super) fn lock(&self) -> LockResult<Guard<'_>> {
        self.0.write()
    }

    pub(super) fn try_lock(&self) -> TryLockResult<Guard<'_>> {
        self.0.try_write()
    }

    fn available(&self) -> Option<bool> {
        match self.try_lock() {
            Ok(_) => Some(true),
            Err(TryLockError::Poisoned(_)) => Some(false),
            Err(TryLockError::WouldBlock) => None,
        }
    }
}

impl Store {
    /// Keep the real continuation guard through the first poll of a waiting read.
    #[cfg(feature = "test-support")]
    pub fn with_snapshot_slots_held_for_test<T>(
        &self,
        test: impl FnOnce() -> T,
    ) -> connect_protocol::Result<T> {
        let _held = self
            .events
            .snapshots
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        Ok(test())
    }

    /// After a refused publication, wait only if the slots are still locked.
    /// The probe also reports its own unlock. This grants neither a slot nor
    /// authority: the caller must repeat the complete original read.
    pub async fn snapshot_slots_available(&self) -> bool {
        let slots = &self.events.snapshots;
        let released = slots.0.released.listen();
        if let Some(available) = slots.available() {
            return available;
        }
        released.await;
        true
    }
}
