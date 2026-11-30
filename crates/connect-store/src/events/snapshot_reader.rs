//! Bounded, reusable committed SQL readers for control metadata. No cached rows,
//! permission, transaction or source proof survives a completed call.
use crate::*;
use std::sync::{MutexGuard, TryLockError};
pub(crate) struct SnapshotReader(Vec<Mutex<Connection>>);
impl SnapshotReader {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        Self::open_readers(path, 4)
    }

    /// Short signed native Data preflight and replay reads have separate
    /// capacity from public Conversation snapshots and pagination.
    pub(crate) fn open_native_data(path: &Path) -> Result<Self> {
        Self::open_readers(path, 2)
    }

    fn open_readers(path: &Path, count: usize) -> Result<Self> {
        let mut readers = Vec::with_capacity(count);
        for _ in 0..count {
            let c = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(|_| Error::storage())?;
            c.busy_timeout(crate::authority_fences::DEFAULT_WAIT)
                .map_err(|_| Error::storage())?;
            c.execute_batch("PRAGMA query_only=ON")
                .map_err(|_| Error::storage())?;
            readers.push(Mutex::new(c));
        }
        Ok(Self(readers))
    }
    pub(crate) fn take(&self, wait: Option<&AuthorityWait>) -> Result<MutexGuard<'_, Connection>> {
        loop {
            if let Some(wait) = wait {
                wait.check()?;
            }
            for reader in &self.0 {
                match reader.try_lock() {
                    Ok(guard) => return Ok(guard),
                    Err(TryLockError::WouldBlock) => (),
                    Err(TryLockError::Poisoned(_)) => return Err(Error::storage()),
                }
            }
            // A signed peer call returns a typed, pre-effect refusal; its
            // original caller owns retry. No-peer calls use the SAME existing
            // authority deadline and cancellation owner, without spinning.
            match wait {
                Some(wait) => wait.pause()?,
                None => {
                    return Err(Error::new(
                        "authority-busy",
                        "Snapshot metadata readers are already in use",
                    ))
                }
            }
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn with_all_held_for_test<T>(&self, test: impl FnOnce() -> T) -> Result<T> {
        let _readers = (0..self.0.len())
            .map(|_| self.take(None))
            .collect::<Result<Vec<_>>>()?;
        Ok(test())
    }
}
