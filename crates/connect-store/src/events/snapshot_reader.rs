//! Bounded, reusable committed SQL readers for control metadata. No cached rows,
//! permission, transaction or source proof survives a completed call.
use crate::*;
use std::sync::{Arc, MutexGuard, TryLockError};
pub(crate) struct SnapshotReader(Vec<Mutex<Connection>>, Arc<crate::wake::Signal>);
/// One checked-out reader; returning it wakes a waiting `take`.
pub(crate) struct Reader<'a> {
    guard: MutexGuard<'a, Connection>,
    // Declared after the guard: reports the unlock.
    _released: crate::wake::Released,
}
impl std::ops::Deref for Reader<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.guard
    }
}
impl std::ops::DerefMut for Reader<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.guard
    }
}
/// The handoff owns a real scene Writer. Even an exclusive SQLite writer
/// must make these queries return promptly so that authority can be released.
pub(crate) struct CutSnapshot<'a>(Reader<'a>);
impl std::ops::Deref for CutSnapshot<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.0
    }
}
impl std::ops::DerefMut for CutSnapshot<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.0
    }
}
impl Drop for CutSnapshot<'_> {
    fn drop(&mut self) {
        // The checkout still exclusively owns this reader. Restore its normal
        // policy before returning it to other control observers.
        let _ = self.0.busy_timeout(crate::authority_fences::DEFAULT_WAIT);
    }
}

impl SnapshotReader {
    pub(crate) fn open(database: &Database) -> Result<Self> {
        Self::open_readers(database, 4)
    }

    /// Short signed native Data preflight and replay reads have separate
    /// capacity from public Conversation snapshots and pagination.
    pub(crate) fn open_native_data(database: &Database) -> Result<Self> {
        Self::open_readers(database, 2)
    }

    fn open_readers(database: &Database, count: usize) -> Result<Self> {
        let mut readers = Vec::with_capacity(count);
        for _ in 0..count {
            readers.push(Mutex::new(
                database.reader(crate::authority_fences::DEFAULT_WAIT)?,
            ));
        }
        Ok(Self(readers, crate::wake::Signal::new()))
    }
    #[cfg_attr(feature = "test-support", track_caller)]
    pub(crate) fn take(&self, wait: Option<&AuthorityWait>) -> Result<Reader<'_>> {
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::taken_by(std::panic::Location::caller());
        loop {
            if let Some(wait) = wait {
                wait.check()?;
            }
            let seen = self.1.seen();
            for reader in &self.0 {
                match reader.try_lock() {
                    Ok(guard) => {
                        return Ok(Reader {
                            guard,
                            _released: crate::wake::Released(self.1.clone()),
                        })
                    }
                    Err(TryLockError::WouldBlock) => (),
                    Err(TryLockError::Poisoned(_)) => return Err(Error::storage()),
                }
            }
            // A signed peer call returns a typed, pre-effect refusal; its
            // original caller owns retry. No-peer calls use the SAME existing
            // authority deadline and cancellation owner, without spinning:
            // a returned reader wakes it.
            match wait {
                Some(wait) => wait.block(&self.1, seen)?,
                None => {
                    super::admission::refused("readers in use");
                    return Err(Error::new("authority-busy", super::admission::READERS));
                }
            }
        }
    }

    /// Resolves once a reader is returned after this call. Ask before the
    /// try whose refusal it is to outlast, so that no return is missed.
    pub(crate) fn returned(&self) -> event_listener::EventListener {
        self.1.listen()
    }

    pub(crate) fn take_for_handoff_cut(
        &self,
        wait: Option<&AuthorityWait>,
    ) -> Result<CutSnapshot<'_>> {
        let reader = self.take(wait)?;
        reader
            .busy_timeout(std::time::Duration::ZERO)
            .map_err(|_| Error::storage())?;
        Ok(CutSnapshot(reader))
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn with_all_held_for_test<T>(&self, test: impl FnOnce() -> T) -> Result<T> {
        let _readers = (0..self.0.len())
            .map(|_| self.take(None))
            .collect::<Result<Vec<_>>>()?;
        Ok(test())
    }
}
