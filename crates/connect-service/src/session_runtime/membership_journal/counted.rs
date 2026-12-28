//! The holders of a conversation's room cell and of its receipts turn are
//! counted, and a notice is raised when a count returns to zero.
//!
//! A read of the conversation must not be taken while a Session change is
//! between its write and its place in the live view. It used to find that
//! out by trying both locks, so two reads refused each other, and a read
//! refused the save of a handoff, a private talk or a return, which only
//! tries them. A read now looks at the counts and takes no lock. Nothing
//! ever waits for a reader.
//!
//! The count goes up directly after the lock is got and comes down when the
//! guard is dropped, on every path: an error, a cancelled future, a panic.
use super::host::Activated;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use tokio::sync::{
    Mutex, MutexGuard, Notify, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard,
    RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError,
};

/// How many hold one lock now, and the notice of their going.
#[derive(Default)]
pub(crate) struct Tally {
    held: AtomicUsize,
    idle: Notify,
}

impl Tally {
    fn enter(self: &Arc<Self>) -> Arc<Self> {
        self.held.fetch_add(1, Ordering::AcqRel);
        self.clone()
    }
    fn leave(&self) {
        if self.held.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.idle.notify_waiters();
        }
    }
    pub(crate) fn held(&self) -> bool {
        self.held.load(Ordering::Acquire) != 0
    }
    /// Something else that a read looks at has changed.
    pub(crate) fn changed(&self) {
        self.idle.notify_waiters();
    }
    /// Take this before the look, so that a change during it is not missed.
    pub(crate) fn notice(&self) -> tokio::sync::futures::Notified<'_> {
        self.idle.notified()
    }
}

/// A guard that counts as a holder for as long as it lives.
pub(crate) struct Held<G> {
    // Dropped before `tally` counts down: fields drop in this order.
    guard: G,
    tally: Counted,
}
struct Counted(Arc<Tally>);
impl Drop for Counted {
    fn drop(&mut self) {
        self.0.leave();
    }
}
impl<G> Held<G> {
    fn new(guard: G, tally: &Arc<Tally>) -> Self {
        Self {
            guard,
            tally: Counted(tally.enter()),
        }
    }
}
impl<G> std::fmt::Debug for Held<G> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Held")
    }
}
impl<G: Deref> Deref for Held<G> {
    type Target = G::Target;
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}
impl<G: DerefMut> DerefMut for Held<G> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

/// The receipts turn of one conversation. See the lock order on
/// `Directory::receipts`.
#[derive(Clone, Default)]
pub(crate) struct Receipts {
    lock: Arc<RwLock<()>>,
    tally: Arc<Tally>,
}

pub(crate) type ReceiptsRead = Held<OwnedRwLockReadGuard<()>>;
pub(crate) type ReceiptsWrite = Held<OwnedRwLockWriteGuard<()>>;

impl Receipts {
    pub(crate) fn tally(&self) -> &Arc<Tally> {
        &self.tally
    }
    pub(crate) async fn read(&self) -> Held<RwLockReadGuard<'_, ()>> {
        Held::new(self.lock.read().await, &self.tally)
    }
    pub(crate) async fn write(&self) -> Held<RwLockWriteGuard<'_, ()>> {
        Held::new(self.lock.write().await, &self.tally)
    }
    pub(crate) fn try_read(&self) -> Result<Held<RwLockReadGuard<'_, ()>>, TryLockError> {
        Ok(Held::new(self.lock.try_read()?, &self.tally))
    }
    pub(crate) fn try_write(&self) -> Result<Held<RwLockWriteGuard<'_, ()>>, TryLockError> {
        Ok(Held::new(self.lock.try_write()?, &self.tally))
    }
    pub(crate) async fn read_owned(self) -> ReceiptsRead {
        Held::new(self.lock.read_owned().await, &self.tally)
    }
    pub(crate) async fn write_owned(self) -> ReceiptsWrite {
        Held::new(self.lock.write_owned().await, &self.tally)
    }
    pub(crate) fn try_read_owned(self) -> Result<ReceiptsRead, TryLockError> {
        Ok(Held::new(self.lock.try_read_owned()?, &self.tally))
    }
    pub(crate) fn try_write_owned(self) -> Result<ReceiptsWrite, TryLockError> {
        Ok(Held::new(self.lock.try_write_owned()?, &self.tally))
    }
}

/// What a read needs of the room cell, kept beside it so that the read
/// takes no lock. It is renewed whenever a holder of the cell lets go.
#[derive(Clone)]
pub(super) struct Seen {
    pub(super) provision: connect_store::RuntimeSessionDirectory,
    pub(super) directory: Arc<super::Directory>,
}

/// The room cell of one conversation.
#[derive(Default)]
pub(super) struct Cell {
    lock: Arc<Mutex<Option<Activated>>>,
    tally: Arc<Tally>,
    seen: Arc<StdRwLock<Option<Seen>>>,
}

/// A holder of the room cell. What it leaves in the cell is what the next
/// read sees.
pub(super) struct CellGuard<G: Deref<Target = Option<Activated>>> {
    held: Held<G>,
    seen: Arc<StdRwLock<Option<Seen>>>,
}
impl<G: Deref<Target = Option<Activated>>> std::fmt::Debug for CellGuard<G> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CellGuard")
    }
}
impl<G: Deref<Target = Option<Activated>>> Drop for CellGuard<G> {
    fn drop(&mut self) {
        let now = self.held.as_ref().map(|active| Seen {
            provision: active.provision.clone(),
            directory: active.directory.clone(),
        });
        if let Ok(mut seen) = self.seen.write() {
            *seen = now;
        }
        // `held` is dropped after this: the lock, then the count.
    }
}
impl<G: Deref<Target = Option<Activated>>> Deref for CellGuard<G> {
    type Target = Option<Activated>;
    fn deref(&self) -> &Self::Target {
        &self.held
    }
}
impl<G: DerefMut<Target = Option<Activated>>> DerefMut for CellGuard<G> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.held
    }
}

impl Cell {
    fn guard<G: Deref<Target = Option<Activated>>>(&self, guard: G) -> CellGuard<G> {
        CellGuard {
            held: Held::new(guard, &self.tally),
            seen: self.seen.clone(),
        }
    }
    pub(super) fn tally(&self) -> &Arc<Tally> {
        &self.tally
    }
    pub(super) fn seen(&self) -> Option<Seen> {
        self.seen.read().ok().and_then(|seen| seen.clone())
    }
    pub(super) async fn lock(&self) -> CellGuard<MutexGuard<'_, Option<Activated>>> {
        self.guard(self.lock.lock().await)
    }
    pub(super) fn try_lock(
        &self,
    ) -> Result<CellGuard<MutexGuard<'_, Option<Activated>>>, TryLockError> {
        Ok(self.guard(self.lock.try_lock()?))
    }
    pub(super) fn try_lock_owned(
        &self,
    ) -> Result<CellGuard<OwnedMutexGuard<Option<Activated>>>, TryLockError> {
        Ok(self.guard(self.lock.clone().try_lock_owned()?))
    }
}
