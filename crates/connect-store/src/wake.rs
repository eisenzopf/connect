//! Release notification for in-process Store waits.
//!
//! A releasing side calls `notify` after the guarded state changed; a waiter
//! records `seen` before its nonblocking attempt and, if that attempt was
//! busy, blocks until a later notification, its deadline or its cancellation.
//! Nothing here grants authority: every waiter retries its own full
//! nonblocking attempt (and checks) after waking.
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct Signal {
    epoch: Mutex<u64>,
    changed: Condvar,
    async_waiters: std::sync::OnceLock<event_listener::Event>,
}
impl Signal {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    /// The notification count before a nonblocking attempt.
    pub(crate) fn seen(&self) -> u64 {
        self.epoch.lock().map(|epoch| *epoch).unwrap_or(u64::MAX)
    }
    /// Register before attempting admission so a release between failure
    /// and the first asynchronous poll is retained.
    pub(crate) fn listen(&self) -> event_listener::EventListener {
        self.async_waiters.get_or_init(Default::default).listen()
    }
    /// The guarded state changed: wake every waiter.
    pub(crate) fn notify(&self) {
        if let Ok(mut epoch) = self.epoch.lock() {
            *epoch = epoch.wrapping_add(1);
        }
        self.changed.notify_all();
        if let Some(waiters) = self.async_waiters.get() {
            waiters.notify(usize::MAX);
        }
    }
    /// Blocks until a notification after `seen`, `until`, or `stop()`.
    /// `slice` bounds one block for a holder that cannot notify (another
    /// process); None blocks until notified or `until`.
    pub(crate) fn wait_past(
        &self,
        seen: u64,
        until: Instant,
        slice: Option<Duration>,
        stop: impl Fn() -> bool,
    ) {
        let Ok(mut epoch) = self.epoch.lock() else {
            return;
        };
        let began = Instant::now();
        let until = slice.map_or(until, |slice| until.min(began + slice));
        while *epoch == seen && !stop() {
            let now = Instant::now();
            if now >= until {
                return;
            }
            match self.changed.wait_timeout(epoch, until - now) {
                Ok((next, _)) => epoch = next,
                Err(_) => return,
            }
        }
    }
}
/// Notifies when dropped; declare it after the guard whose release it reports.
pub(crate) struct Released(pub(crate) Arc<Signal>);
impl Drop for Released {
    fn drop(&mut self) {
        self.0.notify();
    }
}

/// A read-write lock whose every guard notifies `released` when dropped, so
/// a waiter can block until the holder is gone instead of polling.
pub(crate) struct NotifyingRwLock<T> {
    lock: std::sync::RwLock<T>,
    pub(crate) released: Arc<Signal>,
}
/// A guard of `NotifyingRwLock`; the guard is released before the notice.
pub(crate) struct Notifying<G> {
    guard: G,
    _released: Released,
}
impl<G: std::ops::Deref> std::ops::Deref for Notifying<G> {
    type Target = G::Target;
    fn deref(&self) -> &G::Target {
        &self.guard
    }
}
impl<G: std::ops::DerefMut> std::ops::DerefMut for Notifying<G> {
    fn deref_mut(&mut self) -> &mut G::Target {
        &mut self.guard
    }
}
type ReadGuard<'a, T> = Notifying<std::sync::RwLockReadGuard<'a, T>>;
type WriteGuard<'a, T> = Notifying<std::sync::RwLockWriteGuard<'a, T>>;
impl<T> NotifyingRwLock<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            lock: std::sync::RwLock::new(value),
            released: Signal::new(),
        }
    }
    fn wrap<G>(&self, guard: G) -> Notifying<G> {
        Notifying {
            guard,
            _released: Released(self.released.clone()),
        }
    }
    pub(crate) fn read(&self) -> std::sync::LockResult<ReadGuard<'_, T>> {
        self.lock
            .read()
            .map(|g| self.wrap(g))
            .map_err(|p| std::sync::PoisonError::new(self.wrap(p.into_inner())))
    }
    pub(crate) fn write(&self) -> std::sync::LockResult<WriteGuard<'_, T>> {
        self.lock
            .write()
            .map(|g| self.wrap(g))
            .map_err(|p| std::sync::PoisonError::new(self.wrap(p.into_inner())))
    }
    pub(crate) fn try_read(&self) -> std::sync::TryLockResult<ReadGuard<'_, T>> {
        self.lock
            .try_read()
            .map(|g| self.wrap(g))
            .map_err(|e| match e {
                std::sync::TryLockError::WouldBlock => std::sync::TryLockError::WouldBlock,
                std::sync::TryLockError::Poisoned(p) => std::sync::TryLockError::Poisoned(
                    std::sync::PoisonError::new(self.wrap(p.into_inner())),
                ),
            })
    }
    pub(crate) fn try_write(&self) -> std::sync::TryLockResult<WriteGuard<'_, T>> {
        self.lock
            .try_write()
            .map(|g| self.wrap(g))
            .map_err(|e| match e {
                std::sync::TryLockError::WouldBlock => std::sync::TryLockError::WouldBlock,
                std::sync::TryLockError::Poisoned(p) => std::sync::TryLockError::Poisoned(
                    std::sync::PoisonError::new(self.wrap(p.into_inner())),
                ),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// One exclusive guard like the primary connection: the guard drops
    /// before its notice. None means the waiter reached its deadline.
    fn acquire<'a>(
        lock: &'a Mutex<u64>,
        signal: &Arc<Signal>,
        until: Instant,
    ) -> Option<(std::sync::MutexGuard<'a, u64>, Released)> {
        loop {
            let seen = signal.seen();
            match lock.try_lock() {
                Ok(guard) => return Some((guard, Released(signal.clone()))),
                Err(std::sync::TryLockError::Poisoned(p)) => {
                    return Some((p.into_inner(), Released(signal.clone())))
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    if Instant::now() >= until {
                        return None;
                    }
                    signal.wait_past(seen, until, None, || false);
                }
            }
        }
    }

    #[test]
    fn many_waiters_on_a_short_held_guard_never_reach_their_deadline() {
        let lock = Arc::new(Mutex::new(0u64));
        let signal = Signal::new();
        let timeouts = Arc::new(AtomicUsize::new(0));
        let (threads, rounds) = (32, 300);
        let workers = (0..threads)
            .map(|_| {
                let (lock, signal, timeouts) = (lock.clone(), signal.clone(), timeouts.clone());
                std::thread::spawn(move || {
                    for _ in 0..rounds {
                        // Far longer than all rounds of all threads need when
                        // every release wakes its waiters.
                        let until = Instant::now() + Duration::from_secs(5);
                        match acquire(&lock, &signal, until) {
                            Some((mut guard, _released)) => {
                                *guard += 1;
                                std::hint::spin_loop();
                            }
                            None => {
                                timeouts.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                })
            })
            .collect::<Vec<_>>();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(timeouts.load(Ordering::Relaxed), 0);
        assert_eq!(*lock.lock().unwrap(), (threads * rounds) as u64);
    }

    #[test]
    fn many_waiters_on_a_notifying_rwlock_writer_never_reach_their_deadline() {
        let lock = Arc::new(NotifyingRwLock::new(0u64));
        let timeouts = Arc::new(AtomicUsize::new(0));
        let (threads, rounds) = (32, 300);
        let workers = (0..threads)
            .map(|index| {
                let (lock, timeouts) = (lock.clone(), timeouts.clone());
                std::thread::spawn(move || {
                    for _ in 0..rounds {
                        let until = Instant::now() + Duration::from_secs(5);
                        loop {
                            let seen = lock.released.seen();
                            let done = if index % 4 == 0 {
                                lock.try_write().map(|mut g| *g += 1).is_ok()
                            } else {
                                lock.try_read().map(|g| *g).is_ok()
                            };
                            if done {
                                break;
                            }
                            if Instant::now() >= until {
                                timeouts.fetch_add(1, Ordering::Relaxed);
                                break;
                            }
                            lock.released.wait_past(seen, until, None, || false);
                        }
                    }
                })
            })
            .collect::<Vec<_>>();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(timeouts.load(Ordering::Relaxed), 0);
        assert_eq!(*lock.read().unwrap(), (8 * rounds) as u64);
    }

    #[test]
    fn a_holder_that_panics_still_wakes_its_waiter() {
        let lock = Arc::new(Mutex::new(0u64));
        let signal = Signal::new();
        let held = Arc::new(std::sync::Barrier::new(2));
        let holder = {
            let (lock, signal, held) = (lock.clone(), signal.clone(), held.clone());
            std::thread::spawn(move || {
                let _held = acquire(&lock, &signal, Instant::now() + Duration::from_secs(1));
                held.wait();
                std::thread::sleep(Duration::from_millis(20));
                panic!("holder panics while holding the guard");
            })
        };
        held.wait();
        let began = Instant::now();
        let acquired = acquire(&lock, &signal, began + Duration::from_secs(5));
        assert!(acquired.is_some());
        assert!(began.elapsed() < Duration::from_secs(2));
        drop(acquired);
        assert!(holder.join().is_err());
    }
}
