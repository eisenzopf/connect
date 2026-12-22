//! Release notification for in-process Store waits.
//!
//! A releasing side calls `notify` after the guarded state changed; a waiter
//! records `seen` before its nonblocking attempt and, if that attempt was
//! busy, blocks until a later notification, its deadline or its cancellation.
//! Nothing here grants authority: every waiter retries its own full
//! nonblocking attempt (and checks) after waking.
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex,
};
#[cfg(test)]
use std::time::Duration;
use std::time::Instant;

#[derive(Default)]
pub(crate) struct Signal {
    epoch: Mutex<u64>,
    changed: Condvar,
    /// Waiters for one exclusive guard, oldest first. See `Turn`.
    turns: Mutex<Turns>,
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
        self.advance(usize::MAX);
    }
    /// One guard was released. Only the oldest `Turn` can use it, so only
    /// that one wakes; every other kind of waiter still does.
    fn released(&self) {
        self.advance(1);
    }
    fn advance(&self, turns: usize) {
        if let Ok(mut epoch) = self.epoch.lock() {
            *epoch = epoch.wrapping_add(1);
        }
        crate::release_wait::note_own(self);
        self.changed.notify_all();
        if let Some(waiters) = self.async_waiters.get() {
            waiters.notify(usize::MAX);
        }
        self.wake_turns(turns);
    }
    fn turns(&self) -> std::sync::MutexGuard<'_, Turns> {
        self.turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    fn wake_turns(&self, count: usize) {
        let mut turns = self.turns();
        for _ in 0..count {
            let Some((_, parked)) = turns.parked.pop_first() else {
                return;
            };
            parked.woken.store(true, Ordering::Release);
            parked.changed.notify_one();
        }
    }
    /// Block until notified or the deadline. A change to the stop
    /// condition must also signal the waiter.
    pub(crate) fn wait_past(&self, seen: u64, until: Instant, stop: impl Fn() -> bool) {
        let Ok(mut epoch) = self.epoch.lock() else {
            return;
        };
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

#[derive(Default)]
struct Turns {
    next: u64,
    parked: BTreeMap<u64, Arc<Parked>>,
}
#[derive(Default)]
struct Parked {
    woken: AtomicBool,
    changed: Condvar,
}

/// One waiter's place in line for an exclusive guard whose every release
/// drops a `Released`. Waking all waiters for one guard lets one of them lose
/// every race until its deadline. Here a release wakes the oldest only, and a
/// waiter that loses the guard to a newcomer keeps its place.
///
/// A woken waiter owes the line an attempt. Refused, it waits again and the
/// guard's holder wakes the next. If it leaves instead, dropping the turn
/// passes the wake on.
pub(crate) struct Turn<'a> {
    signal: &'a Signal,
    place: Option<u64>,
    woken: bool,
}
impl<'a> Turn<'a> {
    pub(crate) fn new(signal: &'a Signal) -> Self {
        Self {
            signal,
            place: None,
            woken: false,
        }
    }
    /// The guard is held; its own release wakes the next waiter.
    pub(crate) fn taken(mut self) {
        self.woken = false;
    }
    /// Like `Signal::wait_past`, after an attempt refused by this guard.
    pub(crate) fn wait_past(&mut self, seen: u64, until: Instant, stop: impl Fn() -> bool) {
        self.woken = false;
        let parked = Arc::new(Parked::default());
        let mut turns = self.signal.turns();
        // A release advances the count before it looks for a parked waiter.
        if self.signal.seen() != seen {
            return;
        }
        let place = *self.place.get_or_insert_with(|| {
            turns.next += 1;
            turns.next
        });
        turns.parked.insert(place, parked.clone());
        while !parked.woken.load(Ordering::Acquire) && !stop() {
            let now = Instant::now();
            if now >= until {
                break;
            }
            turns = match parked.changed.wait_timeout(turns, until - now) {
                Ok((next, _)) => next,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        turns.parked.remove(&place);
        self.woken = parked.woken.load(Ordering::Acquire);
    }
}
impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if self.woken {
            self.signal.wake_turns(1);
        }
    }
}

impl std::task::Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.notify();
    }
}
/// Notifies when dropped; declare it after the guard whose release it reports.
pub(crate) struct Released(pub(crate) Arc<Signal>);
impl Drop for Released {
    fn drop(&mut self) {
        self.0.released();
    }
}

/// A read-write lock whose every guard notifies `released` when dropped, so
/// a waiter can block until the holder is gone instead of polling.
pub(crate) struct NotifyingRwLock<T> {
    lock: std::sync::RwLock<T>,
    pub(crate) released: Arc<Signal>,
    // A parked authority observer must also see a failed metadata writer
    // even when the writer made no filesystem changes.
    pub(crate) poisoned: Arc<event_listener::Event>,
}
struct PoisonNotice(Option<Arc<event_listener::Event>>);
impl Drop for PoisonNotice {
    fn drop(&mut self) {
        if std::thread::panicking() {
            if let Some(changed) = &self.0 {
                changed.notify(usize::MAX);
            }
        }
    }
}
/// A guard of `NotifyingRwLock`; the guard is released before the notice.
pub(crate) struct Notifying<G> {
    guard: G,
    _released: Released,
    _poison: PoisonNotice,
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
            poisoned: Arc::default(),
        }
    }
    fn wrap<G>(&self, guard: G) -> Notifying<G> {
        Notifying {
            guard,
            _released: Released(self.released.clone()),
            _poison: PoisonNotice(None),
        }
    }
    fn wrap_writer<G>(&self, guard: G) -> Notifying<G> {
        let mut wrapped = self.wrap(guard);
        wrapped._poison = PoisonNotice(Some(self.poisoned.clone()));
        wrapped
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
            .map(|g| self.wrap_writer(g))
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
            .map(|g| self.wrap_writer(g))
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
    use std::sync::atomic::AtomicUsize;

    /// One exclusive guard like the primary connection: the guard drops
    /// before its notice. None means the waiter reached its deadline.
    fn acquire<'a>(
        lock: &'a Mutex<u64>,
        signal: &Arc<Signal>,
        until: Instant,
    ) -> Option<(std::sync::MutexGuard<'a, u64>, Released)> {
        let mut turn = Turn::new(signal);
        loop {
            let seen = signal.seen();
            match lock.try_lock() {
                Ok(guard) => {
                    turn.taken();
                    return Some((guard, Released(signal.clone())));
                }
                Err(std::sync::TryLockError::Poisoned(p)) => {
                    return Some((p.into_inner(), Released(signal.clone())))
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    if Instant::now() >= until {
                        return None;
                    }
                    turn.wait_past(seen, until, || false);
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
                            Some((mut guard, released)) => {
                                *guard += 1;
                                std::hint::spin_loop();
                                // Unlock, then notify, as every production
                                // guard does. Pattern bindings would drop the
                                // notice first and wake waiters too early.
                                drop(guard);
                                drop(released);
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
                            lock.released.wait_past(seen, until, || false);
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

    /// Park `count` waiters in a known order.
    fn park_in_order(
        signal: &Arc<Signal>,
        count: u64,
        woken: impl Fn(u64, Turn<'_>) + Clone + Send + 'static,
    ) -> Vec<std::thread::JoinHandle<()>> {
        (1..=count)
            .map(|index| {
                let (line, run) = (signal.clone(), woken.clone());
                let waiter = std::thread::spawn(move || {
                    let mut turn = Turn::new(&line);
                    let until = Instant::now() + Duration::from_secs(30);
                    turn.wait_past(line.seen(), until, || false);
                    run(index, turn);
                });
                while signal.turns().next < index {
                    std::thread::yield_now();
                }
                waiter
            })
            .collect()
    }

    #[test]
    fn a_release_wakes_only_the_oldest_waiter() {
        let signal = Signal::new();
        let (sent, order) = std::sync::mpsc::channel();
        let waiters = park_in_order(&signal, 4, move |index, turn| {
            turn.taken();
            sent.send(index).unwrap();
        });
        for index in 1..=4 {
            drop(Released(signal.clone()));
            assert_eq!(order.recv_timeout(Duration::from_secs(5)), Ok(index));
            assert_eq!(signal.turns().parked.len() as u64, 4 - index);
        }
        for waiter in waiters {
            waiter.join().unwrap();
        }
    }

    #[test]
    fn a_woken_waiter_that_leaves_passes_its_wake_on() {
        let signal = Signal::new();
        let (sent, order) = std::sync::mpsc::channel();
        let waiters = park_in_order(&signal, 4, move |index, turn| {
            sent.send(index).unwrap();
            drop(turn);
        });
        drop(Released(signal.clone()));
        for index in 1..=4 {
            assert_eq!(order.recv_timeout(Duration::from_secs(5)), Ok(index));
        }
        for waiter in waiters {
            waiter.join().unwrap();
        }
    }

    #[test]
    fn a_waiter_that_loses_the_guard_keeps_its_place() {
        let signal = Signal::new();
        let (sent, order) = std::sync::mpsc::channel();
        let line = signal.clone();
        let waiters = park_in_order(&signal, 3, move |index, mut turn| {
            if index == 1 {
                // The guard went to a newcomer; wait for its release.
                let until = Instant::now() + Duration::from_secs(30);
                turn.wait_past(line.seen(), until, || false);
            }
            turn.taken();
            sent.send(index).unwrap();
        });
        drop(Released(signal.clone()));
        while signal
            .turns()
            .parked
            .first_key_value()
            .map(|(place, _)| *place)
            != Some(1)
            || signal.seen() != 1
        {
            std::thread::yield_now();
        }
        for index in 1..=3 {
            drop(Released(signal.clone()));
            assert_eq!(order.recv_timeout(Duration::from_secs(5)), Ok(index));
        }
        for waiter in waiters {
            waiter.join().unwrap();
        }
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
