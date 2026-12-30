//! Wait for this Store's in-process release instead of retrying on a timer.
//!
//! An `authority-busy` refusal from a nonblocking Store attempt means another
//! holder of this process kept an authority guard set or the primary SQL
//! connection. Both notify when released. Capture a notice before the
//! attempt; if the attempt is busy, `busy` arms the listeners and then
//! compares the release count. A release by another holder between the
//! capture and the arm resumes at once. The attempt's own guard releases
//! (counted per thread, the attempt being synchronous) never wake it, so a
//! retry cannot spin on itself. Nothing here grants authority: the caller
//! repeats its own full nonblocking attempt after waking.
//!
//! `ReleaseScope` is the same capture for an attempt that runs on another
//! thread or across awaits: it is `Send`, and every thread that runs the
//! attempt's Store work enters it, so those releases count as its own.
//!
//! Every refusing lock names itself to the live captures, so `busy` waits for
//! exactly those locks: a refused attempt that gives back its other locks
//! wakes nobody it did not keep out. Only a busy refusal that named no lock
//! falls back to every release of this Store.
use crate::wake::Signal;
use std::{
    cell::RefCell,
    marker::PhantomData,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
};

/// One live capture: its signal addresses and its own release count.
struct Entry {
    keys: [Option<usize>; 2],
    attempt: Arc<Attempt>,
}

/// What an attempt itself did to its captured signals, on any thread.
#[derive(Default)]
struct Attempt {
    own: AtomicU64,
    /// A lock that reports on one of the signals refused the attempt.
    refused: AtomicBool,
    /// The state that refused the attempt has already changed.
    changed: AtomicBool,
    /// The exact locks that refused the attempt.
    exact: Mutex<Vec<Exact>>,
}
/// One refusing lock's own signal, as a capture of only that signal.
struct Exact {
    signal: Arc<Signal>,
    seen: u64,
    own: u64,
}
impl Attempt {
    fn exact(&self) -> std::sync::MutexGuard<'_, Vec<Exact>> {
        self.exact
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The release count of one or two signals before an attempt, and how many
/// of the later releases the attempt issued itself.
struct Capture {
    signals: [Option<Arc<Signal>>; 2],
    seen: u64,
    attempt: Arc<Attempt>,
}
impl Capture {
    fn new(signals: [Option<Arc<Signal>>; 2]) -> Self {
        let mut capture = Self {
            signals,
            seen: 0,
            attempt: Arc::default(),
        };
        capture.seen = capture.total();
        capture
    }
    fn store(store: &crate::Store) -> Self {
        Self::new([
            Some(store.sql_released.clone()),
            Some(store.authority.release_signal().clone()),
        ])
    }
    fn total(&self) -> u64 {
        self.signals
            .iter()
            .flatten()
            .fold(0, |total, signal| total.wrapping_add(signal.seen()))
    }
    /// Count this thread's releases as the attempt's own until `pop`.
    fn push(&self) {
        let keys = self.signals.each_ref().map(|s| s.as_deref().map(key));
        let attempt = self.attempt.clone();
        let _ = OWN.try_with(|entries| entries.borrow_mut().push(Entry { keys, attempt }));
    }
    /// Remove the latest entry for this exact counter (captures nest strictly).
    fn pop(&self) {
        let _ = OWN.try_with(|entries| {
            let mut entries = entries.borrow_mut();
            if let Some(at) = entries
                .iter()
                .rposition(|e| Arc::ptr_eq(&e.attempt, &self.attempt))
            {
                entries.remove(at);
            }
        });
    }
    /// Listen first, then compare the count, so no release is lost.
    fn arm(&self) -> StoreReleaseWait {
        let exact = std::mem::take(&mut *self.attempt.exact());
        if !exact.is_empty() || self.attempt.changed.load(Ordering::Acquire) {
            let listeners = exact.iter().map(|one| one.signal.listen()).collect();
            #[cfg(test)]
            tests::between_listen_and_compare();
            return StoreReleaseWait {
                journal: None,
                released: self.attempt.changed.load(Ordering::Acquire)
                    || exact
                        .iter()
                        .any(|one| one.signal.seen().wrapping_sub(one.seen) > one.own),
                _signals: exact.into_iter().map(|one| one.signal).collect(),
                listeners,
            };
        }
        let signals = self.signals.iter().flatten().cloned().collect::<Vec<_>>();
        let listeners = signals.iter().map(|signal| signal.listen()).collect();
        #[cfg(test)]
        tests::between_listen_and_compare();
        let changed = self.total().wrapping_sub(self.seen);
        StoreReleaseWait {
            journal: None,
            released: changed > self.attempt.own.load(Ordering::Acquire),
            _signals: signals,
            listeners,
        }
    }
}

thread_local! {
    /// Live captures on this thread. Empty except while an attempt runs.
    static OWN: RefCell<Vec<Entry>> = const { RefCell::new(Vec::new()) };
}
fn key(signal: &Signal) -> usize {
    signal as *const Signal as usize
}
/// Called by `Signal::notify`: count a release this thread issued itself
/// while one of its captures of that exact signal is live.
pub(crate) fn note_own(signal: &Signal) {
    each_live(signal, |attempt| {
        attempt.own.fetch_add(1, Ordering::AcqRel);
    });
    each_capture(|entry| {
        for one in entry.attempt.exact().iter_mut() {
            if key(&one.signal) == key(signal) {
                one.own += 1;
            }
        }
    });
}
/// The exact lock behind a refusal that `note_refused` already reported on
/// `store_wide`. `seen` was read before an attempt that this lock refused.
pub(crate) fn note_exact(store_wide: &Signal, lock: &Arc<Signal>, seen: u64) {
    each_live(store_wide, |attempt| {
        let mut exact = attempt.exact();
        if !exact.iter().any(|one| Arc::ptr_eq(&one.signal, lock)) {
            exact.push(Exact {
                signal: lock.clone(),
                seen,
                own: 0,
            });
        }
    });
}
/// A blocking wait of this attempt ended busy. Its signal reports the release
/// of the one lock it waited for.
pub(crate) fn note_expired(lock: &Arc<Signal>, seen: u64) {
    each_capture(|entry| {
        // Only a capture of a whole Store still looks for its exact lock.
        let [Some(store_wide), Some(_)] = entry.keys else {
            return;
        };
        if store_wide == key(lock) {
            return;
        }
        entry.attempt.refused.store(true, Ordering::Release);
        entry.attempt.exact().push(Exact {
            signal: lock.clone(),
            seen,
            own: 0,
        });
    });
}
/// What refused the attempt is already gone; its retry needs no wait.
pub(crate) fn note_changed(store_wide: &Signal) {
    each_live(store_wide, |attempt| {
        attempt.changed.store(true, Ordering::Release);
    });
}
/// Whether an attempt on this thread wants to know its exact refusing lock.
pub(crate) fn capturing(store_wide: &Signal) -> bool {
    let live = std::cell::Cell::new(false);
    each_live(store_wide, |_| live.set(true));
    live.get()
}
/// A lock whose holder notifies `signal` refused work on this thread.
pub(crate) fn note_refused(signal: &Signal) {
    each_live(signal, |attempt| {
        attempt.refused.store(true, Ordering::Release);
    });
}
fn each_live(signal: &Signal, f: impl Fn(&Attempt)) {
    let key = key(signal);
    each_capture(|entry| {
        if entry.keys.contains(&Some(key)) {
            f(&entry.attempt);
        }
    });
}
fn each_capture(f: impl Fn(&Entry)) {
    let _ = OWN.try_with(|entries| {
        if let Ok(entries) = entries.try_borrow() {
            entries.iter().for_each(f);
        }
    });
}
/// Release generation captured before a nonblocking attempt. It stays on
/// the capturing thread (not `Send`), so it cannot be held across an await.
#[must_use = "call `busy` after a busy attempt"]
pub struct StoreRelease {
    capture: Capture,
    _thread: PhantomData<*const ()>,
}

/// An armed wait for another holder's release.
pub struct StoreReleaseWait {
    released: bool,
    journal: Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + Sync>>>,
    /// Keeps a lock's own signal registered while this wait is armed.
    _signals: Vec<Arc<Signal>>,
    listeners: Vec<event_listener::EventListener>,
}

impl StoreRelease {
    fn live(capture: Capture) -> Self {
        capture.push();
        Self {
            capture,
            _thread: PhantomData,
        }
    }
    /// Capture the one signal of a lock that just refused this attempt.
    pub(crate) fn exact(signal: &Arc<Signal>) -> Self {
        Self::live(Capture::new([Some(signal.clone()), None]))
    }
    /// The same for a blocking wait that sampled `seen` before its attempt.
    pub(crate) fn exact_since(signal: &Arc<Signal>, seen: u64) -> Self {
        let mut capture = Capture::new([Some(signal.clone()), None]);
        capture.seen = seen;
        Self::live(capture)
    }
    /// Call synchronously after the busy attempt returned, on the same thread
    /// and before any await. The returned wait is armed: a later release by
    /// another holder resolves it even before its first poll.
    pub fn busy(self) -> StoreReleaseWait {
        self.capture.pop();
        self.capture.arm()
    }
}

impl Drop for StoreRelease {
    fn drop(&mut self) {
        self.capture.pop();
    }
}

/// A `Send` release capture for one attempt that may run on other threads
/// or across awaits. Take it before the attempt; run every part of the
/// attempt that touches this Store inside `enter` (or `scoped`); then call
/// `busy` after the busy refusal returned and the attempt's guards dropped.
#[derive(Clone)]
pub struct ReleaseScope(Arc<ScopeState>);
struct ScopeState {
    capture: Capture,
    journal: std::sync::OnceLock<Arc<connect_durable::worker::WriterActivity>>,
    entered: AtomicBool,
    /// What a refused writer of this attempt asked of media readers. They
    /// stay asked while the scope lives. They hold no lock and no SQL handle.
    asked: Mutex<Vec<crate::media_authorization::WriterNotice>>,
    /// A writer of this attempt got its locks.
    admitted: AtomicBool,
}

thread_local! {
    /// The scope entered on this thread, for propagation to blocking work.
    static CURRENT: RefCell<Vec<ReleaseScope>> = const { RefCell::new(Vec::new()) };
}

struct Entered<'a>(&'a ReleaseScope);
impl Drop for Entered<'_> {
    fn drop(&mut self) {
        self.0 .0.capture.pop();
        let _ = CURRENT.try_with(|current| current.borrow_mut().pop());
    }
}

impl ReleaseScope {
    /// Run synchronous attempt work on this thread with its releases
    /// counted as this scope's own.
    pub fn enter<T>(&self, f: impl FnOnce() -> T) -> T {
        let state = &self.0;
        state.entered.store(true, Ordering::Release);
        state.capture.push();
        let _ = CURRENT.try_with(|current| current.borrow_mut().push(self.clone()));
        let _entered = Entered(self);
        f()
    }
    /// Enter this scope around every poll of an async attempt.
    pub fn scoped<F: std::future::Future>(&self, future: F) -> Scoped<F> {
        Scoped {
            scope: self.clone(),
            future: Box::pin(future),
        }
    }
    /// The innermost scope entered on this thread, if any. Blocking work
    /// started from inside an attempt enters it on its own thread.
    pub fn current() -> Option<Self> {
        CURRENT
            .try_with(|current| current.borrow().last().cloned())
            .ok()
            .flatten()
    }
    /// Whether any attempt work ran inside this scope. A scope never entered
    /// cannot tell the attempt's own releases apart.
    pub fn entered(&self) -> bool {
        self.0.entered.load(Ordering::Acquire)
    }
    /// Bind a refused BEGIN to the overlapping Session journal turn. Only
    /// that turn can wake this attempt, including release before first poll.
    pub(crate) fn journal_busy(&self, activity: connect_durable::worker::WriterActivity) {
        if activity.overlapped() {
            let _ = self.0.journal.set(Arc::new(activity));
        }
    }

    /// An in-process lock or journal turn refused this attempt. An unrelated
    /// SQLite writer provides no such event.
    pub fn refused(&self) -> bool {
        self.0.journal.get().is_some() || self.0.capture.attempt.refused.load(Ordering::Acquire)
    }
    /// Arm after the busy refusal returned and its guards were dropped.
    pub fn busy(&self) -> StoreReleaseWait {
        if let Some(turn) = self.0.journal.get().cloned() {
            return StoreReleaseWait {
                released: turn.has_released(),
                journal: Some(Box::pin(async move { turn.released().await })),
                _signals: Vec::new(),
                listeners: Vec::new(),
            };
        }
        self.0.capture.arm()
    }
    /// Keep what the attempt's refused writer asked of media readers. Keep
    /// this scope until the next attempt has ended, so that audio cannot take
    /// the lock again in between. Dropping the scope withdraws the requests.
    pub(crate) fn ask(&self, requests: Vec<crate::media_authorization::WriterNotice>) {
        let earlier = std::mem::replace(&mut *requests_of(&self.0), requests);
        drop(earlier);
    }
    /// Whether a refused writer of this attempt still asks media readers.
    pub fn asking(&self) -> bool {
        !self
            .0
            .asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }
    /// A writer of this attempt got its locks.
    pub(crate) fn writer_admitted(&self) {
        self.0.admitted.store(true, Ordering::Release);
    }
    pub(crate) fn admitted(&self) -> bool {
        self.0.admitted.load(Ordering::Acquire)
    }
    /// Move every request of `earlier` to this attempt.
    pub(crate) fn take_over_all(&self, earlier: &ReleaseScope) {
        if Arc::ptr_eq(&self.0, &earlier.0) {
            return;
        }
        let mut kept = std::mem::take(&mut *requests_of(&earlier.0));
        requests_of(&self.0).append(&mut kept);
    }
    /// The exact locks that refused this attempt.
    pub(crate) fn stopped_at(&self) -> Vec<Arc<Signal>> {
        let exact = self.0.capture.attempt.exact();
        exact.iter().map(|one| one.signal.clone()).collect()
    }
    /// Move the first request of `earlier` that `wanted` picks to this
    /// attempt, unless it has such a request of its own. See
    /// `Store::keep_asked`.
    pub(crate) fn take_over(
        &self,
        earlier: &ReleaseScope,
        wanted: impl Fn(&crate::media_authorization::WriterNotice) -> bool,
    ) {
        if Arc::ptr_eq(&self.0, &earlier.0) || requests_of(&self.0).iter().any(&wanted) {
            return;
        }
        let kept = {
            let mut before = requests_of(&earlier.0);
            before
                .iter()
                .position(&wanted)
                .map(|found| before.swap_remove(found))
        };
        if let Some(kept) = kept {
            requests_of(&self.0).push(kept);
        }
    }
}

fn requests_of(
    scope: &ScopeState,
) -> std::sync::MutexGuard<'_, Vec<crate::media_authorization::WriterNotice>> {
    scope
        .asked
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// An async attempt whose every poll runs inside its `ReleaseScope`.
pub struct Scoped<F> {
    scope: ReleaseScope,
    future: std::pin::Pin<Box<F>>,
}
impl<F: std::future::Future> std::future::Future for Scoped<F> {
    type Output = F::Output;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        let this = &mut *self;
        let future = this.future.as_mut();
        this.scope.enter(|| future.poll(cx))
    }
}

impl StoreReleaseWait {
    /// Another holder already released between the capture and the arm.
    pub fn already_released(&self) -> bool {
        self.released
    }
}

impl std::future::Future for StoreReleaseWait {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        use std::{pin::Pin, task::Poll};
        let this = &mut *self;
        if this.released
            || this
                .journal
                .as_mut()
                .is_some_and(|f| f.as_mut().poll(cx).is_ready())
            || this
                .listeners
                .iter_mut()
                .any(|listener| Pin::new(listener).poll(cx).is_ready())
        {
            this.released = true;
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

impl crate::Store {
    /// Capture before a nonblocking attempt that may refuse with
    /// `authority-busy`. See the module documentation.
    pub fn release_notice(&self) -> StoreRelease {
        StoreRelease::live(Capture::store(self))
    }
    /// A `Send` capture for an attempt that runs elsewhere. See `ReleaseScope`.
    pub fn release_scope(&self) -> ReleaseScope {
        ReleaseScope(Arc::new(ScopeState {
            capture: Capture::store(self),
            journal: Default::default(),
            entered: AtomicBool::new(false),
            asked: Mutex::default(),
            admitted: AtomicBool::new(false),
        }))
    }
}

#[cfg(test)]
mod tests;
