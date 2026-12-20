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
use crate::wake::Signal;
use std::{
    cell::RefCell,
    marker::PhantomData,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

/// One live capture: the two signal addresses and its own release count.
struct Entry {
    sql: usize,
    authority: usize,
    own: Arc<AtomicU64>,
}

thread_local! {
    /// Live captures on this thread. Empty except while an attempt runs.
    static OWN: RefCell<Vec<Entry>> = const { RefCell::new(Vec::new()) };
}
fn key(signal: &Signal) -> usize {
    signal as *const Signal as usize
}
fn push(sql: &Signal, authority: &Signal, own: &Arc<AtomicU64>) {
    let _ = OWN.try_with(|entries| {
        entries.borrow_mut().push(Entry {
            sql: key(sql),
            authority: key(authority),
            own: own.clone(),
        })
    });
}
/// Remove the latest entry for this exact counter (captures nest strictly).
fn pop(own: &Arc<AtomicU64>) {
    let _ = OWN.try_with(|entries| {
        let mut entries = entries.borrow_mut();
        if let Some(at) = entries.iter().rposition(|e| Arc::ptr_eq(&e.own, own)) {
            entries.remove(at);
        }
    });
}
/// Called by `Signal::notify`: count a release this thread issued itself
/// while one of its captures of that exact signal is live.
pub(crate) fn note_own(signal: &Signal) {
    let key = key(signal);
    let _ = OWN.try_with(|entries| {
        if let Ok(entries) = entries.try_borrow() {
            for entry in entries.iter().filter(|e| e.sql == key || e.authority == key) {
                entry.own.fetch_add(1, Ordering::AcqRel);
            }
        }
    });
}
fn total(sql: &Signal, authority: &Signal) -> u64 {
    sql.seen().wrapping_add(authority.seen())
}
fn arm(sql: &Signal, authority: &Signal, seen: u64, own: &AtomicU64) -> StoreReleaseWait {
    let sql_listener = sql.listen();
    let authority_listener = authority.listen();
    let changed = total(sql, authority).wrapping_sub(seen);
    StoreReleaseWait {
        released: changed > own.load(Ordering::Acquire),
        sql: sql_listener,
        authority: authority_listener,
    }
}

/// Release generation captured before a nonblocking attempt. It stays on
/// the capturing thread (not `Send`), so it cannot be held across an await.
#[must_use = "call `busy` after a busy attempt"]
pub struct StoreRelease {
    sql: Arc<Signal>,
    authority: Arc<Signal>,
    seen: u64,
    own: Arc<AtomicU64>,
    _thread: PhantomData<*const ()>,
}

/// An armed wait for another holder's release.
pub struct StoreReleaseWait {
    released: bool,
    sql: event_listener::EventListener,
    authority: event_listener::EventListener,
}

impl StoreRelease {
    /// Call synchronously after the busy attempt returned, on the same thread
    /// and before any await. The returned wait is armed: a later release by
    /// another holder resolves it even before its first poll.
    pub fn busy(self) -> StoreReleaseWait {
        pop(&self.own);
        arm(&self.sql, &self.authority, self.seen, &self.own)
    }
}

impl Drop for StoreRelease {
    fn drop(&mut self) {
        pop(&self.own);
    }
}

/// A `Send` release capture for one attempt that may run on other threads
/// or across awaits. Take it before the attempt; run every part of the
/// attempt that touches this Store inside `enter` (or `scoped`); then call
/// `busy` after the busy refusal returned and the attempt's guards dropped.
#[derive(Clone)]
pub struct ReleaseScope(Arc<ScopeState>);
struct ScopeState {
    sql: Arc<Signal>,
    authority: Arc<Signal>,
    seen: u64,
    own: Arc<AtomicU64>,
    entered: AtomicBool,
}

thread_local! {
    /// The scope entered on this thread, for propagation to blocking work.
    static CURRENT: RefCell<Vec<ReleaseScope>> = const { RefCell::new(Vec::new()) };
}

struct Entered<'a>(&'a ReleaseScope);
impl Drop for Entered<'_> {
    fn drop(&mut self) {
        pop(&self.0 .0.own);
        let _ = CURRENT.try_with(|current| current.borrow_mut().pop());
    }
}

impl ReleaseScope {
    /// Run synchronous attempt work on this thread with its releases
    /// counted as this scope's own.
    pub fn enter<T>(&self, f: impl FnOnce() -> T) -> T {
        let state = &self.0;
        state.entered.store(true, Ordering::Release);
        push(&state.sql, &state.authority, &state.own);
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
    /// Arm after the busy refusal returned and its guards were dropped.
    pub fn busy(&self) -> StoreReleaseWait {
        let state = &self.0;
        arm(&state.sql, &state.authority, state.seen, &state.own)
    }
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
        use std::{future::Future, pin::Pin, task::Poll};
        let this = &mut *self;
        if this.released
            || Pin::new(&mut this.sql).poll(cx).is_ready()
            || Pin::new(&mut this.authority).poll(cx).is_ready()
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
        let sql = self.sql_released.clone();
        let authority = self.authority.release_signal().clone();
        let own = Arc::new(AtomicU64::new(0));
        push(&sql, &authority, &own);
        StoreRelease {
            seen: total(&sql, &authority),
            sql,
            authority,
            own,
            _thread: PhantomData,
        }
    }
    /// A `Send` capture for an attempt that runs elsewhere. See `ReleaseScope`.
    pub fn release_scope(&self) -> ReleaseScope {
        let sql = self.sql_released.clone();
        let authority = self.authority.release_signal().clone();
        ReleaseScope(Arc::new(ScopeState {
            seen: total(&sql, &authority),
            sql,
            authority,
            own: Arc::new(AtomicU64::new(0)),
            entered: AtomicBool::new(false),
        }))
    }
}

#[cfg(test)]
mod tests;
