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
//! This is the one own-release mechanism of the Store. A capture also opens
//! a contended attempt (`Store::contended_attempt`): a busy primary SQL mutex
//! or authority guard set inside it arms that exact holder's signal, and
//! `busy` waits on it alone. Only a refusal that no exact lock reported falls
//! back to either signal.
use crate::wake::Signal;
use std::{cell::RefCell, marker::PhantomData, sync::Arc};

thread_local! {
    /// Live captures on this thread: (signal address, own notifications).
    /// Empty except during a synchronous nonblocking attempt.
    static OWN: RefCell<Vec<(usize, u64)>> = const { RefCell::new(Vec::new()) };
}
fn key(signal: &Signal) -> usize {
    signal as *const Signal as usize
}
/// Called by `Signal::notify`: count a release this thread issued itself
/// while one of its captures of that exact signal is live.
pub(crate) fn note_own(signal: &Signal) {
    let key = key(signal);
    let _ = OWN.try_with(|own| {
        if let Ok(mut own) = own.try_borrow_mut() {
            for entry in own.iter_mut().filter(|entry| entry.0 == key) {
                entry.1 = entry.1.wrapping_add(1);
            }
        }
    });
}

/// One live entry in the own-release table for an exact armed signal.
pub(crate) struct OwnCount {
    signal: Arc<Signal>,
    live: bool,
}
impl OwnCount {
    pub(crate) fn track(signal: &Arc<Signal>) -> Self {
        let _ = OWN.try_with(|own| own.borrow_mut().push((key(signal), 0)));
        Self {
            signal: signal.clone(),
            live: true,
        }
    }
    /// Stop counting; returns this thread's own notifications since `track`.
    pub(crate) fn finish(mut self) -> u64 {
        self.remove()
    }
    fn remove(&mut self) -> u64 {
        if !std::mem::take(&mut self.live) {
            return 0;
        }
        let k = key(&self.signal);
        OWN.try_with(|own| {
            let mut own = own.borrow_mut();
            own.iter()
                .rposition(|entry| entry.0 == k)
                .map_or(0, |at| own.remove(at).1)
        })
        .unwrap_or(0)
    }
}
impl Drop for OwnCount {
    fn drop(&mut self) {
        self.remove();
    }
}

/// Release generation captured before a nonblocking attempt. It stays on
/// the capturing thread (not `Send`), so it cannot be held across an await.
#[must_use = "call `busy` after a busy attempt"]
pub struct StoreRelease {
    sql: Arc<Signal>,
    authority: Arc<Signal>,
    seen: u64,
    tracked: bool,
    /// The contended attempt slot this capture replaced, restored on `busy`
    /// or drop. `None` once restored.
    previous: Option<Option<crate::NativeRecoveryWait>>,
    _thread: PhantomData<*const ()>,
}

/// An armed wait for another holder's release.
pub struct StoreReleaseWait(Armed);
enum Armed {
    /// The exact busy lock's holder.
    Exact(
        crate::NativeRecoveryWait,
        Option<event_listener::EventListener>,
    ),
    /// No exact lock reported the refusal: either in-process signal.
    Either {
        released: bool,
        sql: event_listener::EventListener,
        authority: event_listener::EventListener,
    },
}

impl StoreRelease {
    fn total(sql: &Signal, authority: &Signal) -> u64 {
        sql.seen().wrapping_add(authority.seen())
    }
    /// Remove this capture's two entries; returns its own notifications.
    fn untrack(&mut self) -> u64 {
        if !std::mem::take(&mut self.tracked) {
            return 0;
        }
        let keys = [key(&self.sql), key(&self.authority)];
        OWN.try_with(|own| {
            let mut own = own.borrow_mut();
            let mut counted = 0u64;
            for k in keys {
                // Captures nest strictly; remove the latest entry for k.
                if let Some(at) = own.iter().rposition(|entry| entry.0 == k) {
                    counted = counted.wrapping_add(own.remove(at).1);
                }
            }
            counted
        })
        .unwrap_or(0)
    }
    /// Restore the replaced attempt slot; returns this capture's own.
    fn restore(&mut self) -> Option<crate::NativeRecoveryWait> {
        let previous = self.previous.take()?;
        let mut exact = crate::installation_ownership::ATTEMPT
            .try_with(|slot| slot.replace(previous))
            .ok()
            .flatten()
            .unwrap_or_default();
        exact.settle_own();
        Some(exact)
    }
    /// Call synchronously after the busy attempt returned, on the same thread
    /// and before any await. The returned wait is armed: a later release by
    /// another holder resolves it even before its first poll.
    pub fn busy(mut self) -> StoreReleaseWait {
        let exact = self.restore().unwrap_or_default();
        if exact.blocked() {
            self.untrack();
            return StoreReleaseWait(Armed::Exact(exact, None));
        }
        let sql = self.sql.listen();
        let authority = self.authority.listen();
        let changed = Self::total(&self.sql, &self.authority).wrapping_sub(self.seen);
        let own = self.untrack();
        let released = changed > own;
        StoreReleaseWait(Armed::Either {
            released,
            sql,
            authority,
        })
    }
}

impl Drop for StoreRelease {
    fn drop(&mut self) {
        self.restore();
        self.untrack();
    }
}
impl StoreReleaseWait {
    /// Another holder already released between the capture and the arm.
    pub fn already_released(&self) -> bool {
        match &self.0 {
            Armed::Exact(exact, _) => exact.already_released(),
            Armed::Either { released, .. } => *released,
        }
    }
}

impl std::future::Future for StoreReleaseWait {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        use std::{future::Future, pin::Pin, task::Poll};
        match &mut self.0 {
            Armed::Exact(exact, listener) => loop {
                // Listen before comparing the count, so no release is lost.
                if listener.is_none() {
                    *listener = exact.exact_signal().map(|signal| signal.listen());
                }
                if exact.already_released() {
                    return Poll::Ready(());
                }
                let Some(armed) = listener.as_mut() else {
                    return Poll::Pending;
                };
                if Pin::new(armed).poll(cx).is_pending() {
                    return Poll::Pending;
                }
                *listener = None;
            },
            Armed::Either {
                released,
                sql,
                authority,
            } => {
                if *released
                    || Pin::new(sql).poll(cx).is_ready()
                    || Pin::new(authority).poll(cx).is_ready()
                {
                    *released = true;
                    return Poll::Ready(());
                }
                Poll::Pending
            }
        }
    }
}

impl crate::Store {
    /// Capture before a nonblocking attempt that may refuse with
    /// `authority-busy`. See the module documentation.
    pub fn release_notice(&self) -> StoreRelease {
        let sql = self.sql_released.clone();
        let authority = self.authority.release_signal().clone();
        let _ = OWN.try_with(|own| {
            let mut own = own.borrow_mut();
            own.push((key(&sql), 0));
            own.push((key(&authority), 0));
        });
        let previous = crate::installation_ownership::ATTEMPT
            .try_with(|slot| slot.replace(Some(crate::NativeRecoveryWait::default())))
            .ok();
        StoreRelease {
            seen: StoreRelease::total(&sql, &authority),
            sql,
            authority,
            tracked: true,
            previous,
            _thread: PhantomData,
        }
    }
}

#[cfg(test)]
mod tests;
