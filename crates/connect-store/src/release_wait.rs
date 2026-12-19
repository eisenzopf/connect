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

/// Release generation captured before a nonblocking attempt. It stays on
/// the capturing thread (not `Send`), so it cannot be held across an await.
#[must_use = "call `busy` after a busy attempt"]
pub struct StoreRelease {
    sql: Arc<Signal>,
    authority: Arc<Signal>,
    seen: u64,
    tracked: bool,
    _thread: PhantomData<*const ()>,
}

/// An armed wait for another holder's release.
pub struct StoreReleaseWait {
    released: bool,
    sql: event_listener::EventListener,
    authority: event_listener::EventListener,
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
    /// Call synchronously after the busy attempt returned, on the same thread
    /// and before any await. The returned wait is armed: a later release by
    /// another holder resolves it even before its first poll.
    pub fn busy(mut self) -> StoreReleaseWait {
        let sql = self.sql.listen();
        let authority = self.authority.listen();
        let changed = Self::total(&self.sql, &self.authority).wrapping_sub(self.seen);
        let own = self.untrack();
        let released = changed > own;
        StoreReleaseWait {
            released,
            sql,
            authority,
        }
    }
}

impl Drop for StoreRelease {
    fn drop(&mut self) {
        self.untrack();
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
        let _ = OWN.try_with(|own| {
            let mut own = own.borrow_mut();
            own.push((key(&sql), 0));
            own.push((key(&authority), 0));
        });
        StoreRelease {
            seen: StoreRelease::total(&sql, &authority),
            sql,
            authority,
            tracked: true,
            _thread: PhantomData,
        }
    }
}

#[cfg(test)]
mod tests;
