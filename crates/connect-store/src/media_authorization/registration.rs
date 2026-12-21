//! Control-plane contention must not poll the media registry. Refusals
//! record the *specific* release or vacancy in the caller's Store scope.
//! Packet readers still use immutable slot publications, never this lock.
use super::Control;
use crate::wake::Signal;
use std::sync::{
    Arc, LockResult, Mutex, MutexGuard, OnceLock, PoisonError, TryLockError, TryLockResult,
};

pub(super) struct Lock {
    inner: Mutex<Control>,
    released: OnceLock<Arc<Signal>>,
    pub(super) vacated: Arc<Signal>,
}

pub(super) struct Guard<'a> {
    // Field drop order guarantees that a wake observes an unlocked mutex.
    guard: MutexGuard<'a, Control>,
    _notify: AfterUnlock<'a>,
}

struct AfterUnlock<'a>(&'a OnceLock<Arc<Signal>>);

impl Drop for AfterUnlock<'_> {
    fn drop(&mut self) {
        // A waiter may have registered after this guard was acquired.
        if let Some(signal) = self.0.get() {
            signal.notify();
        }
    }
}

impl std::ops::Deref for Guard<'_> {
    type Target = Control;

    fn deref(&self) -> &Control {
        &self.guard
    }
}

impl std::ops::DerefMut for Guard<'_> {
    fn deref_mut(&mut self) -> &mut Control {
        &mut self.guard
    }
}

impl Lock {
    pub(super) fn new(value: Control) -> Self {
        Self {
            inner: Mutex::new(value),
            released: OnceLock::new(),
            vacated: Signal::new(),
        }
    }

    fn wrap<'a>(&'a self, guard: MutexGuard<'a, Control>) -> Guard<'a> {
        Guard {
            guard,
            _notify: AfterUnlock(&self.released),
        }
    }

    pub(super) fn get_mut(&mut self) -> LockResult<&mut Control> {
        self.inner.get_mut()
    }

    pub(super) fn lock(&self) -> LockResult<Guard<'_>> {
        self.inner
            .lock()
            .map(|g| self.wrap(g))
            .map_err(|p| PoisonError::new(self.wrap(p.into_inner())))
    }

    pub(super) fn try_lock(&self) -> TryLockResult<Guard<'_>> {
        let mut result = self.inner.try_lock();
        if matches!(result, Err(TryLockError::WouldBlock))
            && crate::ReleaseScope::current().is_some()
        {
            // Close the race between the first refusal and registration.
            let signal = self.released.get_or_init(Signal::new);
            let seen = signal.seen();
            result = self.inner.try_lock();
            if matches!(result, Err(TryLockError::WouldBlock)) {
                crate::release_wait::note_expired(signal, seen);
            }
        }
        result.map(|g| self.wrap(g)).map_err(|error| match error {
            TryLockError::WouldBlock => TryLockError::WouldBlock,
            TryLockError::Poisoned(p) => {
                TryLockError::Poisoned(PoisonError::new(self.wrap(p.into_inner())))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Handle, Registry, SnapshotFacts, MAX_PUBLICATIONS};
    use crate::Store;

    struct Presence;

    impl SnapshotFacts for Presence {
        fn current(&self) -> bool {
            true
        }
    }

    fn register(registry: &std::sync::Arc<Registry>) -> connect_protocol::Result<Handle<Presence>> {
        registry.try_register_with_hints(&[], || panic!("registration never runs the factory"))
    }

    #[test]
    fn registry_unlock_after_refusal_before_park_survives() {
        let directory = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&directory.path().join("state.sqlite3"), Default::default()).unwrap();
        let registry = store.media_authorization_registry();
        let held = registry.control.lock().unwrap();
        let scope = store.release_scope();
        let error = scope.enter(|| register(registry)).err().unwrap();
        assert_eq!(error.code, "authority-busy");
        assert!(scope.refused());
        drop(held);
        assert!(scope.busy().already_released());
        assert!(register(registry).is_ok());
    }

    #[tokio::test]
    async fn full_registry_waits_for_a_registered_slot_and_not_its_own_failed_attempt() {
        let directory = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&directory.path().join("state.sqlite3"), Default::default()).unwrap();
        let registry = store.media_authorization_registry();
        let held = register(registry).unwrap();
        {
            // Reuse one live weak slot to exercise the actual capacity check.
            let mut state = registry.control.lock().unwrap();
            let live = state.slots.last().unwrap().clone();
            state.slots.resize(MAX_PUBLICATIONS, live);
        }
        let scope = store.release_scope();
        let error = scope.enter(|| register(registry)).err().unwrap();
        assert_eq!(error.code, "capacity-exceeded");
        assert!(scope.refused());
        let release = scope.busy();
        assert!(!release.already_released());
        drop(registry.control.lock().unwrap());
        tokio::pin!(release);
        tokio::select! {biased;
            _ = &mut release => panic!("a control lock is not a vacancy"),
            _ = tokio::task::yield_now() => {}
        }
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(1), release)
            .await
            .unwrap();
        assert!(register(registry).is_ok());
    }
}
