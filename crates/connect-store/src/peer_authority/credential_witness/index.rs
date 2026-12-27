//! Each live dependency has a generation. Removing a key permanently
//! invalidates that generation. A later grant receives a distinct one.
use super::*;
use event_listener::Event;
use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;

struct Epoch {
    live: AtomicBool,
    invalidated: Event,
}

impl Epoch {
    fn new() -> Self {
        Self {
            live: AtomicBool::new(true),
            invalidated: Event::new(),
        }
    }
}

#[derive(Default)]
pub(crate) struct Index(Mutex<HashMap<Key, Weak<Epoch>>>);

pub(super) struct Pins {
    pub(super) owner: Weak<InstallationOwnership>,
    keys: Vec<(Key, Arc<Epoch>)>,
}

impl Index {
    pub(crate) fn invalidate(
        &self,
        changes: &BTreeSet<Key>,
        dtmf_only: &BTreeSet<Key>,
        native_operations: &BTreeSet<Key>,
    ) -> Result<()> {
        let mut index = self.0.lock().map_err(|_| Error::storage())?;
        let mut revoked = Vec::new();
        let mut invalidate = |key: &Key| {
            if let Some(epoch) = index.remove(key).and_then(|old| old.upgrade()) {
                epoch.live.store(false, Ordering::Release);
                revoked.push(epoch);
            }
        };
        for key in changes {
            invalidate(key);
            if !native_operations.contains(key) {
                if let Some(physical) = key.affected_native_physical() {
                    invalidate(&physical);
                }
            }
            if let Some(route) = key.affected_telephone_credential() {
                if !dtmf_only.contains(key) {
                    invalidate(&route);
                }
            }
        }
        drop(index);
        for epoch in revoked {
            epoch.invalidated.notify(usize::MAX);
        }
        Ok(())
    }

    pub(super) fn observe(
        &self,
        owner: &Arc<InstallationOwnership>,
        keys: BTreeSet<Key>,
    ) -> Result<Arc<Pins>> {
        let mut index = self.0.lock().map_err(|_| Error::storage())?;
        let mut pins = Vec::with_capacity(keys.len());
        for key in keys {
            let epoch = index.get(&key).and_then(Weak::upgrade).unwrap_or_else(|| {
                let generation = Arc::new(Epoch::new());
                index.insert(key.clone(), Arc::downgrade(&generation));
                generation
            });
            pins.push((key, epoch));
        }
        Ok(Arc::new(Pins {
            owner: Arc::downgrade(owner),
            keys: pins,
        }))
    }
}

impl Pins {
    pub(super) async fn invalidated(&self) {
        use std::future::{poll_fn, Future};
        use std::pin::Pin;
        use std::task::Poll;
        let mut listeners: Vec<_> = self
            .keys
            .iter()
            .map(|(_, epoch)| epoch.invalidated.listen())
            .collect();
        // Register before checking the latched state. A commit that raced
        // watcher installation cannot leave us asleep on a retired key.
        if !self.current() {
            return;
        }
        poll_fn(|cx| {
            // One change can retire several keys. Read every signal: one that
            // is dropped unread is handed on to somebody else's listener.
            if listeners.iter_mut().fold(false, |retired, event| {
                Pin::new(event).poll(cx).is_ready() || retired
            }) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    pub(super) fn dependencies(&self) -> impl Iterator<Item = &Key> {
        self.keys.iter().map(|(key, _)| key)
    }

    pub(super) fn current(&self) -> bool {
        self.owner.upgrade().is_some_and(|owner| owner.current())
            && self
                .keys
                .iter()
                .all(|(_, epoch)| epoch.live.load(Ordering::Acquire))
    }
}

impl Drop for Pins {
    fn drop(&mut self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let Ok(mut index) = owner.credential_generations.0.lock() else {
            return;
        };
        // Release under this lock so two concurrent final drops cannot each
        // observe the other and leave a key behind. Never remove a regrant.
        for (key, epoch) in self.keys.drain(..) {
            if Arc::strong_count(&epoch) == 1
                && index
                    .get(&key)
                    .is_some_and(|p| p.as_ptr() == Arc::as_ptr(&epoch))
            {
                index.remove(&key);
            }
        }
    }
}
