//! Each live dependency has a generation. Removing a key permanently
//! invalidates that generation. A later grant receives a distinct one.
use super::*;
use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;

#[derive(Default)]
pub(crate) struct Index(Mutex<HashMap<Key, Weak<AtomicBool>>>);

pub(super) struct Pins {
    pub(super) owner: Weak<InstallationOwnership>,
    keys: Vec<(Key, Arc<AtomicBool>)>,
}

impl Index {
    pub(crate) fn invalidate(&self, changes: &BTreeSet<Key>) -> Result<()> {
        let mut index = self.0.lock().map_err(|_| Error::storage())?;
        for key in changes {
            if let Some(epoch) = index.remove(key).and_then(|old| old.upgrade()) {
                epoch.store(false, Ordering::Release);
            }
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
                let generation = Arc::new(AtomicBool::new(true));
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
    pub(super) fn dependencies(&self) -> impl Iterator<Item = &Key> {
        self.keys.iter().map(|(key, _)| key)
    }

    pub(super) fn current(&self) -> bool {
        self.owner.upgrade().is_some_and(|owner| owner.current())
            && self
                .keys
                .iter()
                .all(|(_, live)| live.load(Ordering::Acquire))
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
