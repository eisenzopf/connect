//! Codec lookup follows the subscription that owns the signed peer.
//! The index cannot prolong that peer's life or authorize a codec change.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};
type Entries<T> = Mutex<BTreeMap<String, Weak<T>>>;

pub(crate) struct Index<T>(Arc<Entries<T>>);

impl<T> Default for Index<T> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

/// One unique slot per subscription, including a same-origin refresh.
/// A codec task can keep its own value without keeping the slot registered.
pub(crate) struct Registration<T> {
    entries: Weak<Entries<T>>,
    connection: String,
    slot: Arc<T>,
}

impl<T> Index<T> {
    pub(crate) fn register(&self, connection: &str, value: T) -> Option<Registration<T>> {
        let mut entries = self.0.lock().ok()?;
        let slot = Arc::new(value);
        entries.insert(connection.into(), Arc::downgrade(&slot));
        Some(Registration {
            entries: Arc::downgrade(&self.0),
            connection: connection.into(),
            slot,
        })
    }

    pub(super) fn get(&self, connection: &str) -> Option<T>
    where
        T: Clone,
    {
        let slot = self.0.lock().ok()?.get(connection)?.upgrade()?;
        Some(slot.as_ref().clone())
    }

    /// Diagnostics only. Never walk peer origins on the scheduler.
    pub(crate) fn counts(&self) -> Option<(usize, usize)> {
        self.0.try_lock().ok().map(|m| {
            (
                m.len(),
                m.values().filter(|slot| slot.strong_count() > 0).count(),
            )
        })
    }
}

impl<T> Drop for Registration<T> {
    fn drop(&mut self) {
        let Some(entries) = self.entries.upgrade() else {
            return;
        };
        let mut entries = entries.lock().unwrap_or_else(|p| p.into_inner());
        if entries
            .get(&self.connection)
            .is_some_and(|entry| entry.as_ptr() == Arc::as_ptr(&self.slot))
        {
            entries.remove(&self.connection);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retiring_the_old_policy_cannot_unpublish_a_same_origin_refresh() {
        let index = Index::default();
        let origin = Arc::new(42);
        let old = index.register("a", origin.clone()).unwrap();
        let new = index.register("a", origin.clone()).unwrap();
        let unrelated = index.register("b", Arc::new(11)).unwrap();
        drop(old);
        assert_eq!(index.counts(), Some((2, 2)));
        let reading = index.get("a").unwrap();
        assert!(Arc::ptr_eq(&reading, &origin));
        drop(new);
        assert!(index.get("a").is_none());
        assert_eq!(*index.get("b").unwrap(), 11);
        drop(unrelated);
        assert_eq!(index.counts(), Some((0, 0)));
        drop(reading);
        assert_eq!(Arc::strong_count(&origin), 1);
    }

    #[test]
    fn a_replacement_does_not_receive_the_previous_physical_peer() {
        let index = Index::default();
        let old = index.register("a", 1).unwrap();
        let new = index.register("a", 2).unwrap();
        assert_eq!(index.get("a").unwrap(), 2);
        drop(new);
        assert!(index.get("a").is_none());
        drop(old);
        assert_eq!(index.counts(), Some((0, 0)));
    }
}
