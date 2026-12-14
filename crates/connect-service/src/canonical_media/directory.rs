//! The existing writer lock still fences an entire installation or removal.
//! Immutable packet snapshots now share the unchanged parts of the directory.
use super::ConnectionId;
#[cfg(test)]
use super::Published;

pub(super) type Entries<V> = connect_media::directory::Directory<ConnectionId, V>;

#[cfg(test)]
pub(super) fn new<V: Clone>() -> Published<Entries<V>> {
    Published::new(Entries::by_name(ConnectionId::as_str))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::sync_channel,
        Arc, TryLockError,
    };

    fn id(n: usize) -> ConnectionId {
        // All of these names share a prefix longer than the lookup hint.
        ConnectionId::from_string(format!("replace-target-{n:064x}"))
    }

    struct Counted(Arc<AtomicUsize>);
    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::Relaxed);
            Self(self.0.clone())
        }
    }

    #[test]
    fn real_publication_only_copies_the_edited_leaf_and_a_merge_neighbour() {
        let registry = new();
        let copies = Arc::new(AtomicUsize::new(0));
        {
            let mut entries = registry.lock().unwrap();
            for n in 0..100_000 {
                entries.insert(id(n), Counted(copies.clone()));
            }
        }
        copies.store(0, Ordering::Relaxed);
        let original = registry.snapshot().unwrap();
        registry
            .lock()
            .unwrap()
            .insert(id(2), Counted(copies.clone()));
        let install = copies.swap(0, Ordering::Relaxed);
        let updated = registry.snapshot().unwrap();
        registry.try_lock().unwrap().remove(&id(0));
        let remove = copies.load(Ordering::Relaxed);
        println!(
            "published entries={} install_clones={install} delete_clones={remove}",
            original.len()
        );
        assert!((1..=16).contains(&install));
        assert!((1..=32).contains(&remove));
        assert!(original.contains_key(&id(0)));
        assert!(updated.contains_key(&id(0)));
        assert!(!registry.snapshot().unwrap().contains_key(&id(0)));
        assert_eq!(registry.snapshot().unwrap().len(), 99_999);
    }

    #[test]
    fn two_writer_guards_cannot_mix_incarnations_across_a_transfer() {
        let registry = Arc::new(new());
        {
            let mut entries = registry.lock().unwrap();
            for n in (0..1024).rev() {
                entries.insert(id(n), Arc::new(n));
            }
        }
        let original = registry.snapshot().unwrap();
        let stale = Arc::downgrade(original.get(&id(0)).unwrap());
        let (sent, held) = sync_channel(0);
        let (release, resume) = sync_channel(0);
        let owner = registry.clone();
        let writer = std::thread::spawn(move || {
            let mut entries = owner.lock().unwrap();
            entries.remove(&id(0));
            entries.insert(id(1023), Arc::new(3000));
            sent.send(()).unwrap();
            resume.recv().unwrap();
            entries.insert(id(0), Arc::new(3001));
        });
        held.recv().unwrap();
        assert!(matches!(registry.try_lock(), Err(TryLockError::WouldBlock)));
        assert!(Arc::ptr_eq(&original, &registry.snapshot().unwrap()));
        release.send(()).unwrap();
        writer.join().unwrap();
        let latest = registry.snapshot().unwrap();
        {
            let guard = registry.lock().unwrap();
            let old = original.get(&id(0)).unwrap();
            assert!(!guard.get(&id(0)).is_some_and(|v| Arc::ptr_eq(v, old)));
            assert!(Arc::ptr_eq(
                guard.get(&id(0)).unwrap(),
                latest.get(&id(0)).unwrap()
            ));
        }
        assert!(Arc::ptr_eq(&latest, &registry.snapshot().unwrap()));
        assert!(original.values().map(|n| **n).eq(0..1024));
        assert_eq!(**latest.get(&id(0)).unwrap(), 3001);
        assert_eq!(**latest.get(&id(1023)).unwrap(), 3000);
        assert!(Arc::ptr_eq(
            original.get(&id(500)).unwrap(),
            latest.get(&id(500)).unwrap()
        ));
        drop(original);
        assert!(stale.upgrade().is_none());
    }
}
