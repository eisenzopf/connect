//! A metadata lock can also fence a read. Such a read must not copy every
//! connection or replace a snapshot still held by a packet reader.
use super::*;
use std::{collections::BTreeMap, sync::atomic::AtomicUsize};

struct Counted(Arc<AtomicUsize>);

impl Clone for Counted {
    fn clone(&self) -> Self {
        self.0.fetch_add(1, Ordering::Relaxed);
        Self(self.0.clone())
    }
}

#[test]
fn read_only_guards_publish_no_entries_even_for_a_large_directory() {
    let count = Arc::new(AtomicUsize::new(0));
    let original = (0..100_000)
        .map(|id| (id, Counted(count.clone())))
        .collect::<BTreeMap<_, _>>();
    let directory = Published::new(original);
    let first = directory.snapshot().unwrap();
    assert_eq!(count.swap(0, Ordering::Relaxed), first.len());
    assert!(directory.lock().unwrap().contains_key(&1234));
    assert_eq!(directory.try_lock().unwrap().len(), first.len());
    let copies = count.load(Ordering::Relaxed);
    println!(
        "entries={} read_guards=2 cloned_entries={copies}",
        first.len()
    );
    assert_eq!(copies, 0);
    assert!(Arc::ptr_eq(&first, &directory.snapshot().unwrap()));
}

#[test]
fn changed_guards_publish_once_and_never_retarget_an_old_snapshot() {
    let count = Arc::new(AtomicUsize::new(0));
    let directory = Published::new(BTreeMap::from([(7, Counted(count.clone()))]));
    let first = directory.snapshot().unwrap();
    let second = Arc::new(AtomicUsize::new(0));
    {
        let mut edit = directory.try_lock().unwrap();
        edit.remove(&7);
        edit.insert(7, Counted(second.clone()));
        assert!(Arc::ptr_eq(&first, &directory.snapshot().unwrap()));
    }
    let next = directory.snapshot().unwrap();
    assert!(Arc::ptr_eq(&next[&7].0, &second));
    assert!(Arc::ptr_eq(&first[&7].0, &count));
    assert_eq!(second.load(Ordering::Relaxed), 1);
    directory.lock().unwrap().clear();
    assert!(directory.snapshot().unwrap().is_empty());
    assert!(Arc::ptr_eq(&next[&7].0, &second));
}

#[test]
fn panic_in_a_read_only_guard_also_fences_readers() {
    let published = Arc::new(Published::new(7));
    let owner = published.clone();
    assert!(std::thread::spawn(move || {
        let _held = owner.try_lock().unwrap();
        panic!("controlled read-only guard failure");
    })
    .join()
    .is_err());
    assert!(published.snapshot().is_err());
    assert!(published.lock().is_err());
}
