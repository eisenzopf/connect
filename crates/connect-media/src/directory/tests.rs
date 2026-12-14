#![allow(clippy::unwrap_used)]
use super::*;
use page::CAPACITY;
use std::{cell::Cell, collections::BTreeMap};

fn depth<K: Ord + std::fmt::Debug, V>(page: &Page<K, V>, root: bool) -> usize {
    let bounded = |size: usize, minimum| {
        assert!((if root { minimum } else { CAPACITY / 2 }..=CAPACITY).contains(&size));
    };
    match page {
        Page::Leaf(items) => {
            bounded(items.len(), 0);
            assert!(items.windows(2).all(|p| p[0].0 < p[1].0));
            1
        }
        Page::Branch(children) => {
            bounded(children.len(), 2);
            assert!(children.windows(2).all(|p| p[0].0 < p[1].0));
            let mut previous = None;
            for (high, page) in children {
                assert_eq!(high, page.last_key());
                let levels = depth(page, false);
                if let Some(old) = previous.replace(levels) {
                    assert_eq!(old, levels);
                }
            }
            1 + previous.unwrap()
        }
    }
}

fn compare(map: &Directory<u32, u32>, control: &BTreeMap<u32, u32>) {
    depth(&map.root, true);
    assert_eq!(map.len(), control.len());
    assert_eq!(map.is_empty(), control.is_empty());
    assert!(map.keys().eq(control.keys()));
    assert!(map.values().eq(control.values()));
    for (key, value) in control {
        assert_eq!(map.get(key), Some(value));
    }
}

#[test]
fn insertion_order_churn_overlap_and_full_erosion_match_an_ordered_map() {
    let mut current = Directory::default();
    let mut control = BTreeMap::new();
    for id in (0..32_768).rev() {
        assert_eq!(current.insert(id, id), control.insert(id, id));
    }
    let first = current.clone();
    let mut key = 12345_u32;
    for value in 0..80_000 {
        key = key.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let id = (key >> 16) % 40_000;
        if key & 1 == 0 {
            assert_eq!(current.remove(&id), control.remove(&id));
        } else {
            assert_eq!(current.insert(id, value), control.insert(id, value));
        }
        if value % 4_000 == 0 {
            compare(&current, &control);
        }
    }
    compare(&current, &control);
    let partial = current.clone();
    for id in 0..40_000 {
        assert_eq!(current.remove(&id), control.remove(&id));
        if id % 4_000 == 0 {
            depth(&current.root, true);
        }
    }
    compare(&current, &control);
    assert!(first.values().copied().eq(0..32_768));
    assert!(!partial.is_empty());
    assert_eq!(depth(&current.root, true), 1);
}

#[test]
fn old_publication_holds_only_its_own_incarnation_and_releases_it() {
    let mut directory = Directory::default();
    for key in 0..1024 {
        directory.insert(key, Arc::new(key));
    }
    let old = directory.clone();
    let previous = Arc::downgrade(old.get(&42).unwrap());
    let same_name = Arc::new(42);
    directory.remove(&42);
    directory.insert(42, same_name.clone());
    assert!(Arc::ptr_eq(
        old.get(&500).unwrap(),
        directory.get(&500).unwrap()
    ));
    assert!(!Arc::ptr_eq(old.get(&42).unwrap(), &same_name));
    assert!(Arc::ptr_eq(directory.get(&42).unwrap(), &same_name));
    drop(old);
    assert!(previous.upgrade().is_none());
    let latest = directory.clone();
    drop(directory);
    assert!(Arc::ptr_eq(latest.get(&42).unwrap(), &same_name));
}

thread_local! {
    static CLONES: Cell<usize> = const { Cell::new(0) };
}

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Key(usize);

impl Clone for Key {
    fn clone(&self) -> Self {
        CLONES.with(|n| n.set(n.get() + 1));
        Self(self.0)
    }
}

fn copies() -> usize {
    CLONES.with(|n| n.replace(0))
}

#[test]
fn sharing_bounds_copies_even_with_a_retained_reader() {
    for count in [1_000, 100_000] {
        let mut map = Directory::default();
        for i in 0..count {
            map.insert(Key(i), i);
        }
        let levels = depth(&map.root, true);
        copies();
        let first = map.clone();
        assert!(map.remove(&Key(count + 1)).is_none());
        assert_eq!(first.get(&Key(count / 2)), Some(&(count / 2)));
        assert_eq!(copies(), 0);
        map.insert(Key(count / 2), count);
        let update = copies();
        let second = map.clone();
        map.remove(&Key(0));
        let removal = copies();
        println!("entries={count} depth={levels} copied_keys_update={update} copied_keys_delete={removal}");
        assert!(update <= CAPACITY * levels);
        assert!(removal <= (2 * CAPACITY + 2) * levels);
        assert_eq!(first.get(&Key(count / 2)), Some(&(count / 2)));
        assert_eq!(second.get(&Key(count / 2)), Some(&count));
        assert_eq!(second.get(&Key(0)), Some(&0));
        assert_eq!(map.get(&Key(0)), None);
    }
}

#[test]
fn name_hints_never_replace_exact_identity_or_key_order() {
    let mut directory = Directory::by_name(String::as_str);
    let mut reference = BTreeMap::new();
    for number in 0..2048 {
        let mut key = format!("replace-target-{}-{number}", "prefix".repeat(6));
        if number % 3 == 0 {
            key = format!("conn_{number:x}");
        }
        directory.insert(key.clone(), number);
        reference.insert(key, number);
    }
    for key in ["", "\0", "a", "a\0", "a\0\0", "é猫", "🧩", "🧩🧩"] {
        directory.insert(key.to_owned(), 42);
        reference.insert(key.to_owned(), 42);
    }
    let frozen = directory.clone();
    for (key, value) in &reference {
        assert_eq!(frozen.get(key), Some(value));
        assert_eq!(directory.remove(key), Some(*value));
        assert!(directory.get(key).is_none());
    }
    assert!(directory.is_empty());
    assert!(frozen.keys().eq(reference.keys()));
    assert!(frozen.values().eq(reference.values()));
}
