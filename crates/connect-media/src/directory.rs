//! Ordered connection metadata for one writer and immutable packet readers.
//!
//! Snapshots share a single root. An edit copies only its path and, when
//! needed, one sibling per level. Pages contain no parent or older-version
//! pointers. Releasing a snapshot therefore drops all its unshared pages.
//! Callers still own locking, publication and current authority checks.
use std::sync::Arc;

// Compare the start of the name inline before chasing a string allocation.
// The full key breaks all ties, including zero padding and shared prefixes.
type Prefix = [u8; 24];
mod page;
use page::Page;

/// Cloning the directory retains the complete previous view in constant time.
#[derive(Clone)]
pub struct Directory<K, V> {
    root: Arc<Page<(Prefix, K), V>>,
    name: fn(&K) -> &str,
    len: usize,
}

impl<K, V> Default for Directory<K, V> {
    fn default() -> Self {
        Self {
            root: Arc::new(Page::Leaf(Vec::new())),
            name: |_| "",
            len: 0,
        }
    }
}

impl<K: Ord, V> Directory<K, V> {
    /// Cache the ordered prefix of string keys in the pages. The projection
    /// must be stable and sort in the same order as K, e.g. String::as_str.
    pub fn by_name(name: fn(&K) -> &str) -> Self {
        Self {
            name,
            ..Self::default()
        }
    }

    fn prefix(&self, key: &K) -> Prefix {
        let name = (self.name)(key).as_bytes();
        let mut prefix = [0; size_of::<Prefix>()];
        let n = name.len().min(prefix.len());
        prefix[..n].copy_from_slice(&name[..n]);
        prefix
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.root.get((self.prefix(key), key))
    }

    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    /// The same ascending-key order as a BTreeMap, including across splits.
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.items().map(|(_, value)| value)
    }

    /// Key-only secondary indexes can share the page walk with readers of
    /// the original data. Each key occurs once, including internal bounds.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.items().map(|(key, _)| key)
    }

    fn items(&self) -> impl Iterator<Item = (&K, &V)> {
        let mut pending = vec![self.root.as_ref()];
        let mut leaf = [].iter();
        std::iter::from_fn(move || loop {
            if let Some(((_, key), value)) = leaf.next() {
                return Some((key, value));
            }
            match pending.pop()? {
                Page::Leaf(items) => leaf = items.iter(),
                Page::Branch(children) => {
                    pending.extend(children.iter().rev().map(|(_, page)| page.as_ref()));
                }
            }
        })
    }
}

impl<K: Ord + Clone, V: Clone> Directory<K, V> {
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let key = (self.prefix(&key), key);
        let root = Arc::make_mut(&mut self.root);
        let old = root.insert(key, value);
        if old.is_none() {
            self.len += 1;
            if let Some(right) = root.split() {
                let left = (root.last_key().clone(), self.root.clone());
                self.root = Arc::new(Page::Branch(vec![left, right]));
            }
        }
        old
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        // Most stale cleanup callbacks miss. Never copy pages on a miss.
        if !self.contains_key(key) {
            return None;
        }
        let key = (self.prefix(key), key.clone());
        let old = Arc::make_mut(&mut self.root).remove(&key)?;
        self.len -= 1;
        if let Page::Branch(children) = self.root.as_ref() {
            if children.len() == 1 {
                self.root = children[0].1.clone();
            }
        }
        Some(old)
    }
}

#[cfg(test)]
mod tests;
