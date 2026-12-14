use super::Prefix;
use std::sync::Arc;

// Every page except the root is at least half full. Interior keys are the
// inclusive upper bounds of their children. Every key/value lives in a leaf.
pub(super) const CAPACITY: usize = 16;
type Child<K, V> = (K, Arc<Page<K, V>>);

#[derive(Clone)]
pub(super) enum Page<K, V> {
    Leaf(Vec<(K, V)>),
    Branch(Vec<Child<K, V>>),
}

fn child<K: Ord, V>(children: &[Child<K, V>], key: &K) -> usize {
    children
        .iter()
        .position(|(last, _)| last >= key)
        .unwrap_or(children.len() - 1)
}

impl<K: Ord, V> Page<(Prefix, K), V> {
    pub(super) fn get(&self, key: (Prefix, &K)) -> Option<&V> {
        let mut page = self;
        loop {
            match page {
                Self::Leaf(items) => {
                    return items
                        .iter()
                        .find(|((tag, k), _)| *tag == key.0 && k == key.1)
                        .map(|(_, v)| v);
                }
                Self::Branch(children) => {
                    let index = children
                        .iter()
                        .position(|((tag, last), _)| (*tag, last) >= key)
                        .unwrap_or(children.len() - 1);
                    page = &children[index].1;
                }
            }
        }
    }
}
impl<K: Ord, V> Page<K, V> {
    fn len(&self) -> usize {
        match self {
            Self::Leaf(items) => items.len(),
            Self::Branch(children) => children.len(),
        }
    }

    // Called only on a non-root page, or the left side of a root split.
    pub(super) fn last_key(&self) -> &K {
        match self {
            Self::Leaf(items) => &items[items.len() - 1].0,
            Self::Branch(children) => &children[children.len() - 1].0,
        }
    }
}

impl<K: Ord + Clone, V: Clone> Page<K, V> {
    pub(super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        match self {
            Self::Leaf(items) => match items.binary_search_by(|(k, _)| k.cmp(&key)) {
                Ok(index) => Some(std::mem::replace(&mut items[index].1, value)),
                Err(index) => {
                    items.insert(index, (key, value));
                    None
                }
            },
            Self::Branch(children) => {
                let index = child(children, &key);
                let old = Arc::make_mut(&mut children[index].1).insert(key, value);
                if old.is_none() {
                    Self::refresh(children, index);
                }
                old
            }
        }
    }

    pub(super) fn remove(&mut self, key: &K) -> Option<V> {
        match self {
            Self::Leaf(items) => {
                let index = items.binary_search_by(|(k, _)| k.cmp(key)).ok()?;
                Some(items.remove(index).1)
            }
            Self::Branch(children) => {
                let mut index = child(children, key);
                let changed = Arc::make_mut(&mut children[index].1);
                let old = changed.remove(key)?;
                if changed.len() < CAPACITY / 2 {
                    // The parent starts with at least two children. Join the
                    // underfull page to its neighbour, then split if necessary.
                    index = index.saturating_sub(1);
                    let (_, right) = children.remove(index + 1);
                    let left = Arc::make_mut(&mut children[index].1);
                    match (left, Arc::unwrap_or_clone(right)) {
                        (Self::Leaf(a), Self::Leaf(b)) => a.extend(b),
                        (Self::Branch(a), Self::Branch(b)) => a.extend(b),
                        _ => unreachable!("all leaves have the same depth"),
                    }
                }
                Self::refresh(children, index);
                Some(old)
            }
        }
    }

    fn refresh(children: &mut Vec<Child<K, V>>, index: usize) {
        let (upper, page) = &mut children[index];
        let right = Arc::make_mut(page).split();
        if upper != page.last_key() {
            upper.clone_from(page.last_key());
        }
        if let Some(right) = right {
            children.insert(index + 1, right);
        }
    }

    pub(super) fn split(&mut self) -> Option<Child<K, V>> {
        if self.len() <= CAPACITY {
            return None;
        }
        let middle = self.len() / 2;
        let other = match self {
            Self::Leaf(items) => Self::Leaf(items.split_off(middle)),
            Self::Branch(children) => Self::Branch(children.split_off(middle)),
        };
        Some((other.last_key().clone(), Arc::new(other)))
    }
}
