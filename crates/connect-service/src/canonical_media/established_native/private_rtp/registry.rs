//! Commit both physical aliases and the original operation together. An
//! unpublished proposal owns no lock and has no effect on packet lookup.
use super::{ConnectionId, ControlResult, StreamControlError};
use arc_swap::ArcSwap;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

pub(in crate::canonical_media) trait Registration {
    fn record(&self) -> &str;
    fn members(&self) -> impl Iterator<Item = &ConnectionId>;
    fn staged(&self) -> bool;
    /// Core's switch for this group is visible, and the call is not restored.
    fn selected(&self) -> bool;
}

const FANOUT: usize = 32;
type Bucket<G> = BTreeMap<String, Vec<Arc<G>>>;
type Branch<G> = [Arc<Bucket<G>>; FANOUT];

// Path copying touches the directory and only the buckets containing the
// operation and its two connections. Empty subtrees share one allocation.
struct Index<G> {
    root: [Arc<Branch<G>>; FANOUT],
    hash: RandomState,
    len: usize,
}

impl<G> Default for Index<G> {
    fn default() -> Self {
        let empty = Arc::new(BTreeMap::new());
        let branch = Arc::new(std::array::from_fn(|_| empty.clone()));
        Self {
            root: std::array::from_fn(|_| branch.clone()),
            hash: RandomState::new(),
            len: 0,
        }
    }
}

impl<G> Clone for Index<G> {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            hash: self.hash.clone(),
            len: self.len,
        }
    }
}

impl<G> Index<G> {
    fn bucket(&self, key: &str) -> (usize, usize) {
        let hash = self.hash.hash_one(key) as usize;
        ((hash / FANOUT) % FANOUT, hash % FANOUT)
    }

    fn get(&self, key: &str) -> Option<&Vec<Arc<G>>> {
        let (i, j) = self.bucket(key);
        self.root[i][j].get(key)
    }

    fn edit(&mut self, key: &str) -> &mut Bucket<G> {
        let (i, j) = self.bucket(key);
        Arc::make_mut(&mut Arc::make_mut(&mut self.root[i])[j])
    }

    fn insert(&mut self, key: &str, group: &Arc<G>) {
        let choices = self.edit(key).entry(key.to_owned()).or_default();
        let new = choices.is_empty();
        choices.push(group.clone());
        self.len += usize::from(new);
    }

    fn remove(&mut self, key: &str, group: &Arc<G>) {
        if !self
            .get(key)
            .is_some_and(|groups| groups.iter().any(|g| Arc::ptr_eq(g, group)))
        {
            return;
        }
        let bucket = self.edit(key);
        let choices = bucket
            .get_mut(key)
            .expect("entry checked on this unpublished index");
        choices.retain(|g| !Arc::ptr_eq(g, group));
        if choices.is_empty() {
            bucket.remove(key);
            self.len -= 1;
        }
    }

    fn values(&self) -> impl Iterator<Item = &Arc<G>> {
        self.root
            .iter()
            .flat_map(|r| r.iter())
            .flat_map(|b| b.values().flatten())
    }
}

pub(in crate::canonical_media) struct Snapshot<G> {
    members: Index<G>,
    records: Index<G>,
}

impl<G> Clone for Snapshot<G> {
    fn clone(&self) -> Self {
        Self {
            members: self.members.clone(),
            records: self.records.clone(),
        }
    }
}

impl<G: Registration> Snapshot<G> {
    pub(in crate::canonical_media) fn get(&self, id: &ConnectionId) -> Option<&Vec<Arc<G>>> {
        self.members.get(id.as_str())
    }

    /// One of the two is inside a private group whose switch is visible, and
    /// the other is not inside that same group. Two who are both outside, and
    /// two inside one group, are not apart. A group that was only staged, or
    /// whose call is restored, keeps nobody apart.
    pub(in crate::canonical_media) fn apart(
        &self,
        one: &ConnectionId,
        other: &ConnectionId,
    ) -> bool {
        let inside = |id: &ConnectionId| {
            self.get(id)
                .into_iter()
                .flatten()
                .filter(|group| group.selected())
        };
        let together = inside(one).any(|group| group.members().any(|id| id == other));
        !together && (inside(one).next().is_some() || inside(other).next().is_some())
    }

    pub(super) fn for_record(&self, record: &str) -> impl Iterator<Item = &Arc<G>> {
        self.records.get(record).into_iter().flatten()
    }

    // A credential rotation can cover the retained remote as well as either
    // private member. Visit each registered generation exactly once.
    pub(super) fn groups(&self) -> impl Iterator<Item = &Arc<G>> {
        self.records.values()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(in crate::canonical_media) fn len(&self) -> usize {
        self.members.len
    }

    fn remove(&mut self, group: &Arc<G>) {
        for id in group.members() {
            self.members.remove(id.as_str(), group);
        }
        self.records.remove(group.record(), group);
    }

    fn register(
        &mut self,
        group: &Arc<G>,
        predecessor: Option<&Arc<G>>,
        capacity: usize,
    ) -> ControlResult<()> {
        // The cancelling owner normally removes both aliases. Help it finish
        // if this submission touches one of its members or needs its capacity.
        let aborted: Vec<_> = group
            .members()
            .filter_map(|id| self.get(id))
            .flatten()
            .chain(self.for_record(group.record()))
            .filter(|old| !old.staged())
            .cloned()
            .collect();
        for old in aborted {
            self.remove(&old);
        }
        let additions = group.members().filter(|id| self.get(id).is_none()).count();
        if self.members.len.saturating_add(additions) > capacity {
            let aborted: Vec<_> = self.groups().filter(|old| !old.staged()).cloned().collect();
            for old in aborted {
                self.remove(&old);
            }
        }
        match (
            predecessor,
            self.records.get(group.record()).map(Vec::as_slice),
        ) {
            (None, None) => {}
            (Some(old), Some([current]))
                if Arc::ptr_eq(old, current)
                    && old.staged()
                    && group
                        .members()
                        .any(|id| old.members().any(|retained| retained == id)) => {}
            _ => return Err(StreamControlError::Authority),
        }
        let additions = group.members().filter(|id| self.get(id).is_none()).count();
        if self.members.len.saturating_add(additions) > capacity
            || group.members().any(|id| {
                self.get(id).is_some_and(|choices| {
                    choices.len() != 1
                        || predecessor.is_none_or(|old| !Arc::ptr_eq(&choices[0], old))
                })
            })
        {
            return Err(StreamControlError::Authority);
        }
        for member in group.members() {
            self.members.insert(member.as_str(), group);
        }
        self.records.insert(group.record(), group);
        Ok(())
    }
}

pub(in crate::canonical_media) struct Registry<G> {
    published: ArcSwap<Snapshot<G>>,
    capacity: usize,
}

impl<G: Registration> Registry<G> {
    pub(in crate::canonical_media) fn new(capacity: usize) -> Self {
        Self {
            published: ArcSwap::from_pointee(Snapshot {
                members: Index::default(),
                records: Index::default(),
            }),
            capacity,
        }
    }

    pub(in crate::canonical_media) fn snapshot(&self) -> Arc<Snapshot<G>> {
        self.published.load_full()
    }

    fn change(
        &self,
        mut edit: impl FnMut(&mut Snapshot<G>) -> ControlResult<()>,
    ) -> ControlResult<()> {
        let mut before = self.snapshot();
        loop {
            let mut after = (*before).clone();
            edit(&mut after)?;
            let current = self.published.compare_and_swap(&before, Arc::new(after));
            if Arc::ptr_eq(&current, &before) {
                return Ok(());
            }
            before = arc_swap::Guard::into_inner(current);
        }
    }

    pub(super) fn register(
        &self,
        group: &Arc<G>,
        predecessor: Option<&Arc<G>>,
        current: impl Fn() -> bool,
    ) -> ControlResult<()> {
        self.change(|next| {
            if !current() {
                return Err(StreamControlError::Authority);
            }
            next.register(group, predecessor, self.capacity)
        })
    }

    pub(super) fn remove(&self, group: &Arc<G>) {
        self.published.rcu(|current| {
            let mut next = (**current).clone();
            next.remove(group);
            Arc::new(next)
        });
    }
}

#[cfg(test)]
mod tests;
