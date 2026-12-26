//! Control-plane indexes for enrolled Session incarnations. The commit hook looks
//! up only changed dependency keys. No packet calls into either index.
use super::established::Key;
use crate::NativeSessionOwner;
use connect_protocol::{Error, Result};
use std::collections::{hash_map::RandomState, BTreeMap, BTreeSet};
use std::hash::{BuildHasher, Hash};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const SHARDS: usize = 64;

struct Shards<K, V> {
    hash: RandomState,
    entries: [Mutex<BTreeMap<K, V>>; SHARDS],
}
impl<K, V> Default for Shards<K, V> {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            entries: std::array::from_fn(|_| Mutex::new(BTreeMap::new())),
        }
    }
}
impl<K: Ord + Hash, V> Shards<K, V> {
    fn shard<Q: Hash + ?Sized>(&self, key: &Q) -> &Mutex<BTreeMap<K, V>> {
        &self.entries[self.hash.hash_one(key) as usize % SHARDS]
    }
}

#[derive(Default)]
pub(crate) struct Index {
    // Session IDs are primary keys in the installation. Each value also binds
    // its tenant, installation and a never-reused ownership incarnation.
    sessions: Shards<String, Arc<NativeSessionOwner>>,
    watched: Shards<Key, Vec<Weak<NativeSessionOwner>>>,
    expires: Mutex<BTreeSet<(i64, String, String)>>,
    registrations: AtomicUsize,
    pub(super) changed: Arc<event_listener::Event>,
}

impl Index {
    pub(crate) fn is_empty(&self) -> bool {
        self.registrations.load(Ordering::Acquire) == 0
    }

    /// The scheduler must see an earlier root even when registration races
    /// its last read of an empty queue. Notify only for a new minimum.
    fn schedule(
        &self,
        expires: &mut BTreeSet<(i64, String, String)>,
        entry: (i64, String, String),
    ) {
        let earlier = expires.first().is_none_or(|prior| entry.0 < prior.0);
        expires.insert(entry);
        if earlier {
            self.changed.notify(usize::MAX);
        }
    }

    /// Release expired endpoint snapshots outside media processing. A live
    /// original keeps its own fenced reservation until it settles.
    pub(super) fn reclaim_and_next(&self) -> Result<Option<Instant>> {
        if self.is_empty() {
            return Ok(None);
        }
        loop {
            let mut expires = self.expires.lock().map_err(|_| Error::storage())?;
            let Some((until, ..)) = expires.first() else {
                return Ok(None);
            };
            if *until > crate::now() {
                // Expires is an absolute UTC second. Preserve its fractional
                // distance from now and recheck wall time on every wake.
                let delta = UNIX_EPOCH
                    .checked_add(Duration::from_secs(*until as u64))
                    .ok_or_else(Error::storage)?
                    .duration_since(SystemTime::now())
                    .unwrap_or_default();
                return Ok(Instant::now().checked_add(delta));
            }
            let (_, session, incarnation) = expires.pop_first().ok_or_else(Error::storage)?;
            drop(expires);
            if let Some(owner) = self.get(&session)? {
                if owner.incarnation() == incarnation {
                    self.remove(&owner)?;
                }
            }
        }
    }

    pub(crate) fn get(&self, session: &str) -> Result<Option<Arc<NativeSessionOwner>>> {
        Ok(self
            .sessions
            .shard(session)
            .lock()
            .map_err(|_| Error::storage())?
            .get(session)
            .cloned())
    }

    pub(crate) fn watch(&self, owner: &Arc<NativeSessionOwner>, key: Key) -> Result<()> {
        let mut shard = self
            .watched
            .shard(&key)
            .lock()
            .map_err(|_| Error::storage())?;
        let listeners = shard.entry(key).or_default();
        listeners.retain(|listener| listener.strong_count() != 0);
        if !listeners
            .iter()
            .any(|listener| listener.as_ptr() == Arc::as_ptr(owner))
        {
            listeners.push(Arc::downgrade(owner));
        }
        Ok(())
    }

    pub(crate) fn unwatch(&self, owner: &NativeSessionOwner, key: &Key) -> Result<()> {
        let mut shard = self
            .watched
            .shard(key)
            .lock()
            .map_err(|_| Error::storage())?;
        if let Some(listeners) = shard.get_mut(key) {
            listeners.retain(|listener| {
                listener.strong_count() != 0 && !std::ptr::eq(listener.as_ptr(), owner)
            });
            if listeners.is_empty() {
                shard.remove(key);
            }
        }
        Ok(())
    }

    pub(crate) fn interested(&self, key: &Key) -> Result<bool> {
        if self.is_empty() {
            return Ok(false);
        }
        if let Some(session) = key.movement_session() {
            return Ok(self.get(session)?.is_some());
        }
        Ok(self
            .watched
            .shard(key)
            .lock()
            .map_err(|_| Error::storage())?
            .contains_key(key))
    }

    pub(crate) fn insert(
        &self,
        owner: &Arc<NativeSessionOwner>,
        keys: &BTreeSet<Key>,
    ) -> Result<()> {
        for key in keys {
            self.watch(owner, key.clone())?;
        }
        let mut shard = self
            .sessions
            .shard(owner.session_id())
            .lock()
            .map_err(|_| Error::storage())?;
        // Install the owner and expiry under the same guards. The worker
        // drops the expiry guard before looking up an incarnation.
        let mut expires = self.expires.lock().map_err(|_| Error::storage())?;
        if shard
            .insert(owner.session_id().to_owned(), owner.clone())
            .is_none()
        {
            self.registrations.fetch_add(1, Ordering::Release);
        }
        self.schedule(
            &mut expires,
            (
                owner.expires_at(),
                owner.session_id().into(),
                owner.incarnation().into(),
            ),
        );
        Ok(())
    }

    pub(crate) fn remove(&self, owner: &Arc<NativeSessionOwner>) -> Result<()> {
        owner.retire()?;
        let mut shard = self
            .sessions
            .shard(owner.session_id())
            .lock()
            .map_err(|_| Error::storage())?;
        if shard
            .get(owner.session_id())
            .is_some_and(|current| Arc::ptr_eq(owner, current))
        {
            shard.remove(owner.session_id());
            self.registrations.fetch_sub(1, Ordering::Release);
        }
        drop(shard);
        self.expires.lock().map_err(|_| Error::storage())?.remove(&(
            owner.expires_at(),
            owner.session_id().into(),
            owner.incarnation().into(),
        ));
        // Drop the exact old incarnation even if its operation receipt still owns an Arc.
        for key in owner.watch_keys() {
            self.unwatch(owner, &key)?;
        }
        Ok(())
    }

    pub(crate) fn suspend_affected(
        &self,
        changes: &BTreeSet<Key>,
        suspended: &mut Vec<Arc<NativeSessionOwner>>,
    ) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        let mut affected = BTreeMap::new();
        for key in changes {
            if let Some(session) = key.movement_session() {
                if let Some(owner) = self.get(session)? {
                    affected.insert(Arc::as_ptr(&owner), owner);
                }
            }
            let shard = self
                .watched
                .shard(key)
                .lock()
                .map_err(|_| Error::storage())?;
            for owner in shard
                .get(key)
                .into_iter()
                .flatten()
                .filter_map(Weak::upgrade)
            {
                affected.insert(Arc::as_ptr(&owner), owner);
            }
        }
        // Never hold an index lock while entering the per-Session publication fence.
        for owner in affected.into_values() {
            if !suspended.iter().any(|held| Arc::ptr_eq(held, &owner)) {
                owner.suspend()?;
                suspended.push(owner);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use event_listener::Listener;

    #[test]
    fn earlier_incarnation_expiry_replaces_the_pending_wake_and_reaps_only_due_names() {
        let index = Index::default();
        let at = crate::now();
        let later = (at + 300, "session".into(), "later".into());
        let earlier = (at + 60, "session".into(), "earlier".into());
        // Detached incarnations may still have pending expiry entries while
        // a different owner is installed. No media authority is constructed.
        index.registrations.store(1, Ordering::Release);
        index.schedule(&mut index.expires.lock().unwrap(), later.clone());
        let listener = index.changed.listen();
        let original = index.reclaim_and_next().unwrap().unwrap();
        index.schedule(&mut index.expires.lock().unwrap(), earlier);
        assert!(listener.wait_timeout(Duration::from_secs(1)).is_some());
        let rescheduled = index.reclaim_and_next().unwrap().unwrap();
        assert!(rescheduled < original);
        let _clock = crate::test_clock::Clock::at(at + 60);
        assert!(index.reclaim_and_next().unwrap().is_some());
        assert_eq!(*index.expires.lock().unwrap(), BTreeSet::from([later]));
    }
}
