//! Control-plane indexes for enrolled Session incarnations. The commit hook looks
//! up only changed dependency keys. No packet calls into either index.
use crate::NativeSessionOwner;
use super::established::Key;
use connect_protocol::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, hash_map::RandomState};
use std::hash::{BuildHasher, Hash};
use std::sync::{Arc, Mutex, Weak};
use std::sync::atomic::{AtomicUsize, Ordering};

const SHARDS: usize = 64;

struct Shards<K, V> {
    hash: RandomState,
    entries: [Mutex<BTreeMap<K, V>>; SHARDS],
}
impl<K, V> Default for Shards<K, V> {
    fn default() -> Self {
        Self { hash: RandomState::new(), entries: std::array::from_fn(|_| Mutex::new(BTreeMap::new())) }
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
}

impl Index {
    pub(crate) fn is_empty(&self) -> bool {
        self.registrations.load(Ordering::Acquire) == 0
    }

    /// Release expired endpoint snapshots outside media processing. A live
    /// original keeps its own fenced reservation until it settles.
    pub(crate) fn reclaim_expired(&self, now: i64) -> Result<()> {
        if self.is_empty() { return Ok(()); }
        loop {
            let mut expires = self.expires.lock().map_err(|_| Error::storage())?;
            if !expires.first().is_some_and(|entry| entry.0 <= now) { return Ok(()); }
            let (_, session, incarnation) = expires.pop_first().ok_or_else(Error::storage)?;
            drop(expires);
            if let Some(owner) = self.get(&session)? {
                if owner.incarnation() == incarnation { self.remove(&owner)?; }
            }
        }
    }

    pub(crate) fn get(&self, session: &str) -> Result<Option<Arc<NativeSessionOwner>>> {
        Ok(self.sessions.shard(session).lock().map_err(|_| Error::storage())?.get(session).cloned())
    }

    pub(crate) fn watch(&self, owner: &Arc<NativeSessionOwner>, key: Key) -> Result<()> {
        let mut shard = self.watched.shard(&key).lock().map_err(|_| Error::storage())?;
        let listeners = shard.entry(key).or_default();
        listeners.retain(|listener| listener.strong_count() != 0);
        if !listeners.iter().any(|listener| listener.as_ptr() == Arc::as_ptr(owner)) {
            listeners.push(Arc::downgrade(owner));
        }
        Ok(())
    }

    pub(crate) fn unwatch(&self, owner: &NativeSessionOwner, key: &Key) -> Result<()> {
        let mut shard = self.watched.shard(key).lock().map_err(|_| Error::storage())?;
        if let Some(listeners) = shard.get_mut(key) {
            listeners.retain(|listener| listener.strong_count() != 0 && !std::ptr::eq(listener.as_ptr(), owner));
            if listeners.is_empty() { shard.remove(key); }
        }
        Ok(())
    }

    pub(crate) fn interested(&self, key: &Key) -> Result<bool> {
        if self.is_empty() { return Ok(false); }
        if let Some(session) = key.movement_session() { return Ok(self.get(session)?.is_some()); }
        Ok(self.watched.shard(key).lock().map_err(|_| Error::storage())?.contains_key(key))
    }

    pub(crate) fn insert(&self, owner: &Arc<NativeSessionOwner>, keys: &BTreeSet<Key>) -> Result<()> {
        for key in keys {
            self.watch(owner, key.clone())?;
        }
        self.expires.lock().map_err(|_| Error::storage())?
            .insert((owner.expires_at(), owner.session_id().into(), owner.incarnation().into()));
        let mut shard = self.sessions.shard(owner.session_id()).lock().map_err(|_| Error::storage())?;
        if shard.insert(owner.session_id().to_owned(), owner.clone()).is_none() {
            self.registrations.fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    pub(crate) fn remove(&self, owner: &Arc<NativeSessionOwner>) -> Result<()> {
        owner.retire()?;
        let mut shard = self.sessions.shard(owner.session_id()).lock().map_err(|_| Error::storage())?;
        if shard.get(owner.session_id()).is_some_and(|current| Arc::ptr_eq(owner, current)) {
            shard.remove(owner.session_id());
            self.registrations.fetch_sub(1, Ordering::Release);
        }
        drop(shard);
        self.expires.lock().map_err(|_| Error::storage())?
            .remove(&(owner.expires_at(), owner.session_id().into(), owner.incarnation().into()));
        // Drop the exact old incarnation even if its operation receipt still owns an Arc.
        for key in owner.watch_keys() {
            self.unwatch(owner, &key)?;
        }
        Ok(())
    }

    pub(crate) fn suspend_affected(&self, changes: &BTreeSet<Key>, suspended: &mut Vec<Arc<NativeSessionOwner>>) -> Result<()> {
        if self.is_empty() { return Ok(()); }
        let mut affected = BTreeMap::new();
        for key in changes {
            if let Some(session) = key.movement_session() {
                if let Some(owner) = self.get(session)? {
                    affected.insert(Arc::as_ptr(&owner), owner);
                }
            }
            let shard = self.watched.shard(key).lock().map_err(|_| Error::storage())?;
            for owner in shard.get(key).into_iter().flatten().filter_map(Weak::upgrade) {
                affected.insert(Arc::as_ptr(&owner), owner);
            }
        }
        // Never hold an index lock while entering the per-Session publication fence.
        for owner in affected.into_values() {
            if !suspended.iter().any(|held| Arc::ptr_eq(held,&owner)) {
                owner.suspend()?;
                suspended.push(owner);
            }
        }
        Ok(())
    }
}
