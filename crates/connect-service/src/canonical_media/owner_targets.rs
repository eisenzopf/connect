//! Core compares the policy Arc for all members of a scene, including
//! muted participants. Keep one policy and dispatch private media by the
//! reserved runtime connection. A registry entry alone grants no authority.
use super::{owner_start::Start, *};
use std::hash::{BuildHasher, RandomState};

const SHARDS: usize = 64;
type Bucket = Published<BTreeMap<ConnectionId, Weak<Start>>>;

pub(super) struct Targets {
    hash: RandomState,
    buckets: Box<[Bucket]>,
}

impl Default for Targets {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            buckets: (0..SHARDS).map(|_| Bucket::default()).collect(),
        }
    }
}

impl Targets {
    fn bucket(&self, id: &ConnectionId) -> &Bucket {
        &self.buckets[self.hash.hash_one(id.as_str()) as usize % SHARDS]
    }

    pub(super) fn get(&self, id: &ConnectionId) -> ControlResult<Option<Arc<Start>>> {
        Ok(self
            .bucket(id)
            .snapshot()
            .map_err(denied)?
            .get(id)
            .and_then(Weak::upgrade))
    }

    fn remove(&self, id: &ConnectionId, target: &Start) {
        let mut bucket = self.bucket(id).lock().unwrap_or_else(|p| p.into_inner());
        if bucket
            .get(id)
            .is_some_and(|weak| std::ptr::eq(weak.as_ptr(), target))
        {
            bucket.remove(id);
        }
    }
}

impl Start {
    pub(super) fn register(self: &Arc<Self>) -> ControlResult<()> {
        let id = self.pending.binding().connection();
        if self
            .policy
            .entries
            .snapshot()
            .map_err(denied)?
            .contains_key(id)
            || self.policy.replacement_target(id)?.is_some()
            || self.policy.initial_target(id)?.is_some()
            || self.policy.telephone_target(id)?.is_some()
        {
            return Err(StreamControlError::Authority);
        }
        // Reservation and installation capacity are held before entering
        // this shard. Do not upgrade or drop a strong Start under its lock.
        let mut bucket = self
            .policy
            .staged_targets
            .bucket(id)
            .lock()
            .map_err(denied)?;
        if bucket.get(id).is_some_and(|weak| weak.strong_count() != 0) {
            return Err(StreamControlError::Authority);
        }
        bucket.insert(id.clone(), Arc::downgrade(self));
        Ok(())
    }

    pub(super) fn unregister(&self) {
        self.policy
            .staged_targets
            .remove(self.pending.binding().connection(), self);
    }
}

impl Drop for Start {
    fn drop(&mut self) {
        self.unregister();
    }
}
