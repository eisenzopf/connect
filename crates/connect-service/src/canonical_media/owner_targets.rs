//! Core compares the policy Arc for all members of a scene, including
//! muted participants. Keep one policy and dispatch private media by the
//! reserved runtime connection. A registry entry alone grants no authority.
use super::{owner_start::Start, owner_telephone::line::Line, *};
use rvoip_core::staged_streams::local_audio::LocalAudioPurpose;
use std::hash::{BuildHasher, RandomState};

const SHARDS: usize = 64;
// Each shard has a single writer. Retained packet snapshots share all
// unchanged pages, including the weak references to physical targets.
type Bucket<V = Registration> = Published<directory::Entries<V>>;

#[derive(Clone)]
enum Registration {
    Native(Weak<Start>),
    Telephone(Weak<Line>),
}
impl Registration {
    fn live(&self) -> bool {
        match self {
            Self::Native(w) => w.strong_count() != 0,
            Self::Telephone(w) => w.strong_count() != 0,
        }
    }
    fn upgrade(&self) -> Option<Active> {
        match self {
            Self::Native(w) => w.upgrade().map(Active::Native),
            Self::Telephone(w) => w.upgrade().map(Active::Telephone),
        }
    }
}
pub(super) enum Active {
    Native(Arc<Start>),
    Telephone(Arc<Line>),
}
impl Active {
    pub(super) fn routes(&self) -> &owner_program::Routes {
        match self {
            Self::Native(n) => &n.routes,
            Self::Telephone(t) => &t.routes,
        }
    }
    pub(super) fn lease(
        &self,
        scope: &MediaScope<'_>,
        purpose: Option<&LocalAudioPurpose>,
        output: bool,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        match self {
            Self::Native(n) => n.lease(scope, purpose, output),
            Self::Telephone(t) => t
                .private
                .upgrade()
                .ok_or(StreamControlError::NotReady)?
                .lease(scope, purpose, output),
        }
    }
}

pub(super) struct Targets {
    hash: RandomState,
    buckets: Box<[Bucket]>,
}

impl Default for Targets {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            buckets: (0..SHARDS).map(|_| directory::new()).collect(),
        }
    }
}

impl Targets {
    fn bucket(&self, id: &ConnectionId) -> &Bucket {
        &self.buckets[self.hash.hash_one(id.as_str()) as usize % SHARDS]
    }

    pub(super) fn get(&self, id: &ConnectionId) -> ControlResult<Option<Arc<Start>>> {
        match self.active(id)? {
            Some(Active::Telephone(_)) => Err(StreamControlError::Authority),
            Some(Active::Native(n)) => Ok(Some(n)),
            None => Ok(None),
        }
    }
    pub(super) fn active(&self, id: &ConnectionId) -> ControlResult<Option<Active>> {
        Ok(self
            .bucket(id)
            .snapshot()
            .map_err(denied)?
            .get(id)
            .and_then(Registration::upgrade))
    }
    fn remove(&self, id: &ConnectionId, belongs: impl FnOnce(&Registration) -> bool) {
        release(self.bucket(id), id, belongs);
    }
}
impl Policy {
    fn register_owner_target(&self, id: &ConnectionId, leg: Registration) -> ControlResult<()> {
        if self.entries.snapshot().map_err(denied)?.contains_key(id)
            || self.replacement_target(id)?.is_some()
            || self.initial_target(id)?.is_some()
            || self.telephone_target(id)?.is_some()
        {
            return Err(StreamControlError::Authority);
        }
        reserve(self.staged_targets.bucket(id), id, leg, Registration::live)
    }
}
// Both adapters share Core's policy and reservation. Never upgrade a
// weak reference under the writer. The last drop also unregisters.
fn reserve<V: Clone>(
    bucket: &Bucket<V>,
    id: &ConnectionId,
    leg: V,
    live: impl FnOnce(&V) -> bool,
) -> ControlResult<()> {
    let mut entries = bucket.lock().map_err(denied)?;
    if entries.get(id).is_some_and(live) {
        return Err(StreamControlError::Authority);
    }
    entries.insert(id.clone(), leg);
    Ok(())
}

fn release<V: Clone>(bucket: &Bucket<V>, id: &ConnectionId, belongs: impl FnOnce(&V) -> bool) {
    let mut entries = bucket.lock().unwrap_or_else(|p| p.into_inner());
    if entries.get(id).is_some_and(belongs) {
        entries.remove(id);
    }
}

impl Start {
    pub(super) fn register(self: &Arc<Self>) -> ControlResult<()> {
        self.policy.register_owner_target(
            self.pending.binding().connection(),
            Registration::Native(Arc::downgrade(self)),
        )
    }
    pub(super) fn unregister(&self) {
        self.policy.staged_targets.remove(
            self.pending.binding().connection(),
            |entry| matches!(entry,Registration::Native(w) if std::ptr::eq(w.as_ptr(),self)),
        );
    }
}
impl Drop for Start {
    fn drop(&mut self) {
        self.unregister();
    }
}
impl Line {
    pub(super) fn register(self: &Arc<Self>, policy: &Policy) -> ControlResult<()> {
        policy.register_owner_target(
            &self.connection,
            Registration::Telephone(Arc::downgrade(self)),
        )
    }
}
impl Drop for Line {
    fn drop(&mut self) {
        if let Some(policy) = self.policy.upgrade() {
            policy.staged_targets.remove(
                &self.connection,
                |entry| matches!(entry,Registration::Telephone(w) if std::ptr::eq(w.as_ptr(),self)),
            );
        }
    }
}

#[cfg(test)]
mod tests;
