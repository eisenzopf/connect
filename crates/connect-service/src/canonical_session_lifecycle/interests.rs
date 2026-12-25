//! A signed status read arms loss detection before consulting its owner.
//! Normal delivery uses the route worker. On saturation a matching interest
//! retains the latest committed hint. No Store callback waits on a socket.
use crate::canonical_runtime::Physical;
use crate::peer_authority::operation_delivery::{Listener, Watch};
use arc_swap::{ArcSwap, ArcSwapOption};
use connect_protocol::{Error, Result};
use connect_store::OperationStateChange;
use rvoip_uctp::v2::reachability::RouteHandle;
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

const SHARDS: usize = 128;
const MAX_PENDING: usize = 1024;
/// Notices one connection may have in its route's queue at once. The rest wait
/// here, so a busy connection cannot fill that queue and be taken for a lost one.
const MAX_QUEUED: usize = 8;

pub(crate) struct Readers {
    active: Mutex<HashMap<String, Registration>>,
    queued: Arc<Semaphore>,
}

impl Default for Readers {
    fn default() -> Self {
        Self {
            active: Mutex::default(),
            queued: Arc::new(Semaphore::new(MAX_QUEUED)),
        }
    }
}

struct Registration {
    interest: Arc<Interest>,
    reading: usize,
    parked: bool,
}

struct Interest {
    owner: String,
    provisional: bool,
    operation: String,
    peer: crate::back_reference::BackRef<Physical>,
    lifetime: CancellationToken,
    missed: ArcSwapOption<OperationStateChange>,
    visibility: Watch,
    unsent: Mutex<Unsent>,
    queued: Arc<Semaphore>,
}

/// A connection owes each operation it reads at most one notice, the newest,
/// and one task sends it, however long the connection stays busy.
#[derive(Default)]
struct Unsent {
    latest: Option<Arc<OperationStateChange>>,
    sending: bool,
}

pub(crate) struct Interests {
    hash: RandomState,
    slots: [ArcSwap<Vec<Weak<Interest>>>; SHARDS],
    overflow: Notify,
}

impl Default for Interests {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            slots: std::array::from_fn(|_| ArcSwap::from_pointee(Vec::new())),
            overflow: Notify::new(),
        }
    }
}

// Capture the interested physical incarnations before enumerating routes.
// A connection admitted after that snapshot cannot have missed the commit.
pub(super) struct Targets(Vec<Weak<Interest>>);
pub(super) struct Target(Weak<Interest>);

impl Targets {
    pub(super) fn select(
        self,
        handles: &[RouteHandle],
        change: &Arc<OperationStateChange>,
    ) -> Vec<(RouteHandle, Target)> {
        let mut selected = Vec::new();
        for pending in self.0 {
            let Some(entry) = pending.upgrade() else {
                continue;
            };
            let Some(peer) = entry.peer.upgrade() else {
                continue;
            };
            if let Some(handle) = handles.iter().find(|route| peer.owns_route(route)) {
                if entry.offer(change) {
                    selected.push((handle.clone(), Target(pending)));
                }
            } else {
                entry.lifetime.cancel();
            }
        }
        selected
    }
}

impl Target {
    /// The newest unsent change, once the connection has room for it. `None`
    /// ends this task; a later change then starts another.
    pub(super) async fn next(
        &self,
    ) -> Option<(OwnedSemaphorePermit, Arc<OperationStateChange>, Listener)> {
        let queued = self.0.upgrade()?.queued.clone();
        let room = queued.acquire_owned().await.ok()?;
        let entry = self.0.upgrade()?;
        let change = entry.unsent()?;
        Some((room, change, entry.visibility.subscribe()))
    }

    pub(super) fn lost(&self) {
        if let Some(entry) = self.0.upgrade() {
            entry.lifetime.cancel();
        }
    }

    pub(super) fn delivered(&self, change: &OperationStateChange) {
        if !matches!(change.state.as_str(), "failed" | "cancelled" | "completed") {
            return;
        }
        let Some(entry) = self.0.upgrade() else {
            return;
        };
        let Some(peer) = entry.peer.upgrade() else {
            return;
        };
        let mut active = peer
            .operation_reads
            .active
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if active
            .get(&entry.operation)
            .is_some_and(|old| Arc::ptr_eq(&old.interest, &entry))
        {
            active.remove(&entry.operation);
        }
    }
}

fn prefer(
    previous: &Arc<OperationStateChange>,
    next: &Arc<OperationStateChange>,
) -> Arc<OperationStateChange> {
    let rank = |c: &OperationStateChange| {
        (
            matches!(c.state.as_str(), "failed" | "cancelled" | "completed"),
            c.revision,
        )
    };
    if rank(previous) > rank(next) {
        previous.clone()
    } else {
        next.clone()
    }
}

/// Admission may capture a cold original before a physical reader is
/// available. This slot holds at most one change and grants no access.
pub(crate) struct Admission(Arc<Interest>);
impl Interest {
    /// Whether the caller must start the task that sends this change.
    fn offer(&self, change: &Arc<OperationStateChange>) -> bool {
        let mut unsent = self.unsent.lock().unwrap_or_else(|p| p.into_inner());
        unsent.latest = Some(
            unsent
                .latest
                .as_ref()
                .map_or_else(|| change.clone(), |old| prefer(old, change)),
        );
        !std::mem::replace(&mut unsent.sending, true)
    }

    fn unsent(&self) -> Option<Arc<OperationStateChange>> {
        let mut unsent = self.unsent.lock().unwrap_or_else(|p| p.into_inner());
        let latest = unsent.latest.take();
        unsent.sending = latest.is_some();
        latest
    }

    fn keep(&self, change: &Arc<OperationStateChange>) {
        self.missed.rcu(|old| {
            Some(
                old.as_ref()
                    .map_or_else(|| change.clone(), |p| prefer(p, change)),
            )
        });
    }
}

impl Interests {
    fn bucket(&self, owner: &str, operation: &str) -> &ArcSwap<Vec<Weak<Interest>>> {
        &self.slots[(self.hash.hash_one((owner, operation)) as usize) % SHARDS]
    }

    fn register(&self, interest: &Arc<Interest>) {
        self.bucket(&interest.owner, &interest.operation)
            .rcu(|current| {
                let mut next = Vec::with_capacity(current.len() + 1);
                next.extend(
                    current
                        .iter()
                        .filter(|item| item.strong_count() > 0)
                        .cloned(),
                );
                next.push(Arc::downgrade(interest));
                Arc::new(next)
            });
    }

    fn matching(&self, change: &OperationStateChange, mut visit: impl FnMut(&Arc<Interest>)) {
        let entries = self.bucket(&change.owner_id, &change.operation_id).load();
        for entry in entries.iter().filter_map(Weak::upgrade) {
            if entry.owner == change.owner_id && entry.operation == change.operation_id {
                visit(&entry);
            }
        }
    }

    pub(crate) fn admitting(&self, owner: &str, operation: &str) -> Admission {
        let entry = Arc::new(Interest {
            owner: owner.into(),
            operation: operation.into(),
            provisional: true,
            peer: Weak::new().into(),
            lifetime: CancellationToken::new(),
            missed: ArcSwapOption::empty(),
            visibility: Watch::default(),
            unsent: Mutex::default(),
            // An admission is not a connection and never sends.
            queued: Arc::new(Semaphore::new(0)),
        });
        self.register(&entry);
        Admission(entry)
    }

    // Publish to admissions before enumerating physical readers. If arm
    // raced this store, either inherit() sees it or ordinary delivery
    // (including its overflow path) sees the newly registered reader.
    pub(super) fn before_send(&self, change: &OperationStateChange) {
        self.matching(change, |entry| {
            if entry.provisional {
                entry.keep(&Arc::new(change.clone()));
            }
        });
    }

    pub(crate) fn inherit(&self, admission: &Admission, read: &Read<'_>, record: &str) {
        if admission.0.lifetime.is_cancelled() {
            read.entry.lifetime.cancel();
            return;
        }
        if let Some(change) = admission.0.missed.swap(None) {
            if change.record_id == record
                && change.owner_id == read.entry.owner
                && change.operation_id == read.entry.operation
            {
                read.entry.keep(&change);
                self.overflow.notify_one();
            }
        }
    }

    /// The ordinary queue is already full. Keep a single wake for the next
    /// authorized read, including changes that did not increment revision.
    pub(super) fn retain(&self, change: OperationStateChange) {
        let change = Arc::new(change);
        self.matching(&change, |entry| {
            if entry.provisional {
                return;
            }
            entry.keep(&change);
            self.overflow.notify_one();
        });
    }

    pub(super) async fn overflow(&self) {
        self.overflow.notified().await
    }

    /// Only invoked after overflow. Multiple peers may share a signed owner.
    pub(super) fn take(&self) -> Vec<Arc<OperationStateChange>> {
        let mut unique = HashMap::new();
        for bucket in &self.slots {
            for entry in bucket.load().iter().filter_map(Weak::upgrade) {
                if entry.provisional {
                    continue;
                }
                if let Some(change) = entry.missed.swap(None) {
                    unique
                        .entry((
                            entry.owner.clone(),
                            entry.operation.clone(),
                            change.record_id.clone(),
                        ))
                        .and_modify(|old| *old = prefer(old, &change))
                        .or_insert(change);
                }
            }
        }
        unique.into_values().collect()
    }

    pub(super) fn targets(&self, change: &OperationStateChange) -> Option<Targets> {
        let mut entries = Vec::new();
        self.matching(change, |entry| {
            if !entry.provisional {
                entries.push(Arc::downgrade(entry));
            }
        });
        (!entries.is_empty()).then_some(Targets(entries))
    }

    // The worker has shut down. No matching reader can get a wake.
    pub(super) fn lost(&self, change: &OperationStateChange) {
        self.matching(change, |entry| entry.lifetime.cancel());
    }

    pub(crate) fn arm<'a>(
        &self,
        physical: &'a Arc<Physical>,
        owner: &str,
        operation: &str,
    ) -> Result<Read<'a>> {
        self.arm_reader(
            &physical.operation_reads,
            owner,
            operation,
            Arc::downgrade(physical).into(),
            &physical.lifetime,
        )
    }

    fn arm_reader<'a>(
        &self,
        readers: &'a Readers,
        owner: &str,
        operation: &str,
        peer: crate::back_reference::BackRef<Physical>,
        lifetime: &CancellationToken,
    ) -> Result<Read<'a>> {
        let mut active = readers.active.lock().map_err(|_| Error::storage())?;
        if let Some(existing) = active.get_mut(operation) {
            if existing.interest.owner != owner {
                return Err(Error::forbidden());
            }
            existing.reading += 1;
            return Ok(Read {
                readers,
                entry: existing.interest.clone(),
                observed: None,
            });
        }
        if active.len() >= MAX_PENDING {
            return Err(Error::new(
                "capacity-exceeded",
                "Too many unresolved status reads",
            ));
        }
        let entry = Arc::new(Interest {
            owner: owner.into(),
            provisional: false,
            operation: operation.into(),
            peer,
            lifetime: lifetime.clone(),
            missed: ArcSwapOption::empty(),
            visibility: Watch::default(),
            unsent: Mutex::default(),
            queued: readers.queued.clone(),
        });
        self.register(&entry);
        active.insert(
            operation.into(),
            Registration {
                interest: entry.clone(),
                reading: 1,
                parked: false,
            },
        );
        Ok(Read {
            readers,
            entry,
            observed: None,
        })
    }
}

pub(crate) struct Read<'a> {
    readers: &'a Readers,
    entry: Arc<Interest>,
    observed: Option<bool>,
}

impl Read<'_> {
    pub(crate) fn visibility(&self) -> &Watch {
        &self.entry.visibility
    }

    pub(crate) fn observed(&mut self, terminal: bool) {
        self.observed = Some(terminal);
    }
}

impl Drop for Read<'_> {
    fn drop(&mut self) {
        let mut active = self
            .readers
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(reg) = active.get_mut(&self.entry.operation) else {
            return;
        };
        if !Arc::ptr_eq(&reg.interest, &self.entry) {
            return;
        }
        reg.reading -= 1;
        // A correlated terminal response belongs to just this Get. Other
        // readers on the same route still need their unsolicited wake.
        if self.observed == Some(false) {
            reg.parked = true;
        }
        if !reg.parked && reg.reading == 0 {
            active.remove(&self.entry.operation);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notice(owner: &str, operation: &str, state: &str) -> OperationStateChange {
        OperationStateChange {
            owner_id: owner.into(),
            operation_id: operation.into(),
            record_id: "record".into(),
            state: state.into(),
            revision: 7,
            progress: true,
            conversation_id: None,
            session_id: None,
        }
    }

    #[test]
    fn cold_status_commit_between_admission_and_physical_arm_survives_a_drain() {
        let registry = Interests::default();
        let readers = Readers::default();
        let peer = CancellationToken::new();
        let admission = registry.admitting("one", "op");
        let done = notice("one", "op", "completed");
        registry.before_send(&done);
        assert!(registry.targets(&done).is_none());
        assert!(registry.take().is_empty());
        let mut read = registry
            .arm_reader(&readers, "one", "op", Weak::new().into(), &peer)
            .unwrap();
        registry.inherit(&admission, &read, "record");
        read.observed(false);
        drop(read);
        assert_eq!(*registry.take()[0], done);
        assert!(registry.take().is_empty());
        assert!(!peer.is_cancelled());
    }

    #[test]
    fn failed_first_read_cannot_disarm_a_concurrent_success() {
        let registry = Interests::default();
        let readers = Readers::default();
        let peer = CancellationToken::new();
        let first = registry
            .arm_reader(&readers, "one", "op", Weak::new().into(), &peer)
            .unwrap();
        let mut second = registry
            .arm_reader(&readers, "one", "op", Weak::new().into(), &peer)
            .unwrap();
        second.observed(false);
        drop(second);
        drop(first);
        registry.retain(notice("one", "op", "completed"));
        assert_eq!(registry.take().len(), 1);
        assert!(!peer.is_cancelled());
    }

    #[test]
    fn terminal_get_does_not_consume_another_readers_queued_wake() {
        let registry = Interests::default();
        let readers = Readers::default();
        let peer = CancellationToken::new();
        let arm = || {
            registry
                .arm_reader(&readers, "one", "op", Weak::new().into(), &peer)
                .unwrap()
        };
        let change = notice("one", "op", "completed");
        let mut lone = arm();
        let stale = Target(Arc::downgrade(&lone.entry));
        lone.observed(true);
        drop(lone);
        assert!(registry.targets(&change).is_none());
        let mut pending = arm();
        stale.lost();
        assert!(!peer.is_cancelled());
        registry.retain(change);
        let mut done = arm();
        done.observed(true);
        drop(done);
        pending.observed(false);
        drop(pending);
        assert_eq!(registry.take().len(), 1);
    }

    #[tokio::test]
    async fn a_busy_connection_owes_one_newest_notice_for_each_operation() {
        let registry = Interests::default();
        let readers = Readers::default();
        let peer = CancellationToken::new();
        let arm = |operation: &str| {
            let mut read = registry
                .arm_reader(&readers, "one", operation, Weak::new().into(), &peer)
                .unwrap();
            read.observed(false);
            read
        };
        let read = arm("op");
        let target = Target(Arc::downgrade(&read.entry));
        let change = |state: &str| Arc::new(notice("one", "op", state));
        assert!(read.entry.offer(&change("preparing")));
        let (room, first, _) = target.next().await.unwrap();
        assert_eq!(first.state, "preparing");
        // While that one waits for the connection, later changes start no
        // second task and only the newest of them is kept.
        for state in ["ready", "completed", "ready"] {
            assert!(!read.entry.offer(&change(state)));
        }
        // Other operations fill the rest of the connection's share.
        let names: Vec<_> = (0..MAX_QUEUED).map(|n| n.to_string()).collect();
        let others: Vec<_> = names.iter().map(|name| arm(name)).collect();
        let mut rooms = Vec::new();
        for other in &others[1..] {
            assert!(other.entry.offer(&change("completed")));
            let target = Target(Arc::downgrade(&other.entry));
            rooms.push(target.next().await.unwrap());
        }
        assert!(others[0].entry.offer(&change("completed")));
        let last = Target(Arc::downgrade(&others[0].entry));
        let mut waiting = Box::pin(last.next());
        let short = std::time::Duration::from_millis(20);
        assert!(tokio::time::timeout(short, &mut waiting).await.is_err());
        drop(room);
        assert!(waiting.await.is_some());
        rooms.clear();
        assert_eq!(target.next().await.unwrap().1.state, "completed");
        assert!(target.next().await.is_none());
        // Nothing is owed any more, so the next change starts a new task.
        assert!(read.entry.offer(&change("completed")));
        assert!(!peer.is_cancelled());
    }

    #[tokio::test]
    async fn overflow_during_read_latches_same_revision_and_isolates_peers() {
        let registry = Interests::default();
        let a = Readers::default();
        let b = Readers::default();
        let one = CancellationToken::new();
        let two = CancellationToken::new();
        let arm = |owner, token, reader| {
            registry
                .arm_reader(reader, owner, "op", Weak::new().into(), token)
                .unwrap()
        };
        let mut first = arm("one", &one, &a);
        let mut other = arm("two", &two, &b);
        registry.retain(notice("one", "op", "preparing"));
        registry.retain(notice("one", "op", "completed"));
        registry.retain(notice("one", "op", "preparing"));
        first.observed(false);
        other.observed(false);
        drop((first, other));
        registry.overflow().await;
        let batch = registry.take();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].state, "completed");
        assert!(registry.take().is_empty());
        registry.lost(&batch[0]);
        assert!(one.is_cancelled());
        assert!(!two.is_cancelled());
        let mut done = arm("two", &two, &b);
        done.observed(true);
        drop(done);
        let terminal = notice("two", "op", "completed");
        assert!(registry.targets(&terminal).is_some());
        registry.lost(&terminal);
        assert!(two.is_cancelled());
    }
}
