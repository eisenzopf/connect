//! Sharded directory of live Sessions.
//!
//! A shard-local hash index maps (tenant, Session ID) to a generational slot.
//! Each turn takes one shard lock for one bounded synchronous step and never
//! waits on I/O while holding it. A per-shard deadline queue replaces any
//! per-Session timer or task.
mod membership;
use crate::ids::{OriginalId, SessionId, TenantId};
use crate::moves::TimerKind;
use crate::session::{DeadlineChange, Effect, Session};
use crate::slab::Slab;
pub use membership::WithdrawalStamp;
use std::collections::{BTreeSet, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionKey {
    pub tenant: TenantId,
    pub session: SessionId,
}

/// Compact internal handle. A stale handle (closed and reused slot) is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SlotRef {
    shard: u32,
    index: u32,
    generation: u32,
}

impl SlotRef {
    /// Stable index of the deadline queue for this slot.
    pub fn shard(self) -> usize {
        self.shard as usize
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeError {
    AlreadyOpen,
    UnknownSession,
    /// The slot was closed (and possibly reused) since the handle was issued.
    Stale,
    /// A turn panicked earlier and the shard is unusable.
    Poisoned,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RuntimeStats {
    pub resident: u64,
    pub turns: u64,
    pub directory_lookups: u64,
    pub deadlines_fired: u64,
}

/// Bounded position for a single pass after coalesced notifications
/// overflowed. The index may be sparse. A page is always one shard and
/// at most 64 slab positions. The caller must verify each candidate.
#[derive(Default, Clone, Copy, Debug)]
pub struct ResidentCursor {
    shard: u32,
    offset: usize,
}

type Due = (u64, u32, u32, TimerKind, OriginalId);

#[derive(Default)]
struct Deadlines(BTreeSet<Due>);

impl Deadlines {
    fn next(&self) -> Option<u64> {
        self.0.first().map(|due| due.0)
    }

    fn apply(&mut self, slot: SlotRef, changes: Vec<DeadlineChange>) -> bool {
        if changes.is_empty() {
            return false;
        }
        let previous = self.next();
        for change in changes {
            match change {
                DeadlineChange::Arm(id, at, kind) => {
                    self.0.insert((at, slot.index, slot.generation, kind, id));
                }
                DeadlineChange::Disarm(id, at, kind) => {
                    self.0.remove(&(at, slot.index, slot.generation, kind, id));
                }
            }
        }
        self.next() != previous
    }
}

#[derive(Default)]
struct Shard {
    index: HashMap<SessionKey, (u32, u32)>,
    keys: HashMap<u32, SessionKey>,
    slab: Slab<Session>,
    deadlines: Deadlines,
}

/// Test fault applied by [`Runtime::on_resolve_for_test`] before a lookup.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolveFault {
    /// Look the key up unchanged.
    Keep,
    /// Remove the live slot without ending its Session, so the key is
    /// missing. [`Runtime::restore_evicted_for_test`] can bring it back.
    Evict,
    /// Move the same Session object to a new slot generation.
    Rematerialize,
}

#[cfg(any(test, feature = "test-support"))]
type ResolveHook = Box<dyn FnMut(&SessionKey) -> ResolveFault + Send>;

#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
struct TestFaults {
    resolve: Mutex<Option<ResolveHook>>,
    evicted: Mutex<HashMap<SessionKey, Session>>,
}

pub struct Runtime {
    model: crate::RuntimeModel,
    shards: Box<[Mutex<Shard>]>,
    hasher: RandomState,
    receipt_capacity: usize,
    turns: AtomicU64,
    lookups: AtomicU64,
    fired: AtomicU64,
    #[cfg(any(test, feature = "test-support"))]
    faults: TestFaults,
}

impl Runtime {
    pub fn new(shards: usize, receipt_capacity: usize) -> Self {
        Self::with_model(crate::RuntimeModel::compiled(), shards, receipt_capacity)
    }

    /// Open the runtime after validating the model shipped with the server.
    pub fn with_model(model: crate::RuntimeModel, shards: usize, receipt_capacity: usize) -> Self {
        let shards = shards.clamp(1, 4096);
        Self {
            model,
            shards: (0..shards).map(|_| Mutex::new(Shard::default())).collect(),
            hasher: RandomState::new(),
            receipt_capacity,
            turns: AtomicU64::new(0),
            lookups: AtomicU64::new(0),
            fired: AtomicU64::new(0),
            #[cfg(any(test, feature = "test-support"))]
            faults: TestFaults::default(),
        }
    }

    /// Test-only: consult `hook` at the start of every [`Runtime::resolve`].
    /// It runs before the shard lock is taken and must not call back into
    /// this runtime. Production builds have no such hook.
    #[cfg(any(test, feature = "test-support"))]
    pub fn on_resolve_for_test(
        &self,
        hook: impl FnMut(&SessionKey) -> ResolveFault + Send + 'static,
    ) {
        *self
            .faults
            .resolve
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(Box::new(hook));
    }

    /// Test-only: reinstall a Session that [`ResolveFault::Evict`] removed,
    /// in a new slot generation, with its state unchanged.
    #[cfg(any(test, feature = "test-support"))]
    pub fn restore_evicted_for_test(&self, key: &SessionKey) -> Result<SlotRef, RuntimeError> {
        let session = self
            .faults
            .evicted
            .lock()
            .map_err(|_| RuntimeError::Poisoned)?
            .remove(key)
            .ok_or(RuntimeError::UnknownSession)?;
        self.install(key.clone(), session)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn resolve_fault(&self, key: &SessionKey, shard: u32) -> Result<(), RuntimeError> {
        let fault = match self
            .faults
            .resolve
            .lock()
            .map_err(|_| RuntimeError::Poisoned)?
            .as_mut()
        {
            Some(hook) => hook(key),
            None => return Ok(()),
        };
        if fault == ResolveFault::Keep {
            return Ok(());
        }
        let mut s = self.lock(shard)?;
        let Some((index, generation)) = s.index.remove(key) else {
            return Ok(());
        };
        s.keys.remove(&index);
        let session = s
            .slab
            .remove(index, generation)
            .ok_or(RuntimeError::Stale)?;
        if fault == ResolveFault::Evict {
            self.faults
                .evicted
                .lock()
                .map_err(|_| RuntimeError::Poisoned)?
                .insert(key.clone(), session);
            return Ok(());
        }
        let (index, generation) = s.slab.insert(session);
        s.index.insert(key.clone(), (index, generation));
        s.keys.insert(index, key.clone());
        Ok(())
    }

    fn shard_of(&self, key: &SessionKey) -> u32 {
        (self.hasher.hash_one(key) % self.shards.len() as u64) as u32
    }

    fn lock(&self, shard: u32) -> Result<std::sync::MutexGuard<'_, Shard>, RuntimeError> {
        self.shards
            .get(shard as usize)
            .ok_or(RuntimeError::Stale)?
            .lock()
            .map_err(|_| RuntimeError::Poisoned)
    }

    pub fn recovery_page(
        &self,
        mut cursor: ResidentCursor,
    ) -> Result<(Vec<SessionKey>, Option<ResidentCursor>), RuntimeError> {
        if cursor.shard as usize >= self.shards.len() {
            return Ok((Vec::new(), None));
        }
        let state = self.lock(cursor.shard)?;
        let end = cursor.offset.saturating_add(64).min(state.slab.extent());
        let page = (cursor.offset..end)
            .filter_map(|index| state.keys.get(&(index as u32)).cloned())
            .collect();
        if end == state.slab.extent() || state.keys.is_empty() {
            cursor.shard += 1;
            cursor.offset = 0;
        } else {
            cursor.offset = end;
        }
        Ok((
            page,
            ((cursor.shard as usize) < self.shards.len()).then_some(cursor),
        ))
    }

    /// Create the live owner of a Session.
    pub fn open(&self, key: SessionKey) -> Result<SlotRef, RuntimeError> {
        self.install(key, Session::with_model(self.model, self.receipt_capacity))
    }

    fn install(&self, key: SessionKey, session: Session) -> Result<SlotRef, RuntimeError> {
        let shard = self.shard_of(&key);
        let mut s = self.lock(shard)?;
        if s.index.contains_key(&key) {
            return Err(RuntimeError::AlreadyOpen);
        }
        let (index, generation) = s.slab.insert(session);
        s.index.insert(key.clone(), (index, generation));
        s.keys.insert(index, key);
        Ok(SlotRef {
            shard,
            index,
            generation,
        })
    }

    /// Resolve a public key to its slot: one keyed lookup.
    pub fn resolve(&self, key: &SessionKey) -> Result<SlotRef, RuntimeError> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let shard = self.shard_of(key);
        #[cfg(any(test, feature = "test-support"))]
        self.resolve_fault(key, shard)?;
        let s = self.lock(shard)?;
        let (index, generation) = *s.index.get(key).ok_or(RuntimeError::UnknownSession)?;
        Ok(SlotRef {
            shard,
            index,
            generation,
        })
    }

    /// The Session behind a handle that is still current.
    pub fn key(&self, slot: SlotRef) -> Result<SessionKey, RuntimeError> {
        let s = self.lock(slot.shard)?;
        let current = s.slab.get(slot.index, slot.generation);
        let key = current.and_then(|_| s.keys.get(&slot.index));
        key.cloned().ok_or(RuntimeError::Stale)
    }

    /// Run one bounded synchronous turn on a Session. Any `Effect::Schedule`
    /// the turn returns is queued before the lock is released.
    pub fn turn<T>(
        &self,
        slot: SlotRef,
        now: u64,
        f: impl FnOnce(&mut Session) -> T,
    ) -> Result<T, RuntimeError> {
        self.turn_with_deadline(slot, now, f)
            .map(|(value, _)| value)
    }

    /// Return true when the shard's earliest deadline changed or was removed.
    /// Derive this from the actual queue, even if the caller consumes effects.
    pub fn turn_with_deadline<T>(
        &self,
        slot: SlotRef,
        now: u64,
        f: impl FnOnce(&mut Session) -> T,
    ) -> Result<(T, bool), RuntimeError> {
        let mut guard = self.lock(slot.shard)?;
        let s = &mut *guard;
        let session = s
            .slab
            .get_mut(slot.index, slot.generation)
            .ok_or(RuntimeError::Stale)?;
        self.turns.fetch_add(1, Ordering::Relaxed);
        // The turn's tick, before anything runs: lease deadlines at every
        // install site are checked against it.
        session.at(now);
        let out = f(session);
        session.publish_routes();
        let due = session.take_scheduled();
        Ok((out, s.deadlines.apply(slot, due)))
    }

    /// Read-only turn (status, inspection).
    pub fn read<T>(&self, slot: SlotRef, f: impl FnOnce(&Session) -> T) -> Result<T, RuntimeError> {
        let s = self.lock(slot.shard)?;
        let session = s
            .slab
            .get(slot.index, slot.generation)
            .ok_or(RuntimeError::Stale)?;
        Ok(f(session))
    }

    /// A final write guard must not wait behind another Session turn.
    /// Only a live receipt on this exact slot can witness the check.
    /// The predicate runs under the shard lock and must not block.
    /// `None` when a lock was in use, so nothing was learned.
    pub fn try_check_receipt(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        check: impl FnOnce(&crate::ReceiptState) -> Option<bool>,
    ) -> Option<bool> {
        let Some(shard) = self.shards.get(slot.shard()) else {
            return Some(false);
        };
        let shard = match shard.try_lock() {
            Ok(shard) => shard,
            Err(std::sync::TryLockError::WouldBlock) => return None,
            Err(std::sync::TryLockError::Poisoned(_)) => return Some(false),
        };
        let session = shard.slab.get(slot.index, slot.generation);
        match session.and_then(|session| session.receipt(original)) {
            Some(receipt) => check(&receipt.state),
            None => Some(false),
        }
    }

    /// End and remove a Session. Its handle becomes stale immediately.
    pub fn close(&self, slot: SlotRef) -> Result<Vec<Effect>, RuntimeError> {
        self.close_with_deadline(slot).map(|(effects, _)| effects)
    }

    /// Remove this incarnation's pending deadlines before its slot is reused.
    pub fn close_with_deadline(&self, slot: SlotRef) -> Result<(Vec<Effect>, bool), RuntimeError> {
        let mut s = self.lock(slot.shard)?;
        if s.slab
            .get(slot.index, slot.generation)
            .is_some_and(|session| {
                session.interrupted_end
                    || session.terminal_commit.is_some()
                    || session.closing_epochs.is_some()
                    || session
                        .roster
                        .as_ref()
                        .is_some_and(|owner| owner.holds_slot())
            })
        {
            return Err(RuntimeError::Stale);
        }
        let mut session = s
            .slab
            .remove(slot.index, slot.generation)
            .ok_or(RuntimeError::Stale)?;
        if let Some(key) = s.keys.remove(&slot.index) {
            s.index.remove(&key);
        }
        let effects = session.end();
        session.publish_routes();
        Ok((effects, s.deadlines.apply(slot, session.take_scheduled())))
    }

    /// Fire every deadline due at `now`, one bounded turn each. Entries for
    /// closed Sessions or already-finished moves are dropped without work.
    pub fn fire_due(&self, now: u64) -> Result<Vec<(SlotRef, Vec<Effect>)>, RuntimeError> {
        let mut fired = Vec::new();
        for shard in 0..self.shard_count() {
            self.fire_shard_due(shard, now, &mut fired)?;
        }
        Ok(fired)
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Drain only this queue and return its next deadline under the same
    /// lock. An earlier admission after unlock requests a fresh wake.
    pub fn fire_shard_due(
        &self,
        shard: usize,
        now: u64,
        fired: &mut Vec<(SlotRef, Vec<Effect>)>,
    ) -> Result<Option<u64>, RuntimeError> {
        let mut guard = self
            .shards
            .get(shard)
            .ok_or(RuntimeError::Stale)?
            .lock()
            .map_err(|_| RuntimeError::Poisoned)?;
        let shard = shard as u32;
        let s = &mut *guard;
        while let Some(at) = s.deadlines.next() {
            if at > now {
                break;
            }
            let (_, index, generation, timer, original) =
                s.deadlines.0.pop_first().expect("peeked");
            let Some(session) = s.slab.get_mut(index, generation) else {
                continue;
            };
            let effects = session.expire(&original, timer, now);
            session.publish_routes();
            let due = session.take_scheduled();
            self.fired.fetch_add(1, Ordering::Relaxed);
            let slot = SlotRef {
                shard,
                index,
                generation,
            };
            s.deadlines.apply(slot, due);
            if !effects.is_empty() {
                fired.push((slot, effects));
            }
        }
        Ok(s.deadlines.next())
    }

    pub fn stats(&self) -> RuntimeStats {
        let resident = self
            .shards
            .iter()
            .map(|s| s.lock().map(|s| s.slab.len() as u64).unwrap_or(0))
            .sum();
        RuntimeStats {
            resident,
            turns: self.turns.load(Ordering::Relaxed),
            directory_lookups: self.lookups.load(Ordering::Relaxed),
            deadlines_fired: self.fired.load(Ordering::Relaxed),
        }
    }
}
