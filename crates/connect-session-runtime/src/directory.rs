//! Sharded directory of live Sessions.
//!
//! A shard-local hash index maps (tenant, Session ID) to a generational slot.
//! Each turn takes one shard lock for one bounded synchronous step and never
//! waits on I/O while holding it. A per-shard deadline queue replaces any
//! per-Session timer or task.
use crate::ids::{OriginalId, SessionId, TenantId};
use crate::moves::TimerKind;
use crate::session::{Effect, Session};
use crate::slab::Slab;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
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

type Due = Reverse<(u64, u32, u32, TimerKind, OriginalId)>;

#[derive(Default)]
struct Shard {
    index: HashMap<SessionKey, (u32, u32)>,
    keys: HashMap<u32, SessionKey>,
    slab: Slab<Session>,
    deadlines: BinaryHeap<Due>,
}

pub struct Runtime {
    model: crate::RuntimeModel,
    shards: Box<[Mutex<Shard>]>,
    hasher: RandomState,
    receipt_capacity: usize,
    turns: AtomicU64,
    lookups: AtomicU64,
    fired: AtomicU64,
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
        }
    }

    fn shard_of(&self, key: &SessionKey) -> u32 {
        (self.hasher.hash_one(key) % self.shards.len() as u64) as u32
    }

    fn lock(&self, shard: u32) -> Result<std::sync::MutexGuard<'_, Shard>, RuntimeError> {
        self.shards[shard as usize]
            .lock()
            .map_err(|_| RuntimeError::Poisoned)
    }

    /// Create the live owner of a Session.
    pub fn open(&self, key: SessionKey) -> Result<SlotRef, RuntimeError> {
        let shard = self.shard_of(&key);
        let mut s = self.lock(shard)?;
        if s.index.contains_key(&key) {
            return Err(RuntimeError::AlreadyOpen);
        }
        let (index, generation) = s
            .slab
            .insert(Session::with_model(self.model, self.receipt_capacity));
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
        let s = self.lock(shard)?;
        let (index, generation) = *s.index.get(key).ok_or(RuntimeError::UnknownSession)?;
        Ok(SlotRef {
            shard,
            index,
            generation,
        })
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

    /// Return true only when this shard must wake earlier than before.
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
        if due.is_empty() {
            return Ok((out, false));
        }
        let previous = s.deadlines.peek().map(|Reverse((at, ..))| *at);
        for (original, at, timer) in due {
            s.deadlines
                .push(Reverse((at, slot.index, slot.generation, timer, original)));
        }
        let earlier = s.deadlines.peek().map(|Reverse((at, ..))| *at) != previous;
        Ok((out, earlier))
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

    /// End and remove a Session. Its handle becomes stale immediately.
    pub fn close(&self, slot: SlotRef) -> Result<Vec<Effect>, RuntimeError> {
        let mut s = self.lock(slot.shard)?;
        let mut session = s
            .slab
            .remove(slot.index, slot.generation)
            .ok_or(RuntimeError::Stale)?;
        if let Some(key) = s.keys.remove(&slot.index) {
            s.index.remove(&key);
        }
        let effects = session.end();
        session.publish_routes();
        Ok(effects)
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
        while let Some(Reverse((at, ..))) = s.deadlines.peek() {
            if *at > now {
                break;
            }
            let Reverse((_, index, generation, timer, original)) =
                s.deadlines.pop().expect("peeked");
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
            for (o, at, timer) in due {
                s.deadlines.push(Reverse((at, index, generation, timer, o)));
            }
            if !effects.is_empty() {
                fired.push((slot, effects));
            }
        }
        Ok(s.deadlines.peek().map(|Reverse((at, ..))| *at))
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
