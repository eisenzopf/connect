//! Scoped service control turns for authenticated, resolved resource footprints.
//! The Store owns durable operation identity. This registry holds only active
//! local turns and their original worker tickets. No packet visits the registry.

mod capacity;
pub mod effects;
use capacity::{Budget, Pool, Tenant};
#[cfg(test)]
mod effect_capacity_tests;
#[cfg(test)]
mod scope_tests;
#[cfg(test)]
mod tests;
mod witnesses;

use connect_orchestration::{
    production_model, Decision, Effect, EventId, Outcome, State, Value, Values,
};
use effects::{EffectCompletion, EffectExecutor, EffectOutcome, EffectTicket, OriginalEffect};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    hash::{BuildHasher, RandomState},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex as SyncMutex,
    },
};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

const SHARDS: usize = 32;
const MAX_ID_BYTES: usize = 256;
const MAX_COMMAND_BYTES: usize = 65536;
const MAX_EFFECTS_PER_RECORD: usize = 128;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OwnerError {
    #[error("control or worker capacity is fully reserved")]
    Capacity,
    #[error("invalid original identity or unresolved resource footprint")]
    InvalidScope,
    #[error("this original operation already has an active owner")]
    Duplicate,
    #[error("another original operation owns a conflicting resource")]
    Conflict,
    #[error("operation or effect no longer belongs to this incarnation")]
    Stale,
    #[error("control admission is draining")]
    ShuttingDown,
    #[error("original admission deadline elapsed")]
    Expired,
    #[error("declared effect bindings differ from the reducer decision")]
    EffectBindings,
    #[error("the transition requires a matching worker outcome")]
    WitnessRequired,
    #[error("unsettled or uncertain effects still belong to this operation")]
    Pending,
    #[error(transparent)]
    Reduce(#[from] connect_orchestration::ReduceError),
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_ID_BYTES
}

/// Bound an already normalized command before it enters a turn. Wire ingress
/// applies its own transport envelope limit before decoding these typed values.
fn bounded_values(args: &Values, facts: &Values) -> bool {
    let mut bytes = 0usize;
    for (name, value) in args.iter().chain(facts) {
        bytes = bytes.saturating_add(name.len()).saturating_add(1);
        match value {
            Value::Bool(_) => bytes = bytes.saturating_add(1),
            Value::U64(_) => bytes = bytes.saturating_add(8),
            Value::Token(token) => bytes = bytes.saturating_add(token.len()),
            Value::TokenSet(tokens) => {
                if tokens.len() > 16 {
                    return false;
                }
                for token in tokens {
                    bytes = bytes.saturating_add(token.len()).saturating_add(1);
                }
            }
        }
        if bytes > MAX_COMMAND_BYTES {
            return false;
        }
    }
    true
}

/// Concrete resource identities are resolved on the authenticated Service path.
/// Distinct bindings of one region coexist, readers share a binding, writers
/// exclude every other holder of that same region and resource.
#[derive(Clone, Debug, Default)]
pub struct Footprint {
    bindings: BTreeMap<&'static str, (String, bool)>,
    ambiguous: bool,
}

impl Footprint {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn read(self, region: &'static str, resource: &str) -> Self {
        self.bind(region, resource, false)
    }
    pub fn write(self, region: &'static str, resource: &str) -> Self {
        self.bind(region, resource, true)
    }
    fn bind(mut self, region: &'static str, resource: &str, write: bool) -> Self {
        if let Some((previous, was_write)) = self.bindings.get_mut(region) {
            self.ambiguous |= previous != resource;
            *was_write |= write;
        } else {
            self.bindings.insert(region, (resource.to_owned(), write));
        }
        self
    }
    fn valid(&self, state: &State) -> bool {
        !self.ambiguous
            && !self.bindings.is_empty()
            && self
                .bindings
                .iter()
                .all(|(name, (id, _))| valid_id(id) && state.get(name).is_some())
    }
    fn conflicts(&self, other: &Self) -> bool {
        self.bindings.iter().any(|(region, (resource, write))| {
            other
                .bindings
                .get(region)
                .is_some_and(|(other_resource, other_write)| {
                    resource == other_resource && (*write || *other_write)
                })
        })
    }
    fn permits(&self, event: EventId) -> bool {
        production_model()
            .event_regions(event)
            .into_iter()
            .all(|(region, write)| {
                self.bindings
                    .get(region)
                    .is_some_and(|(_, held_write)| !write || *held_write)
            })
    }
}

#[derive(Debug, Eq, Hash, PartialEq)]
enum ControlScope {
    Conversation(String),
    Session {
        session: String,
        incarnation: String,
    },
}

type OwnerTable = SyncMutex<HashMap<(String, ControlScope), Arc<ConversationOwner>>>;
#[derive(Debug)]
pub struct ControlOwners {
    shards: Arc<Vec<OwnerTable>>,
    hash: RandomState,
    pool: Arc<Pool>,
    drain: tokio_util::sync::CancellationToken,
    per_conversation: usize,
    effects: EffectExecutor,
}
impl Default for ControlOwners {
    fn default() -> Self {
        Self::with_pool(
            Pool::production(),
            capacity::MAILBOX,
            EffectExecutor::new(256, 6, 32),
        )
    }
}
impl ControlOwners {
    #[cfg(test)]
    fn new(max_conversations: usize, per_conversation: usize, effects: EffectExecutor) -> Self {
        Self::with_pool(
            Arc::new(Pool::new(max_conversations)),
            per_conversation,
            effects,
        )
    }
    #[cfg(test)]
    fn isolated() -> Self {
        Self::new(
            capacity::PROCESS_OWNERS,
            capacity::MAILBOX,
            EffectExecutor::new(256, 6, 32),
        )
    }
    fn with_pool(pool: Arc<Pool>, per_conversation: usize, effects: EffectExecutor) -> Self {
        let shards = Arc::new(
            (0..SHARDS)
                .map(|_| SyncMutex::new(HashMap::new()))
                .collect(),
        );
        pool.register(&shards);
        Self {
            shards,
            hash: RandomState::new(),
            pool,
            drain: tokio_util::sync::CancellationToken::new(),
            per_conversation,
            effects,
        }
    }
    pub fn begin_shutdown(&self) {
        self.drain.cancel();
        self.effects.begin_shutdown();
    }

    pub async fn drain_effects_until(&self, deadline: Instant) -> bool {
        self.effects.drain_until(deadline).await && self.effects.retire_native_receipts()
    }

    pub fn conversation(
        &self,
        tenant_id: &str,
        id: &str,
    ) -> Result<Arc<ConversationOwner>, OwnerError> {
        if !valid_id(tenant_id) || !valid_id(id) {
            return Err(OwnerError::InvalidScope);
        }
        self.scoped_owner(tenant_id, id, ControlScope::Conversation(id.to_owned()))
    }

    fn scoped_owner(
        &self,
        tenant_id: &str,
        conversation_id: &str,
        scope: ControlScope,
    ) -> Result<Arc<ConversationOwner>, OwnerError> {
        let key = (tenant_id.to_owned(), scope);
        let shard = &self.shards[self.hash.hash_one(&key) as usize % SHARDS];
        let tenant = self.pool.tenant(tenant_id);
        for attempt in 0..2 {
            {
                let mut owners = shard.lock().expect("owner registry poisoned");
                if let Some(owner) = owners.get(&key) {
                    if owner.conversation_id != conversation_id {
                        return Err(OwnerError::Stale);
                    }
                    return Ok(owner.clone());
                }
                if self.drain.is_cancelled() {
                    return Err(OwnerError::ShuttingDown);
                }
                if let (Ok(process_slot), Ok(tenant_slot)) = (
                    self.pool.owners.clone().try_acquire_owned(),
                    tenant.owners.clone().try_acquire_owned(),
                ) {
                    let owner = Arc::new(ConversationOwner::new(
                        conversation_id.to_owned(),
                        self.per_conversation,
                        self.effects.clone(),
                        [process_slot, tenant_slot],
                        self.pool.clone(),
                        tenant,
                        self.drain.clone(),
                    ));
                    owners.insert(key, owner.clone());
                    return Ok(owner);
                }
            }
            if attempt == 0 {
                self.pool.reclaim_idle();
            }
        }
        Err(OwnerError::Capacity)
    }
    pub(crate) fn uncertain_handoff(
        &self,
        record: &str,
    ) -> Option<(
        effects::HandoffReceipt,
        Arc<connect_store::NativeHandoffAttempt>,
    )> {
        self.effects.uncertain_handoff(record)
    }

    pub fn try_reserve_handoff(
        &self,
        tenant: &str,
        conversation: &str,
        record_id: &str,
    ) -> Result<effects::HandoffPermit, OwnerError> {
        if !valid_id(record_id) {
            return Err(OwnerError::InvalidScope);
        }
        let owner = self.conversation(tenant, conversation)?;
        owner.handoff_permit(record_id)
    }

    /// Reserve the shared outbox limits before a negotiated physical publication can commit.
    pub(crate) fn publication_notice_slots(
        &self,
        tenant: &str,
        conversation: &str,
    ) -> Result<impl Send + Sync + 'static, OwnerError> {
        let owner = self.conversation(tenant, conversation)?;
        let slots = [
            owner.pool.budget.notice()?,
            owner.tenant.budget.notice()?,
            owner.budget.notice()?,
        ];
        Ok((slots, owner))
    }

    /// A live Session incarnation has its own decision and effect budget. Tenant
    /// and process limits remain shared with the Conversation control owners.
    pub(crate) fn try_reserve_session_handoff(
        &self,
        tenant: &str,
        conversation: &str,
        session: &str,
        incarnation: &str,
        record: &str,
    ) -> Result<effects::HandoffPermit, OwnerError> {
        if ![tenant, conversation, session, incarnation, record]
            .into_iter()
            .all(valid_id)
        {
            return Err(OwnerError::InvalidScope);
        }
        let owner = self.scoped_owner(
            tenant,
            conversation,
            ControlScope::Session {
                session: session.to_owned(),
                incarnation: incarnation.to_owned(),
            },
        )?;
        let mut notice = Vec::with_capacity(3);
        for budget in [&owner.pool.budget, &owner.tenant.budget, &owner.budget] {
            notice.push(budget.notice()?);
        }
        owner
            .effect(Effect::CoreCompareAndPublishOriginal, false)?
            .with_scope_permits(notice)
            .into_handoff(record)
            .ok_or(OwnerError::EffectBindings)
    }
}

#[derive(Debug)]
pub struct ConversationOwner {
    conversation_id: String,
    slots: Arc<[OwnedSemaphorePermit; 2]>,
    drain: tokio_util::sync::CancellationToken,
    pool: Arc<Pool>,
    tenant: Arc<Tenant>,
    budget: Budget,
    limit: usize,
    active: AtomicUsize,
    ordinary_turns: Semaphore,
    priority_turns: Semaphore,
    snapshot_reads: Semaphore,
    effects: EffectExecutor,
    inner: Mutex<OwnerState>,
}
#[derive(Debug, Default)]
struct OwnerState {
    next: u64,
    records: HashMap<String, Record>,
    regions: HashMap<(&'static str, String), &'static str>,
    readers: HashMap<(&'static str, String), Vec<std::sync::Weak<AtomicBool>>>,
}
#[derive(Debug)]
struct Record {
    incarnation: u64,
    footprint: Footprint,
    state: State,
    deadline: Instant,
    issued: HashSet<String>,
    tickets: HashMap<OriginalEffect, EffectTicket>,
    _notice: Vec<OwnedSemaphorePermit>,
    started: bool,
    cut_settled: bool,
    publication_inputs: Option<witnesses::PublicationInputs>,
}

impl ConversationOwner {
    fn handoff_permit(&self, record: &str) -> Result<effects::HandoffPermit, OwnerError> {
        self.effect(Effect::CoreCompareAndPublishOriginal, false)?
            .into_handoff(record)
            .ok_or(OwnerError::EffectBindings)
    }

    fn new(
        conversation_id: String,
        limit: usize,
        effects: EffectExecutor,
        slots: [OwnedSemaphorePermit; 2],
        pool: Arc<Pool>,
        tenant: Arc<Tenant>,
        drain: tokio_util::sync::CancellationToken,
    ) -> Self {
        Self {
            conversation_id,
            slots: Arc::new(slots),
            drain,
            pool,
            tenant,
            budget: Budget::owner(),
            limit,
            active: AtomicUsize::new(0),
            ordinary_turns: Semaphore::new(limit),
            priority_turns: Semaphore::new(limit.max(1)),
            snapshot_reads: Semaphore::new(limit),
            effects,
            inner: Mutex::new(OwnerState::default()),
        }
    }
    fn effect(
        &self,
        effect: Effect,
        restrictive: bool,
    ) -> Result<effects::EffectPermit, OwnerError> {
        let mut held = Vec::with_capacity(9);
        for budget in [&self.pool.budget, &self.tenant.budget, &self.budget] {
            budget.effect(restrictive, &mut held)?;
        }
        if effect.owner() == "bulk" {
            held.push(self.pool.bulk_admission(restrictive)?);
        }
        let worker = if restrictive {
            self.effects.try_reserve_restrictive(effect)
        } else {
            self.effects.try_reserve(effect)
        };
        let permit = worker
            .map_err(|_| OwnerError::Capacity)?
            .with_scope_permits(held)
            .with_owner_slots(self.slots.clone());
        if effect.owner() == "bulk" {
            return Ok(permit.with_bulk_workers(
                self.pool.budget.bulk_workers(),
                self.tenant.budget.bulk_workers(),
            ));
        }
        Ok(permit)
    }
    /// The caller authenticates and reserves the original journal mutation
    /// before supplying its snapshot. A recovered attempt with prior effects
    /// requires reconciliation rather than a new worker on the same identity.
    pub async fn reserve_original<F, Fut>(
        self: &Arc<Self>,
        record_id: &str,
        footprint: Footprint,
        deadline: Instant,
        read: F,
    ) -> Result<ControlOperation, OwnerError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<
            Output = Result<(connect_protocol::transitions::OperationRecord, State), OwnerError>,
        >,
    {
        self.reserve_resolved(record_id, footprint, deadline, || async {
            let (receipt, snapshot) = read().await?;
            if receipt.record_id != record_id
                || receipt.conversation_id.as_deref() != Some(self.conversation_id.as_str())
            {
                return Err(OwnerError::Stale);
            }
            if receipt.state != connect_protocol::transitions::OperationState::Accepted
                || !receipt.effects.is_empty()
            {
                return Err(OwnerError::Pending);
            }
            Ok(snapshot)
        })
        .await
    }

    /// Register interest in precisely the affected keys before asking the
    /// journal for current state. Concurrent changes invalidate only matching
    /// snapshots. A slow read consumes no control turn or normal mailbox slot.
    async fn reserve_resolved<F, Fut>(
        self: &Arc<Self>,
        record_id: &str,
        footprint: Footprint,
        deadline: Instant,
        read: F,
    ) -> Result<ControlOperation, OwnerError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<State, OwnerError>>,
    {
        if self.drain.is_cancelled() {
            return Err(OwnerError::ShuttingDown);
        }
        if !valid_id(record_id) || !footprint.valid(&production_model().initial_state()) {
            return Err(OwnerError::InvalidScope);
        }
        let _read = self
            .snapshot_reads
            .try_acquire()
            .map_err(|_| OwnerError::Capacity)?;
        let invalid = Arc::new(AtomicBool::new(false));
        {
            let _turn = self
                .ordinary_turns
                .try_acquire()
                .map_err(|_| OwnerError::Capacity)?;
            let mut owner = self.inner.lock().await;
            if owner.records.contains_key(record_id) {
                return Err(OwnerError::Duplicate);
            }
            if Instant::now() >= deadline {
                return Err(OwnerError::Expired);
            }
            owner.readers.retain(|_, list| {
                list.retain(|entry| entry.strong_count() > 0);
                !list.is_empty()
            });
            for (&region, (id, _)) in &footprint.bindings {
                owner
                    .readers
                    .entry((region, id.clone()))
                    .or_default()
                    .push(Arc::downgrade(&invalid));
            }
        }
        let initial = tokio::select! {
            biased;
            ()=self.drain.cancelled()=>return Err(OwnerError::ShuttingDown),
            value=tokio::time::timeout_at(deadline,read())=>value.map_err(|_|OwnerError::Expired)??,
        };
        self.install(record_id, footprint, initial, deadline, &invalid)
            .await
    }

    #[cfg(test)]
    pub async fn reserve(
        self: &Arc<Self>,
        record_id: &str,
        footprint: Footprint,
        initial: State,
        deadline: Instant,
    ) -> Result<ControlOperation, OwnerError> {
        self.reserve_resolved(record_id, footprint, deadline, || async { Ok(initial) })
            .await
    }

    async fn install(
        self: &Arc<Self>,
        record_id: &str,
        footprint: Footprint,
        initial: State,
        deadline: Instant,
        invalid: &AtomicBool,
    ) -> Result<ControlOperation, OwnerError> {
        if !valid_id(record_id) || !footprint.valid(&initial) {
            return Err(OwnerError::InvalidScope);
        }
        let _slot = self
            .ordinary_turns
            .try_acquire()
            .map_err(|_| OwnerError::Capacity)?;
        let mut owner = self.inner.lock().await;
        if self.drain.is_cancelled() {
            return Err(OwnerError::ShuttingDown);
        }
        if invalid.load(Ordering::Acquire) {
            return Err(OwnerError::Stale);
        }
        if owner.records.contains_key(record_id) {
            return Err(OwnerError::Duplicate);
        }
        if Instant::now() >= deadline {
            return Err(OwnerError::Expired);
        }
        if owner.records.len() >= self.limit {
            return Err(OwnerError::Capacity);
        }
        if owner
            .records
            .values()
            .any(|other| footprint.conflicts(&other.footprint))
        {
            return Err(OwnerError::Conflict);
        }
        // Hydration of a binding already owned locally must agree with the last
        // accepted turn. A differently keyed original move can start with its own state.
        let mut fresh = 0;
        for (&region, (id, _)) in &footprint.bindings {
            if let Some(previous) = owner.regions.get(&(region, id.clone())) {
                if Some(*previous) != initial.get(region) {
                    return Err(OwnerError::Stale);
                }
            } else {
                fresh += 1;
            }
        }
        // Bound resource memory even for a Conversation with endless fresh operation IDs.
        // Terminal record-local bindings are removed at finish; persistent keys
        // are hydrated again after the owner's last reservation is released.
        if owner.regions.len() + fresh > self.limit.saturating_mul(17) {
            return Err(OwnerError::Capacity);
        }
        let mut notice = Vec::new();
        if footprint
            .bindings
            .get("Operation.notice")
            .is_some_and(|(_, write)| *write)
        {
            for budget in [&self.pool.budget, &self.tenant.budget, &self.budget] {
                notice.push(budget.notice()?);
            }
        }
        let incarnation = owner.next.checked_add(1).ok_or(OwnerError::Capacity)?;
        owner.next = incarnation;
        for (&region, (id, _)) in &footprint.bindings {
            owner.regions.insert(
                (region, id.clone()),
                initial.get(region).expect("validated region"),
            );
        }
        owner.records.insert(
            record_id.to_owned(),
            Record {
                incarnation,
                footprint,
                state: initial,
                deadline,
                issued: HashSet::new(),
                tickets: HashMap::new(),
                _notice: notice,
                started: false,
                cut_settled: false,
                publication_inputs: None,
            },
        );
        self.active.store(owner.records.len(), Ordering::Release);
        Ok(ControlOperation {
            owner: self.clone(),
            record_id: record_id.to_owned(),
            incarnation,
        })
    }

    /// Service must authorize recovery of the original Store record first.
    pub async fn recover(
        self: &Arc<Self>,
        record_id: &str,
    ) -> Result<ControlOperation, OwnerError> {
        let _slot = self
            .priority_turns
            .try_acquire()
            .map_err(|_| OwnerError::Capacity)?;
        let owner = self.inner.lock().await;
        let record = owner.records.get(record_id).ok_or(OwnerError::Stale)?;
        Ok(ControlOperation {
            owner: self.clone(),
            record_id: record_id.to_owned(),
            incarnation: record.incarnation,
        })
    }
}

#[derive(Debug, Clone)]
pub struct ControlOperation {
    owner: Arc<ConversationOwner>,
    record_id: String,
    incarnation: u64,
}

#[derive(Debug)]
pub struct ControlTurn {
    pub decision: Decision,
    pub tickets: Vec<EffectTicket>,
}

impl ControlOperation {
    fn record<'a>(&self, owner: &'a mut OwnerState) -> Result<&'a mut Record, OwnerError> {
        owner
            .records
            .get_mut(&self.record_id)
            .filter(|record| record.incarnation == self.incarnation)
            .ok_or(OwnerError::Stale)
    }

    pub async fn state(&self) -> Result<State, OwnerError> {
        let _turn = self
            .owner
            .ordinary_turns
            .try_acquire()
            .map_err(|_| OwnerError::Capacity)?;
        let mut owner = self.owner.inner.lock().await;
        Ok(self.record(&mut owner)?.state.clone())
    }

    pub async fn ticket(&self, original: &OriginalEffect) -> Result<EffectTicket, OwnerError> {
        let _turn = self
            .owner
            .priority_turns
            .try_acquire()
            .map_err(|_| OwnerError::Capacity)?;
        let mut owner = self.owner.inner.lock().await;
        self.record(&mut owner)?
            .tickets
            .get(original)
            .cloned()
            .ok_or(OwnerError::Stale)
    }

    async fn observed(&self, ticket: &EffectTicket) -> Result<EffectCompletion, OwnerError> {
        if !self.ticket(ticket.original()).await?.same_issue(ticket) {
            return Err(OwnerError::Stale);
        }
        // No turn, owner guard or mailbox reservation is held here.
        Ok(ticket.completion().await)
    }

    pub async fn turn<F, Fut>(
        &self,
        event: EventId,
        args: &Values,
        facts: &Values,
        planned: &[(Effect, OriginalEffect)],
        work: F,
    ) -> Result<ControlTurn, OwnerError>
    where
        F: Fn(Effect, OriginalEffect) -> Fut + Sync + Send + 'static,
        Fut: Future<Output = EffectOutcome> + Send + 'static,
    {
        self.advance(event, args, facts, planned, work, None).await
    }

    pub async fn turn_after<F, Fut>(
        &self,
        ticket: &EffectTicket,
        event: EventId,
        args: &Values,
        facts: &Values,
        planned: &[(Effect, OriginalEffect)],
        work: F,
    ) -> Result<ControlTurn, OwnerError>
    where
        F: Fn(Effect, OriginalEffect) -> Fut + Sync + Send + 'static,
        Fut: Future<Output = EffectOutcome> + Send + 'static,
    {
        let completion = self.observed(ticket).await?;
        self.advance(
            event,
            args,
            facts,
            planned,
            work,
            Some((ticket, &completion)),
        )
        .await
    }

    async fn advance<F, Fut>(
        &self,
        event: EventId,
        args: &Values,
        facts: &Values,
        planned: &[(Effect, OriginalEffect)],
        work: F,
        prior: Option<(&EffectTicket, &EffectCompletion)>,
    ) -> Result<ControlTurn, OwnerError>
    where
        F: Fn(Effect, OriginalEffect) -> Fut + Sync + Send + 'static,
        Fut: Future<Output = EffectOutcome> + Send + 'static,
    {
        if !bounded_values(args, facts) {
            return Err(OwnerError::InvalidScope);
        }
        let work = Arc::new(work);
        let recovering = prior.is_some()
            && matches!(
                event.id(),
                "physical-publication"
                    | "move.not-applied"
                    | "move.publish-unknown"
                    | "move.prepare-refused"
                    | "move.reserve-refused"
            );
        let restrictive =
            witnesses::restrictive(event) || (recovering && self.owner.drain.is_cancelled());
        if self.owner.drain.is_cancelled() && prior.is_none() && !restrictive {
            return Err(OwnerError::ShuttingDown);
        }
        let queue = if prior.is_some() || restrictive {
            &self.owner.priority_turns
        } else {
            &self.owner.ordinary_turns
        };
        let _slot = queue.try_acquire().map_err(|_| OwnerError::Capacity)?;
        let mut owner = self.owner.inner.lock().await;
        let record = self.record(&mut owner)?;
        if !record.footprint.permits(event) {
            return Err(OwnerError::InvalidScope);
        }
        if let Some((ticket, _)) = prior {
            if !record
                .tickets
                .get(ticket.original())
                .is_some_and(|current| current.same_issue(ticket))
            {
                return Err(OwnerError::Stale);
            }
        }
        witnesses::verify(event, prior.map(|(_, completion)| completion))?;
        if let Some(frozen) = &record.publication_inputs {
            frozen.check(args, facts)?;
        }
        let decision = production_model().decide_typed(&record.state, event, args, facts)?;
        if !matches!(decision.outcome, Outcome::Transition(_)) {
            return Ok(ControlTurn {
                decision,
                tickets: Vec::new(),
            });
        }
        if planned.len() != decision.effects.len()
            || !planned
                .iter()
                .zip(&decision.effects)
                .all(|((effect, original), expected)| {
                    effect == expected
                        && original.record_id() == self.record_id
                        && valid_id(original.effect_id())
                        && valid_id(original.attempt_id())
                })
        {
            return Err(OwnerError::EffectBindings);
        }
        if !planned.is_empty()
            && Instant::now() >= record.deadline
            && !restrictive
            && prior.is_none()
        {
            return Err(OwnerError::Expired);
        }
        if record.issued.len() + planned.len()
            > MAX_EFFECTS_PER_RECORD + if restrictive { 8 } else { 0 }
        {
            return Err(OwnerError::Capacity);
        }
        let mut originals = HashSet::new();
        let mut permits = Vec::with_capacity(planned.len());
        for (effect, original) in planned {
            if record.issued.contains(original.effect_id())
                || !originals.insert(original.effect_id())
            {
                return Err(OwnerError::Duplicate);
            }
            permits.push(self.owner.effect(*effect, restrictive)?);
        }
        // All capacities and identities have been reserved, or the old state
        // is intact. Worker submission is synchronous; work runs on the worker.
        if decision
            .effects
            .contains(&Effect::CoreCompareAndPublishOriginal)
        {
            // Freeze only inputs the compiled publication row just validated.
            record.publication_inputs = Some(witnesses::PublicationInputs::capture(facts)?);
        }
        record.state = decision.state.clone();
        record.started = true;
        if let Some((ticket, _)) = prior {
            record.tickets.remove(ticket.original());
        }
        let mut tickets = Vec::with_capacity(planned.len());
        for ((effect, original), permit) in planned.iter().zip(permits) {
            let work = work.clone();
            let effect = *effect;
            let effect_deadline = if restrictive || witnesses::recovery_effect(effect) {
                Instant::now() + std::time::Duration::from_secs(5)
            } else {
                record.deadline
            };
            let ticket = permit.dispatch(original.clone(), effect_deadline, move |id| {
                work(effect, id)
            });
            record.issued.insert(original.effect_id().to_owned());
            record.tickets.insert(original.clone(), ticket.clone());
            tickets.push(ticket);
        }
        let updates = record
            .footprint
            .bindings
            .iter()
            .filter(|(_, (_, write))| *write)
            .map(|(&region, (key, _))| {
                (
                    (region, key.clone()),
                    decision.state.get(region).expect("verified region"),
                )
            })
            .collect::<Vec<_>>();
        for (key, value) in updates {
            if let Some(readers) = owner.readers.remove(&key) {
                for reader in readers.into_iter().filter_map(|weak| weak.upgrade()) {
                    reader.store(true, Ordering::Release);
                }
            }
            owner.regions.insert(key, value);
        }
        Ok(ControlTurn { decision, tickets })
    }

    /// Consume an incidental, definitely resolved completion. Outcomes which
    /// drive the chart must enter through turn_after and remain recoverable.
    pub async fn settle(&self, ticket: &EffectTicket) -> Result<EffectCompletion, OwnerError> {
        let result = self.observed(ticket).await?;
        let _turn = self
            .owner
            .priority_turns
            .try_acquire()
            .map_err(|_| OwnerError::Capacity)?;
        if matches!(result.outcome, EffectOutcome::Unknown(_))
            || witnesses::drives_handoff(ticket.effect())
        {
            return Err(OwnerError::Pending);
        }
        let mut owner = self.owner.inner.lock().await;
        let record = self.record(&mut owner)?;
        if !record
            .tickets
            .get(ticket.original())
            .is_some_and(|current| current.same_issue(ticket))
        {
            return Err(OwnerError::Stale);
        }
        if ticket.effect().id() == "journal.settleOriginalCut" {
            if !matches!(result.outcome,EffectOutcome::Applied(ref witness) if !witness.is_empty())
            {
                return Err(OwnerError::Pending);
            }
            record.cut_settled = true;
        }
        record.tickets.remove(ticket.original());
        Ok(result)
    }

    /// Release the local footprint after the journal owner settles the operation.
    /// Dropping a client handle alone never releases pending work or a reservation.
    pub async fn finish_with_record(
        &self,
        receipt: &connect_protocol::transitions::OperationRecord,
    ) -> Result<(), OwnerError> {
        use connect_protocol::transitions::OperationState;
        if receipt.record_id != self.record_id
            || receipt.conversation_id.as_deref() != Some(self.owner.conversation_id.as_str())
        {
            return Err(OwnerError::Stale);
        }
        if !matches!(
            receipt.state,
            OperationState::Completed | OperationState::Cancelled | OperationState::Failed
        ) {
            return Err(OwnerError::Pending);
        }
        self.release().await
    }

    #[cfg(test)]
    pub async fn finish(&self) -> Result<(), OwnerError> {
        self.release().await
    }

    async fn release(&self) -> Result<(), OwnerError> {
        let _turn = self
            .owner
            .priority_turns
            .try_acquire()
            .map_err(|_| OwnerError::Capacity)?;
        let mut owner = self.owner.inner.lock().await;
        let record = self.record(&mut owner)?;
        let unfinished_move = record.started
            && record
                .footprint
                .bindings
                .contains_key("Connection.selection")
            && !matches!(
                record.state.get("Connection.selection"),
                Some("incumbent") | Some("successor")
            );
        let missing_settlement = record.started
            && record.state.get("Connection.selection") == Some("successor")
            && !record.cut_settled;
        if !record.tickets.is_empty() || unfinished_move || missing_settlement {
            return Err(OwnerError::Pending);
        }
        let completed = owner
            .records
            .remove(&self.record_id)
            .expect("validated original");
        for (&region, (id, write)) in &completed.footprint.bindings {
            let key = (region, id.clone());
            if *write {
                // A snapshot started after the reducer turn but before the
                // journal settlement could still have read the old Store fact.
                if let Some(readers) = owner.readers.remove(&key) {
                    for reader in readers.into_iter().filter_map(|weak| weak.upgrade()) {
                        reader.store(true, Ordering::Release);
                    }
                }
            }
            if !owner.records.values().any(|other| {
                other
                    .footprint
                    .bindings
                    .get(region)
                    .is_some_and(|(other_id, _)| other_id == id)
            }) {
                owner.regions.remove(&key);
            }
        }
        self.owner
            .active
            .store(owner.records.len(), Ordering::Release);
        Ok(())
    }
}
