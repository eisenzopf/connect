//! Bounded execution and completion delivery for one already authorized chart effect.
//! Store owns the original reservation and durable outcome. A ticket retains its local
//! completion slot across a cancelled waiter and never resubmits physical work.
use connect_orchestration::{Effect, EffectOutcomeKind};
use std::{
    collections::HashMap,
    fmt,
    future::Future,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;

/// Stable IDs from the original durable operation, effect and worker attempt.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct OriginalEffect {
    record_id: String,
    effect_id: String,
    attempt_id: String,
}

impl OriginalEffect {
    pub fn new(
        record_id: impl Into<String>,
        effect_id: impl Into<String>,
        attempt_id: impl Into<String>,
    ) -> Self {
        Self {
            record_id: record_id.into(),
            effect_id: effect_id.into(),
            attempt_id: attempt_id.into(),
        }
    }

    pub fn record_id(&self) -> &str {
        &self.record_id
    }

    pub fn effect_id(&self) -> &str {
        &self.effect_id
    }

    pub fn attempt_id(&self) -> &str {
        &self.attempt_id
    }
}

/// Applied carries a witness reference supplied by the physical effect owner.
/// Unknown retains the original binding so recovery can query the same attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EffectOutcome {
    Applied(String),
    NotApplied(String),
    Unknown(String),
}

impl EffectOutcome {
    pub fn kind(&self) -> EffectOutcomeKind {
        match self {
            Self::Applied(_) => EffectOutcomeKind::Applied,
            Self::NotApplied(_) => EffectOutcomeKind::NotApplied,
            Self::Unknown(_) => EffectOutcomeKind::Unknown,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectCompletion {
    pub original: OriginalEffect,
    pub effect: Effect,
    pub outcome: EffectOutcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EffectBusy;

impl fmt::Display for EffectBusy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("effect execution and completion capacity exhausted")
    }
}

impl std::error::Error for EffectBusy {}

/// A single atomic boundary seals first entries and counts outstanding physical
/// workers. Completed tickets retain receipt capacity without keeping drain open.
#[derive(Debug, Default)]
struct ActiveWorkers {
    state: AtomicUsize,
    idle: Notify,
}

impl ActiveWorkers {
    const SEALED: usize = 1 << (usize::BITS - 1);

    fn enter(self: &Arc<Self>) -> Option<Arc<WorkerLifetime>> {
        self.state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state < Self::SEALED - 1).then(|| state + 1)
            })
            .ok()?;
        Some(Arc::new(WorkerLifetime(self.clone())))
    }

    fn sealed(&self) -> bool {
        self.state.load(Ordering::Acquire) & Self::SEALED != 0
    }

    async fn drain_until(&self, deadline: Instant) -> bool {
        self.state.fetch_or(Self::SEALED, Ordering::AcqRel);
        loop {
            let idle = self.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.state.load(Ordering::Acquire) == Self::SEALED {
                return true;
            }
            if tokio::time::timeout_at(deadline, idle).await.is_err() {
                return self.state.load(Ordering::Acquire) == Self::SEALED;
            }
        }
    }
}

#[derive(Debug)]
struct WorkerLifetime(Arc<ActiveWorkers>);

impl Drop for WorkerLifetime {
    fn drop(&mut self) {
        if self.0.state.fetch_sub(1, Ordering::AcqRel) == ActiveWorkers::SEALED + 1 {
            self.0.idle.notify_waiters();
        }
    }
}

/// One installation shares these capacities. Each admitted effect reserves an
/// execution slot and space for its one terminal observation in the same step.
#[derive(Clone, Debug)]
pub struct EffectExecutor {
    workers: Arc<ActiveWorkers>,
    native_receipts: Arc<NativeReceipts>,
    stop_ordinary: CancellationToken,
    ordinary: Arc<Semaphore>,
    bulk: Arc<Semaphore>,
    restrictive_fences: Arc<Semaphore>,
    restrictive_cleanup: Arc<Semaphore>,
    restrictive_bulk: Arc<Semaphore>,
}

impl EffectExecutor {
    pub fn new(ordinary: usize, bulk: usize, restrictive: usize) -> Self {
        Self {
            workers: Arc::new(ActiveWorkers::default()),
            native_receipts: Arc::default(),
            stop_ordinary: CancellationToken::new(),
            ordinary: Arc::new(Semaphore::new(ordinary)),
            bulk: Arc::new(Semaphore::new(bulk)),
            restrictive_fences: Arc::new(Semaphore::new(restrictive)),
            restrictive_cleanup: Arc::new(Semaphore::new(restrictive)),
            restrictive_bulk: Arc::new(Semaphore::new(restrictive.min(2))),
        }
    }

    /// Stop ordinary first effects and retain the independent restrictive lane
    /// for local withdrawal and cleanup during drain.
    pub fn begin_shutdown(&self) {
        self.stop_ordinary.cancel();
    }

    /// After cleanup has been scheduled, seal all new first entries and wait
    /// for physical jobs on the supplied original shutdown budget.
    pub async fn drain_until(&self, deadline: Instant) -> bool {
        self.begin_shutdown();
        self.workers.drain_until(deadline).await
    }

    /// The Service has joined its native jobs and sealed physical entry. Any
    /// remaining result is an explicit unresolved original on retired custody.
    pub(super) fn retire_native_receipts(&self) -> bool {
        let pending = std::mem::take(
            &mut *self
                .native_receipts
                .0
                .lock()
                .expect("native receipt registry poisoned"),
        );
        for result in pending.values() {
            let original = &result.original;
            tracing::error!(target: "connect_service::canonical_runtime_drain", record = %original.record_id(), attempt = %original.attempt_id(), effect = %original.effect_id(), "Retired native handoff result missed durable settlement");
        }
        pending.is_empty()
    }

    pub(super) fn uncertain_handoff(
        &self,
        record: &str,
    ) -> Option<(HandoffReceipt, Arc<connect_store::NativeHandoffAttempt>)> {
        let (original, attempt) = self.native_receipts.unknown(record)?;
        Some((
            HandoffReceipt {
                original,
                receipts: self.native_receipts.clone(),
            },
            attempt,
        ))
    }

    pub fn is_shutting_down(&self) -> bool {
        self.stop_ordinary.is_cancelled()
    }

    pub fn try_reserve(&self, effect: Effect) -> Result<EffectPermit, EffectBusy> {
        if self.is_shutting_down() {
            return Err(EffectBusy);
        }
        let capacity = if effect.owner() == "bulk" {
            &self.bulk
        } else {
            &self.ordinary
        };
        self.reserve(effect, capacity, self.stop_ordinary.child_token())
    }

    /// Used only for restrictive chart turns. A held ordinary worker or file
    /// transfer cannot use these slots. Bulk cleanup and fence work are isolated.
    pub fn try_reserve_restrictive(&self, effect: Effect) -> Result<EffectPermit, EffectBusy> {
        let capacity = match effect.owner() {
            "authority" => &self.restrictive_fences,
            "bulk" => &self.restrictive_bulk,
            _ => &self.restrictive_cleanup,
        };
        self.reserve(effect, capacity, CancellationToken::new())
    }

    fn reserve(
        &self,
        effect: Effect,
        capacity: &Arc<Semaphore>,
        cancel: CancellationToken,
    ) -> Result<EffectPermit, EffectBusy> {
        if self.workers.sealed() {
            return Err(EffectBusy);
        }
        let permit = capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| EffectBusy)?;
        Ok(EffectPermit {
            workers: self.workers.clone(),
            native_receipts: Arc::downgrade(&self.native_receipts),
            cancel,
            effect,
            _permit: permit,
            scope_permits: Vec::new(),
            owner_slots: None,
            bulk_workers: None,
        })
    }
}

#[derive(Debug)]
pub struct EffectPermit {
    workers: Arc<ActiveWorkers>,
    native_receipts: Weak<NativeReceipts>,
    cancel: CancellationToken,
    effect: Effect,
    _permit: OwnedSemaphorePermit,
    scope_permits: Vec<OwnedSemaphorePermit>,
    owner_slots: Option<Arc<[OwnedSemaphorePermit; 2]>>,
    bulk_workers: Option<BulkWorkers>,
}

#[derive(Debug)]
struct BulkWorkers {
    process: Arc<Semaphore>,
    tenant: Arc<Semaphore>,
}

impl EffectPermit {
    /// Keep process, tenant and resource reservations through physical execution
    /// and consumption of its reserved completion.
    pub fn with_scope_permits(mut self, permits: Vec<OwnedSemaphorePermit>) -> Self {
        self.scope_permits.extend(permits);
        self
    }

    /// A worker or unread receipt may outlive the owner registry that issued it.
    pub fn with_owner_slots(mut self, slots: Arc<[OwnedSemaphorePermit; 2]>) -> Self {
        self.owner_slots = Some(slots);
        self
    }

    /// A queue reservation permits the turn to commit and dispatch its fence
    /// while a file worker is occupied. Worker concurrency applies at actual I/O.
    pub fn with_bulk_workers(mut self, process: Arc<Semaphore>, tenant: Arc<Semaphore>) -> Self {
        self.bulk_workers = Some(BulkWorkers { process, tenant });
        self
    }

    pub fn into_handoff(self, record_id: &str) -> Option<HandoffPermit> {
        if self.effect != Effect::CoreCompareAndPublishOriginal {
            return None;
        }
        Some(HandoffPermit {
            worker: self.workers.enter()?,
            receipts: self.native_receipts.upgrade()?,
            record_id: record_id.to_owned(),
            capacity: Arc::new(self),
        })
    }
}

#[derive(Debug)]
struct PendingNative<T> {
    original: OriginalEffect,
    _capacity: Arc<EffectPermit>,
    unknown: Option<Arc<T>>,
}

#[derive(Debug)]
struct NativeReceipts<T = connect_store::NativeHandoffAttempt>(
    Mutex<HashMap<String, PendingNative<T>>>,
);

impl<T> Default for NativeReceipts<T> {
    fn default() -> Self {
        Self(Mutex::new(HashMap::new()))
    }
}

impl<T> NativeReceipts<T> {
    fn reserve(
        &self,
        original: OriginalEffect,
        capacity: Arc<EffectPermit>,
    ) -> connect_protocol::Result<()> {
        use std::collections::hash_map::Entry;
        let mut pending = self.0.lock().expect("native receipt registry poisoned");
        match pending.entry(original.record_id().to_owned()) {
            Entry::Occupied(_) => Err(connect_protocol::Error::new(
                "reconciliation-required",
                "Existing native handoff result still owns this original",
            )),
            Entry::Vacant(slot) => {
                slot.insert(PendingNative {
                    original,
                    _capacity: capacity,
                    unknown: None,
                });
                Ok(())
            }
        }
    }

    fn remember_unknown(
        &self,
        original: &OriginalEffect,
        attempt: Arc<T>,
    ) -> connect_protocol::Result<()> {
        let mut pending = self.0.lock().expect("native receipt registry poisoned");
        let result = pending
            .get_mut(original.record_id())
            .filter(|r| &r.original == original)
            .ok_or_else(connect_protocol::Error::forbidden)?;
        result.unknown.get_or_insert(attempt);
        Ok(())
    }

    fn unknown(&self, record: &str) -> Option<(OriginalEffect, Arc<T>)> {
        let pending = self.0.lock().expect("native receipt registry poisoned");
        let result = pending.get(record)?;
        Some((result.original.clone(), result.unknown.clone()?))
    }
}

/// Durable-result custody survives a dropped waiter and never dispatches a cut.
#[derive(Clone, Debug)]
pub(crate) struct HandoffReceipt {
    original: OriginalEffect,
    receipts: Arc<NativeReceipts>,
}

impl HandoffReceipt {
    /// Store and Core use (record, attempt, effect) in native bindings.
    fn original(binding: (&str, &str, &str)) -> OriginalEffect {
        OriginalEffect::new(binding.0, binding.2, binding.1)
    }

    pub(crate) fn remember_unknown(
        &self,
        attempt: Arc<connect_store::NativeHandoffAttempt>,
    ) -> connect_protocol::Result<()> {
        if Self::original(attempt.attempt_binding()) != self.original {
            return Err(connect_protocol::Error::forbidden());
        }
        self.receipts.remember_unknown(&self.original, attempt)
    }

    fn release(&self) {
        let mut receipts = self
            .receipts
            .0
            .lock()
            .expect("native receipt registry poisoned");
        if receipts
            .get(self.original.record_id())
            .is_some_and(|r| r.original == self.original)
        {
            receipts.remove(self.original.record_id());
        }
    }

    pub(crate) async fn settle<T>(
        &self,
        binding: (&str, &str, &str),
        settle: impl Future<Output = connect_protocol::Result<T>>,
    ) -> connect_protocol::Result<T> {
        if Self::original(binding) != self.original {
            return Err(connect_protocol::Error::forbidden());
        }
        let result = settle.await?;
        self.release();
        Ok(result)
    }
}

/// A Store blocking worker may outlive cancellation of its async observer.
#[derive(Clone, Debug)]
pub(crate) struct HandoffWorkerPin {
    _worker: Arc<WorkerLifetime>,
    _capacity: Arc<EffectPermit>,
}

#[derive(Debug)]
pub struct HandoffPermit {
    worker: Arc<WorkerLifetime>,
    receipts: Arc<NativeReceipts>,
    record_id: String,
    capacity: Arc<EffectPermit>,
}

impl HandoffPermit {
    pub(crate) fn worker_pin(&self) -> HandoffWorkerPin {
        HandoffWorkerPin {
            _worker: self.worker.clone(),
            _capacity: self.capacity.clone(),
        }
    }

    async fn run_original<T>(
        self,
        original: OriginalEffect,
        invoke: impl Future<Output = connect_protocol::Result<T>>,
    ) -> connect_protocol::Result<(T, HandoffReceipt)> {
        if original.record_id() != self.record_id {
            return Err(connect_protocol::Error::forbidden());
        }
        let receipt = HandoffReceipt {
            original,
            receipts: self.receipts.clone(),
        };
        self.receipts
            .reserve(receipt.original.clone(), self.capacity.clone())?;
        match invoke.await {
            Ok(outcome) => Ok((outcome, receipt)),
            Err(error) => {
                // The managed boundary returns an explicit Uncertain outcome after
                // Begin, or this error when Begin itself could not be confirmed.
                if error.code != "reconciliation-required" {
                    receipt.release();
                }
                Err(error)
            }
        }
    }

    pub(crate) async fn run<F, Fut, T>(
        self,
        lease: connect_store::NativeHandoffLease,
        original_cutoff: Instant,
        invoke: F,
    ) -> connect_protocol::Result<(T, HandoffReceipt)>
    where
        F: FnOnce(Arc<connect_store::NativeHandoffLease>, Instant) -> Fut,
        Fut: Future<Output = connect_protocol::Result<T>>,
    {
        let original = HandoffReceipt::original(lease.attempt_binding());
        self.run_original(original, async move {
            invoke(Arc::new(lease), original_cutoff).await
        })
        .await
    }
}

const RESERVED: u8 = 0;
const ENTERED: u8 = 1;
const STOPPED: u8 = 2;

#[derive(Debug)]
struct Issuance {
    entry: AtomicU8,
    original: OriginalEffect,
    effect: Effect,
    cancel: CancellationToken,
    // Both the worker and the readers hold this reservation. A waiter dropping
    // its future cannot free a live worker slot or discard another reader's result.
    _permit: EffectPermit,
}

impl Issuance {
    fn enter(&self, deadline: Instant) -> bool {
        if self.cancel.is_cancelled() || Instant::now() >= deadline {
            return false;
        }
        self.entry
            .compare_exchange(RESERVED, ENTERED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    fn interrupt(&self, reason: &str) -> EffectOutcome {
        // The waiter and a queued blocking thread compete at this one boundary.
        // A NotApplied result permanently prevents subsequent physical entry.
        match self
            .entry
            .compare_exchange(RESERVED, STOPPED, Ordering::AcqRel, Ordering::Acquire)
        {
            Err(ENTERED) => EffectOutcome::Unknown(reason.into()),
            _ => EffectOutcome::NotApplied(reason.into()),
        }
    }
}

struct RunningEffect {
    _lifetime: Arc<WorkerLifetime>,
    issuance: Arc<Issuance>,
    _workers: Option<[OwnedSemaphorePermit; 2]>,
}

impl RunningEffect {
    async fn admit(issuance: Arc<Issuance>, lifetime: Arc<WorkerLifetime>) -> Option<Self> {
        // Wait for the narrower tenant resource first. A tenant's queued work
        // cannot occupy installation workers before its own worker is available.
        let workers = match &issuance._permit.bulk_workers {
            Some(gates) => {
                let tenant = gates.tenant.clone().acquire_owned().await.ok()?;
                let process = gates.process.clone().acquire_owned().await.ok()?;
                Some([tenant, process])
            }
            None => None,
        };
        Some(Self {
            issuance,
            _workers: workers,
            _lifetime: lifetime,
        })
    }
}

#[derive(Clone, Debug)]
pub struct EffectTicket {
    issuance: Arc<Issuance>,
    result: watch::Receiver<Option<EffectOutcome>>,
}

impl EffectTicket {
    pub fn original(&self) -> &OriginalEffect {
        &self.issuance.original
    }

    pub fn effect(&self) -> Effect {
        self.issuance.effect
    }

    pub fn same_issue(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.issuance, &other.issuance)
    }

    pub fn cancel(&self) {
        self.issuance.cancel.cancel();
    }

    pub async fn completion(&self) -> EffectCompletion {
        let mut result = self.result.clone();
        let observed = result.wait_for(Option::is_some).await;
        let outcome = match observed {
            Ok(ready) => ready
                .as_ref()
                .expect("filtered populated completion")
                .clone(),
            Err(_) => EffectOutcome::Unknown("completion worker lost".into()),
        };
        EffectCompletion {
            original: self.original().clone(),
            effect: self.effect(),
            outcome,
        }
    }
}

// The delivery guard lives in the spawned future even before its first poll.
// Runtime shutdown or a native handler panic resolves the original ticket.
struct Delivery {
    sender: Option<watch::Sender<Option<EffectOutcome>>>,
    issuance: Arc<Issuance>,
}

impl Delivery {
    fn finish(&mut self, outcome: EffectOutcome) {
        if let Some(sender) = self.sender.take() {
            // Outcomes hold references to authoritative evidence. An absent or
            // oversized reference cannot establish physical application.
            let valid_reference = |s: &str| !s.is_empty() && s.len() <= 128;
            let outcome = match outcome {
                EffectOutcome::Applied(id) if !valid_reference(&id) => {
                    EffectOutcome::Unknown("invalid physical witness reference".into())
                }
                EffectOutcome::NotApplied(reason) if !valid_reference(&reason) => {
                    EffectOutcome::NotApplied("invalid refusal reason".into())
                }
                EffectOutcome::Unknown(reason) if !valid_reference(&reason) => {
                    EffectOutcome::Unknown("invalid uncertainty reason".into())
                }
                valid => valid,
            };
            sender.send_replace(Some(outcome));
        }
    }
}

impl Drop for Delivery {
    fn drop(&mut self) {
        if self.sender.is_some() {
            self.finish(self.issuance.interrupt("worker stopped"));
        }
    }
}

impl EffectPermit {
    pub fn dispatch<F, Fut>(
        self,
        original: OriginalEffect,
        deadline: Instant,
        work: F,
    ) -> EffectTicket
    where
        F: FnOnce(OriginalEffect) -> Fut + Send + 'static,
        Fut: Future<Output = EffectOutcome> + Send + 'static,
    {
        self.start(original, deadline, move |issue| async move {
            if !issue.issuance.enter(deadline) {
                return EffectOutcome::NotApplied("stopped before worker entry".into());
            }
            let result = work(issue.issuance.original.clone()).await;
            drop(issue);
            result
        })
    }

    /// Holds the execution slot through a synchronous Store or file call, even
    /// when its async waiter times out. A running blocking task cannot be aborted.
    pub fn dispatch_blocking<F>(
        self,
        original: OriginalEffect,
        deadline: Instant,
        work: F,
    ) -> EffectTicket
    where
        F: FnOnce(OriginalEffect) -> EffectOutcome + Send + 'static,
    {
        self.start(original, deadline, move |issue| async move {
            tokio::task::spawn_blocking(move || {
                // A queued blocking job might receive its thread after the
                // original deadline. Prevent first physical entry in that case.
                if !issue.issuance.enter(deadline) {
                    return EffectOutcome::NotApplied("stopped before blocking entry".into());
                }
                let result = work(issue.issuance.original.clone());
                drop(issue);
                result
            })
            .await
            .unwrap_or_else(|_| EffectOutcome::Unknown("blocking worker stopped".into()))
        })
    }

    fn start<F, Fut>(self, original: OriginalEffect, deadline: Instant, work: F) -> EffectTicket
    where
        F: FnOnce(RunningEffect) -> Fut + Send + 'static,
        Fut: Future<Output = EffectOutcome> + Send + 'static,
    {
        let lifetime = self.workers.enter();
        let issuance = Arc::new(Issuance {
            entry: AtomicU8::new(RESERVED),
            original,
            effect: self.effect,
            cancel: self.cancel.clone(),
            _permit: self,
        });
        let (sender, result) = watch::channel(None);
        let mut delivery = Delivery {
            sender: Some(sender),
            issuance: issuance.clone(),
        };
        let Some(lifetime) = lifetime else {
            delivery.finish(EffectOutcome::NotApplied("installation drained".into()));
            return EffectTicket { issuance, result };
        };
        let worker = issuance.clone();
        tokio::spawn(async move {
            // Explicit preflight also covers deadlines that expired before the
            // task's first poll. Timers may only wake on the next clock tick.
            if worker.cancel.is_cancelled() || Instant::now() >= deadline {
                delivery.finish(EffectOutcome::NotApplied(
                    "stopped before worker entry".into(),
                ));
                return;
            }
            let result = tokio::select! {
                biased;
                _ = worker.cancel.cancelled() => Err("cancelled"),
                _ = sleep_until(deadline) => Err("deadline elapsed"),
                outcome = async {
                    match RunningEffect::admit(worker.clone(), lifetime.clone()).await {
                        Some(running) => work(running).await,
                        None => EffectOutcome::NotApplied("bulk execution closed".into()),
                    }
                } => Ok(outcome),
            };
            let outcome = result.unwrap_or_else(|reason| worker.interrupt(reason));
            delivery.finish(outcome);
            drop(lifetime);
        });
        EffectTicket { issuance, result }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{future::pending, sync::atomic::AtomicBool, time::Duration};
    use tokio::sync::oneshot;

    const CUT: Effect = Effect::CoreCompareAndPublishOriginal;
    const BULK: Effect = Effect::BulkVerifyReservedGeneration;

    fn identity() -> OriginalEffect {
        OriginalEffect::new("record-1", "effect-7", "attempt-2")
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    #[tokio::test]
    async fn native_applied_and_unknown_keep_charged_slots_until_original_is_recorded() {
        for outcome in ["applied", "unknown"] {
            let executor = EffectExecutor::new(1, 0, 0);
            let scope = Arc::new(Semaphore::new(1));
            let permit = executor
                .try_reserve(CUT)
                .unwrap()
                .with_scope_permits(vec![scope.clone().try_acquire_owned().unwrap()])
                .into_handoff("record-1")
                .unwrap();
            let (observed, receipt) = permit
                .run_original(identity(), async { Ok(outcome) })
                .await
                .unwrap();
            assert_eq!(observed, outcome);
            assert_eq!(executor.workers.state.load(Ordering::Acquire), 0);
            let original = ("record-1", "attempt-2", "effect-7");
            let error: connect_protocol::Result<()> = receipt
                .settle(("record-1", "foreign", "effect-7"), async {
                    panic!("foreign original reached the Store")
                })
                .await;
            assert_eq!(error.unwrap_err().code, "forbidden");
            let refused = receipt
                .settle(original, async {
                    Err::<(), _>(connect_protocol::Error::storage())
                })
                .await;
            assert!(refused.is_err());
            let (entered, waiting) = oneshot::channel();
            let (release, next) = oneshot::channel();
            let writer = receipt.clone();
            let job = tokio::spawn(async move {
                writer
                    .settle(original, async move {
                        entered.send(()).unwrap();
                        next.await.unwrap();
                        Ok(())
                    })
                    .await
            });
            waiting.await.unwrap();
            assert!(
                executor.try_reserve(CUT).is_err(),
                "pending Store receipt released the execution budget"
            );
            assert_eq!(scope.available_permits(), 0);
            release.send(()).unwrap();
            job.await.unwrap().unwrap();
            assert!(executor.try_reserve(CUT).is_ok());
            assert_eq!(scope.available_permits(), 1);
            assert!(executor.retire_native_receipts());
        }
    }

    #[test]
    fn retained_unknown_is_recoverable_without_reserving_or_invoking_again() {
        let executor = EffectExecutor::new(1, 0, 0);
        let records = NativeReceipts::default();
        records
            .reserve(identity(), Arc::new(executor.try_reserve(CUT).unwrap()))
            .unwrap();
        let witness = Arc::new("original Store attempt");
        let foreign = OriginalEffect::new("record-1", "effect-7", "foreign");
        assert!(records.remember_unknown(&foreign, witness.clone()).is_err());
        assert!(records.unknown("record-1").is_none());
        records
            .remember_unknown(&identity(), witness.clone())
            .unwrap();
        drop(witness);
        let (original, first) = records.unknown("record-1").unwrap();
        assert_eq!(original, identity());
        assert!(records.unknown("other-record").is_none());
        assert!(executor.try_reserve(CUT).is_err());
        let (_, retry) = records.unknown("record-1").unwrap();
        assert!(Arc::ptr_eq(&first, &retry));
    }

    #[tokio::test]
    async fn abandoned_native_waiter_keeps_receipt_and_detached_worker_has_its_own_lifetime() {
        let executor = EffectExecutor::new(1, 0, 0);
        let permit = executor
            .try_reserve(CUT)
            .unwrap()
            .into_handoff("record-1")
            .unwrap();
        let detached = permit.worker_pin();
        let (entered, waiting) = oneshot::channel();
        let observer = tokio::spawn(permit.run_original(identity(), async move {
            entered.send(()).unwrap();
            pending::<connect_protocol::Result<()>>().await
        }));
        waiting.await.unwrap();
        observer.abort();
        assert!(observer.await.unwrap_err().is_cancelled());
        assert!(!executor.drain_until(Instant::now()).await);
        drop(detached);
        assert!(executor.drain_until(deadline()).await);
        assert_eq!(executor.ordinary.available_permits(), 0);
        assert!(
            !executor.retire_native_receipts(),
            "unsettled original must be reported on retirement"
        );
        assert_eq!(executor.ordinary.available_permits(), 1);
        assert!(executor.retire_native_receipts());
    }

    #[tokio::test]
    async fn expired_or_cancelled_before_entry_cannot_call_worker() {
        let executor = EffectExecutor::new(2, 0, 0);
        for expired in [true, false] {
            let called = Arc::new(AtomicBool::new(false));
            let observed = called.clone();
            let at = if expired { Instant::now() } else { deadline() };
            let ticket =
                executor
                    .try_reserve(CUT)
                    .unwrap()
                    .dispatch(identity(), at, move |_| async move {
                        observed.store(true, Ordering::Release);
                        EffectOutcome::Applied("cut".into())
                    });
            if !expired {
                ticket.cancel();
            }
            let result = ticket.completion().await;
            assert_eq!(result.outcome.kind(), EffectOutcomeKind::NotApplied);
            assert_eq!(result.original, identity());
            assert_eq!(result.effect, CUT);
            assert!(!called.load(Ordering::Acquire));
        }
    }

    #[tokio::test]
    async fn abandoned_waiter_can_rejoin_an_original_uncertain_completion() {
        let executor = EffectExecutor::new(1, 0, 0);
        let (entered, entry) = oneshot::channel();
        let permit = executor.try_reserve(CUT).unwrap();
        let ticket = permit.dispatch(identity(), deadline(), move |original| async move {
            assert_eq!(original, identity());
            entered.send(()).unwrap();
            pending().await
        });
        entry.await.unwrap();
        let reader = ticket.clone();
        let waiter = tokio::spawn(async move { reader.completion().await });
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        ticket.cancel();
        let completed = ticket.completion().await;
        assert_eq!(completed.outcome.kind(), EffectOutcomeKind::Unknown);
        assert_eq!(ticket.completion().await, completed);
        assert!(
            executor.try_reserve(CUT).is_err(),
            "receipt still occupies its reserved slot"
        );
        drop(ticket);
        assert!(executor.try_reserve(CUT).is_ok());
    }

    #[tokio::test]
    async fn shutdown_settles_original_workers_and_allows_restriction() {
        let executor = EffectExecutor::new(2, 0, 1);
        let before_entry = executor.try_reserve(CUT).unwrap();
        let (started, entered) = oneshot::channel();
        let active = executor.try_reserve(CUT).unwrap().dispatch(
            identity(),
            deadline(),
            move |_| async move {
                started.send(()).unwrap();
                pending().await
            },
        );
        entered.await.unwrap();
        executor.begin_shutdown();
        let refused = before_entry.dispatch(identity(), deadline(), |_| async {
            panic!("ordinary work started during shutdown")
        });
        assert!(executor.try_reserve(CUT).is_err());
        assert_eq!(
            active.completion().await.outcome.kind(),
            EffectOutcomeKind::Unknown
        );
        assert_eq!(
            refused.completion().await.outcome.kind(),
            EffectOutcomeKind::NotApplied
        );
        let fence = executor
            .try_reserve_restrictive(Effect::AuthorityFenceSession)
            .unwrap()
            .dispatch(identity(), deadline(), |_| async {
                EffectOutcome::Applied("fenced".into())
            });
        assert_eq!(
            fence.completion().await.outcome.kind(),
            EffectOutcomeKind::Applied
        );
    }

    #[tokio::test]
    async fn final_drain_waits_for_blocking_io_and_ignores_completed_receipt_readers() {
        let executor = EffectExecutor::new(0, 1, 1);
        let unused = executor
            .try_reserve_restrictive(Effect::AuthorityFenceSession)
            .unwrap();
        let (start, entered) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let ticket = executor.try_reserve(BULK).unwrap().dispatch_blocking(
            identity(),
            deadline(),
            move |_| {
                start.send(()).unwrap();
                held.recv_timeout(Duration::from_secs(5)).unwrap();
                EffectOutcome::Applied("durable-digest".into())
            },
        );
        entered.await.unwrap();
        assert!(
            !executor.drain_until(Instant::now()).await,
            "original I/O still running"
        );
        assert_eq!(
            ticket.completion().await.outcome.kind(),
            EffectOutcomeKind::Unknown
        );
        let no_entry = unused.dispatch(identity(), deadline(), |_| async {
            panic!("entered after sealed drain")
        });
        assert_eq!(
            no_entry.completion().await.outcome.kind(),
            EffectOutcomeKind::NotApplied
        );
        assert!(
            executor
                .try_reserve_restrictive(Effect::AuthorityFenceSession)
                .is_err()
        );
        release.send(()).unwrap();
        assert!(executor.drain_until(deadline()).await);
        assert_eq!(
            ticket.completion().await.outcome.kind(),
            EffectOutcomeKind::Unknown
        );
    }

    #[tokio::test]
    async fn evidence_must_reference_an_actual_witness() {
        let executor = EffectExecutor::new(1, 0, 0);
        for id in [String::new(), "x".repeat(129)] {
            let ticket = executor.try_reserve(CUT).unwrap().dispatch(
                identity(),
                deadline(),
                move |_| async move { EffectOutcome::Applied(id) },
            );
            assert_eq!(
                ticket.completion().await.outcome.kind(),
                EffectOutcomeKind::Unknown
            );
        }
    }

    #[tokio::test]
    async fn worker_panic_after_entry_leaves_a_correlated_unknown() {
        let executor = EffectExecutor::new(1, 0, 0);
        let ticket =
            executor
                .try_reserve(CUT)
                .unwrap()
                .dispatch(identity(), deadline(), |_| async {
                    panic!("intentional worker loss after native entry")
                });
        let result = ticket.completion().await;
        assert_eq!(result.original, identity());
        assert_eq!(result.outcome.kind(), EffectOutcomeKind::Unknown);
    }

    #[tokio::test]
    async fn bulk_and_ordinary_saturation_preserve_restrictive_work_and_its_receipts() {
        let executor = EffectExecutor::new(1, 1, 1);
        let ordinary = executor.try_reserve(CUT).unwrap();
        let bulk = executor.try_reserve(BULK).unwrap();
        assert!(executor.try_reserve(CUT).is_err());
        assert!(executor.try_reserve(BULK).is_err());
        let cleanup = executor
            .try_reserve_restrictive(Effect::ExecutorJoinSession)
            .unwrap();
        let bulk_cleanup = executor
            .try_reserve_restrictive(Effect::BulkDiscardOwnedGeneration)
            .unwrap();
        let fence = executor
            .try_reserve_restrictive(Effect::AuthorityFenceSession)
            .unwrap();
        let ticket = fence.dispatch(identity(), deadline(), |_| async {
            EffectOutcome::Applied("fenced".into())
        });
        assert_eq!(
            ticket.completion().await.outcome,
            EffectOutcome::Applied("fenced".into())
        );
        assert!(
            executor
                .try_reserve_restrictive(Effect::AuthorityFenceSession)
                .is_err()
        );
        drop((ordinary, bulk, cleanup, bulk_cleanup, ticket));
        assert!(
            executor
                .try_reserve_restrictive(Effect::AuthorityFenceSession)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn stalled_tenant_bulk_queues_cleanup_while_fencing_and_other_tenants_run() {
        let executor = EffectExecutor::new(1, 6, 2);
        let process = Arc::new(Semaphore::new(2));
        let tenant = Arc::new(Semaphore::new(1));
        let other = Arc::new(Semaphore::new(1));
        let (started, entered) = oneshot::channel();
        let (release, held) = oneshot::channel();
        let upload = executor
            .try_reserve(BULK)
            .unwrap()
            .with_bulk_workers(process.clone(), tenant.clone())
            .dispatch(identity(), deadline(), move |_| async move {
                started.send(()).unwrap();
                held.await.unwrap();
                EffectOutcome::Applied("digest".into())
            });
        entered.await.unwrap();
        let (cleanup_started, mut cleanup_entered) = oneshot::channel();
        let cleanup = executor
            .try_reserve_restrictive(Effect::BulkDiscardOwnedGeneration)
            .unwrap()
            .with_bulk_workers(process.clone(), tenant.clone())
            .dispatch(identity(), deadline(), move |_| async move {
                cleanup_started.send(()).unwrap();
                EffectOutcome::Applied("original-generation-discarded".into())
            });
        let fence = executor
            .try_reserve_restrictive(Effect::AuthorityFenceArtifact)
            .unwrap()
            .dispatch(identity(), deadline(), |_| async {
                EffectOutcome::Applied("withdrawn".into())
            });
        assert_eq!(
            fence.completion().await.outcome.kind(),
            EffectOutcomeKind::Applied
        );
        let other_upload = executor
            .try_reserve(BULK)
            .unwrap()
            .with_bulk_workers(process.clone(), other.clone())
            .dispatch(identity(), deadline(), |_| async {
                EffectOutcome::Applied("other-digest".into())
            });
        assert_eq!(
            other_upload.completion().await.outcome.kind(),
            EffectOutcomeKind::Applied
        );
        assert_eq!(tenant.available_permits(), 0);
        assert_eq!(process.available_permits(), 1);
        assert!(matches!(
            cleanup_entered.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        assert_eq!(
            upload.completion().await.outcome.kind(),
            EffectOutcomeKind::Applied
        );
        cleanup_entered.await.unwrap();
        assert_eq!(
            cleanup.completion().await.outcome.kind(),
            EffectOutcomeKind::Applied
        );
        assert_eq!(tenant.available_permits(), 1);
        assert_eq!(process.available_permits(), 2);
    }

    #[tokio::test]
    async fn cancelled_blocking_io_keeps_its_physical_slot_until_the_call_returns() {
        let executor = EffectExecutor::new(0, 1, 0);
        let (entered, entry) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let quota = Arc::new(Semaphore::new(1));
        let permit = executor
            .try_reserve(BULK)
            .unwrap()
            .with_scope_permits(vec![quota.clone().try_acquire_owned().unwrap()]);
        let ticket = permit.dispatch_blocking(identity(), deadline(), move |_| {
            entered.send(()).unwrap();
            held.recv_timeout(Duration::from_secs(5)).unwrap();
            EffectOutcome::Applied("original-upload-digest".into())
        });
        entry.await.unwrap();
        ticket.cancel();
        assert_eq!(
            ticket.completion().await.outcome.kind(),
            EffectOutcomeKind::Unknown
        );
        drop(ticket);
        assert!(executor.try_reserve(BULK).is_err());
        assert_eq!(
            quota.available_permits(),
            0,
            "active physical worker retained tenant quota"
        );
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if executor.try_reserve(BULK).is_ok() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("original blocking slot released on worker exit");
        assert_eq!(quota.available_permits(), 1);
    }

    #[test]
    fn cancelled_blocking_job_waiting_for_a_thread_is_definitely_unsubmitted() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (release, held) = std::sync::mpsc::channel();
            let (started, parked) = oneshot::channel();
            let held_thread = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                held.recv_timeout(Duration::from_secs(5)).unwrap();
            });
            parked.await.unwrap();
            let executor = EffectExecutor::new(0, 1, 0);
            let physical = Arc::new(AtomicBool::new(false));
            let called = physical.clone();
            let ticket = executor.try_reserve(BULK).unwrap().dispatch_blocking(
                identity(),
                deadline(),
                move |_| {
                    called.store(true, Ordering::Release);
                    EffectOutcome::Applied("unexpected".into())
                },
            );
            tokio::task::yield_now().await;
            ticket.cancel();
            assert_eq!(
                ticket.completion().await.outcome.kind(),
                EffectOutcomeKind::NotApplied
            );
            release.send(()).unwrap();
            held_thread.await.unwrap();
            // Queue a sentinel behind the cancelled blocking job.
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert!(!physical.load(Ordering::Acquire));
        });
    }
}
