//! State-change publication. SQL and file admission belong only to the owner worker.
//!
//! `SnapshotFacts::current` must use only the captured runtime/physical atomics
//! and original expiry. Publication is disabled until the coordinated-writer
//! boundary has been installed. Neither a generic metadata memo nor a hint can
//! enable this module. The runtime must retain and join `OwnedWatcher`.
use crate::{AuthorityGuardSet, AuthorityScope};
use arc_swap::ArcSwapOption;
use connect_protocol::{Error, Result};
use event_listener::{Event, Listener};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
    Arc, Mutex, Weak,
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub(crate) mod assistant_reads;
pub(crate) mod established;
pub(crate) mod installed_audio;
mod watch;
pub(crate) use watch::Watch;

#[cfg(feature = "test-support")]
mod watcher_pause;
#[cfg(feature = "test-support")]
pub use watcher_pause::MediaAuthorizationWatcherPause;

pub(crate) const MAX_PUBLICATIONS: usize = 4096;
const MAX_WRITERS: usize = 1024;
const MAX_REFRESH_PER_TURN: usize = 8;
static NEXT_SLOT: AtomicU64 = AtomicU64::new(1);
/// A metadata-map miss is not evidence of a pending kernel Writer. Deferred
/// observation preserves existing knowledge and cached, fenced authority only;
/// it never authorizes a new publication or extends an original lifetime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProbeObservation {
    Clear,
    Blocked,
    Deferred,
}
type Probe = dyn Fn(&[AuthorityScope]) -> Result<ProbeObservation> + Send + Sync;
type Refresh<T> = dyn Fn() -> Result<Prepared<T>> + Send + Sync;

/// This callback is on media delivery. It must perform no SQL, filesystem,
/// registry lookup, contended mutex acquisition, or mutable authorization work.
pub(crate) trait SnapshotFacts: Send + Sync + 'static {
    fn current(&self) -> bool;

    /// Worker-only negative lifetime dependencies beyond the writer scopes,
    /// owner retirement and absolute publication deadline.
    fn watch(&self, _watch: &mut Watch) {}

    /// Called only during opt-in control-plane publication tracing.
    fn diagnostic_route(&self) -> Option<(&str, Option<&str>)> {
        None
    }
}

pub(crate) struct Prepared<T: SnapshotFacts> {
    facts: Arc<T>,
    scopes: Arc<[AuthorityScope]>,
    _guards: Arc<AuthorityGuardSet>,
    until: Instant,
}
impl<T: SnapshotFacts> Prepared<T> {
    pub(crate) fn new(
        facts: Arc<T>,
        guards: Arc<AuthorityGuardSet>,
        until: Instant,
    ) -> Result<Self> {
        let scopes = guards.snapshot_read_scopes()?;
        if scopes.is_empty() || Instant::now() >= until || !facts.current() {
            return Err(Error::forbidden());
        }
        Ok(Self {
            facts,
            scopes: scopes.into(),
            _guards: guards,
            until,
        })
    }
}
struct Generation<T: SnapshotFacts> {
    number: u64,
    prepared: Prepared<T>,
    epoch: Epoch,
}
impl<T: SnapshotFacts> Generation<T> {
    fn current(&self) -> bool {
        self.epoch.current() && self.prepared.facts.current()
    }
}
// Shared off-media lifetime flag only; it owns no Registry, file, or grant.
// One atomic read replaces packet-side Weak upgrades and two flag reads.
const DISABLED: u8 = 0;
const AVAILABLE: u8 = 1;
const STOPPED: u8 = 2;
const DROPPED: u8 = 3;
struct Availability(AtomicU8);
impl Availability {
    fn current(&self) -> bool {
        self.0.load(Ordering::Acquire) == AVAILABLE
    }
    fn check(&self) -> Result<()> {
        match self.0.load(Ordering::Acquire) {
            AVAILABLE => Ok(()),
            DROPPED => Err(Error::forbidden()),
            _ => Err(busy()),
        }
    }
    fn enable(&self) -> Result<()> {
        match self
            .0
            .compare_exchange(DISABLED, AVAILABLE, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) | Err(AVAILABLE) => Ok(()),
            Err(_) => Err(Error::forbidden()),
        }
    }
    fn disable(&self) {
        // A late invalidation must never undo permanent stop/drop.
        let _ = self
            .0
            .compare_exchange(AVAILABLE, DISABLED, Ordering::AcqRel, Ordering::Acquire);
    }
    fn stop(&self) {
        let _ = self
            .0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state != DROPPED).then_some(STOPPED)
            });
    }
    fn stopped(&self) -> bool {
        self.0.load(Ordering::Acquire) >= STOPPED
    }
    fn dropped(&self) {
        self.0.store(DROPPED, Ordering::Release);
    }
}

/// Packet metadata only: retaining this cannot pin any authority Read fence.
#[derive(Clone)]
pub(crate) struct Epoch {
    state: Arc<AtomicU64>,
    owner_retired: Option<Arc<AtomicBool>>,
    availability: Arc<Availability>,
    until: Instant,
    #[cfg(test)]
    first_revocation: Arc<std::sync::OnceLock<FirstRevocation>>,
}
const OPEN_EPOCH: u64 = 0;
const RETIRED_EPOCH: u64 = u64::MAX;
impl Epoch {
    pub(crate) fn current(&self) -> bool {
        self.state.load(Ordering::Acquire) == OPEN_EPOCH && self.lifetime_current()
    }
    pub(super) fn lifetime_current(&self) -> bool {
        Instant::now() < self.until
            && self.availability.current()
            && self
                .owner_retired
                .as_ref()
                .is_none_or(|flag| !flag.load(Ordering::Acquire))
    }
    fn is_revoked(&self) -> bool {
        self.state.load(Ordering::Acquire) == RETIRED_EPOCH
    }
    pub(crate) fn is_terminal(&self) -> bool {
        self.is_revoked()
            || Instant::now() >= self.until
            || self.availability.stopped()
            || self
                .owner_retired
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
    }
    pub(crate) fn suspend(&self) -> bool {
        self.state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                (pending < RETIRED_EPOCH - 1).then(|| pending + 1)
            })
            .is_ok()
    }
    pub(crate) fn resume(&self) {
        let _ = self
            .state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                (pending > OPEN_EPOCH && pending < RETIRED_EPOCH).then(|| pending - 1)
            });
    }
    pub(crate) fn revoke(&self) {
        #[cfg(not(test))]
        self.state.store(RETIRED_EPOCH, Ordering::Release);
        #[cfg(test)]
        {
            let before = Instant::now();
            // Only the actual first false-to-true winner records provenance.
            // Later Slot/Generation drops cannot overwrite that event. A
            // reader between this atomic and OnceLock publication sees pending.
            if self.state.swap(RETIRED_EPOCH, Ordering::AcqRel) != RETIRED_EPOCH {
                let after = Instant::now();
                let _ = self.first_revocation.set(FirstRevocation {
                    until_minus_before_ns: self.until_minus_for_test(before),
                    until_minus_after_ns: self.until_minus_for_test(after),
                });
            }
        }
    }
    #[cfg(test)]
    fn until_minus_for_test(&self, sampled: Instant) -> i128 {
        // Duration uses u64 seconds, so its nanoseconds fit signed i128.
        if self.until >= sampled {
            self.until.duration_since(sampled).as_nanos() as i128
        } else {
            -(sampled.duration_since(self.until).as_nanos() as i128)
        }
    }
    /// Failure diagnostics only. Read the existing primitive flags/deadline;
    /// never retain a Generation, Reader, Registry or fresh admission.
    #[cfg(test)]
    pub(crate) fn sample_at_for_test(&self, sampled: Instant) -> EpochSample {
        let revoked = self.is_revoked();
        let first_revocation = self.first_revocation.get().copied();
        let first_revocation_state = match (revoked, first_revocation) {
            (false, None) => "not_observed_revoked",
            (false, Some(_)) => "concurrent_transition_after_flag_load_uncertain",
            (true, None) => "winner_record_pending_uncertain",
            (true, Some(first)) if first.until_minus_before_ns < first.until_minus_after_ns => {
                "inconsistent_bracket_uncertain"
            }
            (true, Some(first)) if first.until_minus_before_ns <= 0 => {
                "first_transition_at_or_after_original_deadline"
            }
            (true, Some(first)) if first.until_minus_after_ns > 0 => {
                "first_transition_before_original_deadline_cause_uncertain"
            }
            (true, Some(_)) => "first_transition_straddles_original_deadline_uncertain",
        };
        EpochSample {
            revoked,
            availability_raw: self.availability.0.load(Ordering::Acquire),
            until_minus_sample_ns: self.until_minus_for_test(sampled),
            first_revocation,
            first_revocation_state,
        }
    }
}
/// Independent scalar loads at one supplied monotonic instant, not an atomic
/// combined state or capability. AVAILABLE=1; other raw values refuse current.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct EpochSample {
    pub(crate) revoked: bool,
    pub(crate) availability_raw: u8,
    pub(crate) until_minus_sample_ns: i128,
    pub(crate) first_revocation: Option<FirstRevocation>,
    pub(crate) first_revocation_state: &'static str,
}
/// Immutable diagnostic bracket of the actual first revoked-bit transition,
/// expressed against this SAME Epoch's original monotonic deadline. No reason
/// or clock mechanism is inferred from an early or straddling bracket.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct FirstRevocation {
    pub(crate) until_minus_before_ns: i128,
    pub(crate) until_minus_after_ns: i128,
}
impl<T: SnapshotFacts> Drop for Generation<T> {
    fn drop(&mut self) {
        self.epoch.revoke();
    }
}
/// Private stamp prevents queued work from borrowing a replacement publication,
/// even when that later publication happens to authorize the same logical pair.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stamp {
    slot: u64,
    generation: u64,
}
pub(crate) struct Lease<T: SnapshotFacts> {
    slot: u64,
    generation: Arc<Generation<T>>,
}
impl<T: SnapshotFacts> Clone for Lease<T> {
    fn clone(&self) -> Self {
        Self {
            slot: self.slot,
            generation: self.generation.clone(),
        }
    }
}
impl<T: SnapshotFacts> Lease<T> {
    pub(crate) fn facts(&self) -> &T {
        &self.generation.prepared.facts
    }
    pub(crate) fn stamp(&self) -> Stamp {
        Stamp {
            slot: self.slot,
            generation: self.generation.number,
        }
    }
    pub(crate) fn current(&self) -> bool {
        self.generation.current()
    }
    pub(crate) fn packet_epoch(&self) -> Epoch {
        self.generation.epoch.clone()
    }
}
// A materialized NativeMediaRead retains IO custody, never the publication's
// typed facts. Erasing only this back-edge prevents NativeMediaRead -> Lease ->
// Generation -> NativeMediaRead from expanding its Send/Sync proof recursively.
// The trait object owns the SAME existing Generation allocation and Read fences.
trait GenerationCustody: Send + Sync {
    fn current(&self) -> bool;
    fn packet_epoch(&self) -> Epoch;
}
impl<T: SnapshotFacts> GenerationCustody for Generation<T> {
    fn current(&self) -> bool {
        Generation::current(self)
    }
    fn packet_epoch(&self) -> Epoch {
        self.epoch.clone()
    }
}
#[derive(Clone)]
pub(crate) struct CustodyLease {
    stamp: Stamp,
    generation: Arc<dyn GenerationCustody>,
}
impl CustodyLease {
    pub(crate) fn stamp(&self) -> Stamp {
        self.stamp
    }
    pub(crate) fn current(&self) -> bool {
        self.generation.current()
    }
    pub(crate) fn packet_epoch(&self) -> Epoch {
        self.generation.packet_epoch()
    }
}
impl<T: SnapshotFacts> Lease<T> {
    pub(crate) fn into_custody(self) -> CustodyLease {
        CustodyLease {
            stamp: self.stamp(),
            // Safe Arc unsizing: no new allocation, lock, or extra reader.
            generation: self.generation,
        }
    }
}

struct Refusal {
    error: Error,
    active: AtomicBool,
}
struct RefreshAttempt {
    sequence: Option<u64>,
    transient: bool,
    definitive: bool,
    owner_epoch: u64,
    release: Option<Watch>,
}
impl RefreshAttempt {
    // Only actual control activity can re-arm a refusal without a
    // release source. In particular, worker wakes and elapsed time do not.
    fn ready(&self, state: &Control, requested: bool) -> bool {
        if (self.definitive || (self.transient && self.release.is_none()))
            && (!state.writers.is_empty() || state.external_busy())
        {
            return false;
        }
        self.sequence != Some(state.sequence)
            || (self.transient
                && match &self.release {
                    Some(watch) => watch.fired(),
                    None => requested || self.owner_epoch != state.owner_epoch,
                })
    }
}

struct Slot<T: SnapshotFacts> {
    id: u64,
    // Only a successfully registered slot can return registry capacity.
    vacancy: std::sync::OnceLock<crate::wake::Released>,
    // Allocated only when a control-plane custodian subscribes.
    changed: std::sync::OnceLock<event_listener::Event>,
    handles: AtomicUsize,
    generation: AtomicU64,
    refresh_enabled: AtomicBool,
    publication: ArcSwapOption<Generation<T>>,
    events: Mutex<Option<Watch>>,
    refusal: ArcSwapOption<Refusal>,
    scope_hint: ArcSwapOption<Vec<AuthorityScope>>,
    attempt: Mutex<RefreshAttempt>,
    availability: Arc<Availability>,
    // Cold job scheduling only. Ordinary registrations have no activation flag.
    // Dormant slots cannot run a factory or record any attempt/refusal.
    activation: Option<AtomicBool>,
    refresh: Box<Refresh<T>>,
}
pub(crate) struct Handle<T: SnapshotFacts> {
    slot: Arc<Slot<T>>,
}
impl<T: SnapshotFacts> Clone for Handle<T> {
    fn clone(&self) -> Self {
        self.slot.handles.fetch_add(1, Ordering::Relaxed);
        Self {
            slot: self.slot.clone(),
        }
    }
}
impl<T: SnapshotFacts> Drop for Handle<T> {
    fn drop(&mut self) {
        // The control worker may temporarily own an erased Slot Arc. The last
        // application handle must still revoke independently retained packet
        // metadata now, before that temporary worker ownership disappears.
        if self.slot.handles.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.slot.revoke("last-handle", None);
        }
    }
}
impl<T: SnapshotFacts> Handle<T> {
    pub(crate) fn changes(&self) -> event_listener::EventListener {
        self.slot
            .changed
            .get_or_init(event_listener::Event::new)
            .listen()
    }

    /// Fresh admission linearizes before a later invalidation. The retained
    /// snapshot's resource fences prevent that writer committing until IO joins.
    pub(crate) fn admit(&self) -> Result<Lease<T>> {
        self.admit_at(None)
    }
    pub(crate) fn admit_original(&self, stamp: Stamp) -> Result<Lease<T>> {
        self.admit_at(Some(stamp))
    }
    pub(crate) fn waiting_for_first_publication(&self) -> bool {
        self.slot.generation.load(Ordering::Acquire) == 0 && self.slot.refusal.load().is_none()
    }
    /// Lifetime observers need a definitive original refusal, not a fabricated
    /// retirement on refresh contention. This returns no new IO capability.
    pub(crate) fn observe(&self) -> Result<Lease<T>> {
        match self.admit() {
            Ok(lease) => Ok(lease),
            Err(error) => {
                if !self.slot.availability.current() {
                    return Err(error);
                }
                if let Some(refusal) = self.slot.refusal.load_full() {
                    if refusal.active.load(Ordering::Acquire) {
                        return Err(refusal.error.clone());
                    }
                }
                Err(error)
            }
        }
    }
    fn admit_at(&self, stamp: Option<Stamp>) -> Result<Lease<T>> {
        self.slot.availability.check()?;
        let generation = self.slot.publication.load_full().ok_or_else(busy)?;
        if stamp.is_some_and(|s| s.slot != self.slot.id || s.generation != generation.number)
            || !generation.current()
        {
            return Err(busy());
        }
        // Invalidation first revokes this exact object. No check-then-clone of
        // an unowned grant: the Arc already retains its complete Read interval.
        let lease = Lease {
            slot: self.slot.id,
            generation,
        };
        if !lease.current() {
            return Err(busy());
        }
        Ok(lease)
    }
}
fn busy() -> Error {
    Error::new(
        "authority-busy",
        "Current media authorization is being refreshed",
    )
}
fn intersects(left: &[AuthorityScope], right: &[AuthorityScope]) -> bool {
    // All stored hints and notification/probe inputs are normalized once.
    // Compare names without cloning their Strings for every slot/pair.
    left.iter().any(|a| right.contains(a))
}
trait ErasedSlot: Send + Sync {
    fn revoke(&self, reason: &'static str, scope: Option<&'static str>);
    fn revoke_refusal(&self);
    fn revoke_for(&self, scopes: &[AuthorityScope], reason: &'static str);
    fn published_scopes(&self) -> Option<Arc<Vec<AuthorityScope>>>;
    fn arm_lifetimes(&self, changed: &Arc<Event>) -> Option<Instant>;
    fn still_registered(&self) -> bool;
    fn refresh_if_missing(&self, registry: &Registry) {
        self.refresh_for(registry, false);
    }
    fn refresh_for(&self, registry: &Registry, requested: bool);
    // Off-media scheduling metadata only. The caller owns registry.control;
    // this never admits media, acquires SQL/files or retains a positive grant.
    fn publication_until(&self) -> Option<Instant>;
    fn refresh_at(&self, state: &Control, now: Instant) -> Option<Instant>;
    #[cfg(test)]
    fn refresh_ready(&self, state: &Control) -> bool {
        let now = Instant::now();
        self.refresh_at(state, now).is_some_and(|at| at <= now)
    }
}
impl<T: SnapshotFacts> ErasedSlot for Slot<T> {
    fn arm_lifetimes(&self, changed: &Arc<Event>) -> Option<Instant> {
        self.arm(changed)
    }
    fn still_registered(&self) -> bool {
        self.refresh_enabled.load(Ordering::Acquire) || self.publication.load().is_some()
    }

    fn revoke(&self, reason: &'static str, scope: Option<&'static str>) {
        if self.availability.stopped() {
            // The Handle may outlive its Registry. Never leave an old
            // unhinted attempt subscribed across watcher replacement.
            if let Ok(mut attempt) = self.attempt.lock() {
                attempt.release = None;
            }
        }
        let refused = self.refusal.swap(None);
        if let Some(refused) = &refused {
            refused.active.store(false, Ordering::Release);
        }
        if let Some(current) = self.publication.load_full() {
            current.epoch.revoke();
        }
        // Only control-plane callers remove publication. A media miss must not
        // unexpectedly become the last cached fence destructor on the hot path.
        let withdrawn = self.publication.swap(None);
        let had_publication = withdrawn.is_some();
        if let Some(generation) = withdrawn {
            let number = generation.number;
            drop(generation);
            trace_snapshot::<T>(self.id, number, "withdraw", reason, scope, None);
        }
        if had_publication || refused.is_some() {
            if let Some(changed) = self.changed.get() {
                changed.notify(usize::MAX);
            }
            if let Ok(mut attempt) = self.attempt.lock() {
                attempt.sequence = None;
            }
        }
    }
    fn revoke_refusal(&self) {
        // Failed projections did not prove a complete fenced footprint. A
        // state change anywhere invalidates this denial, not healthy disjoint
        // publications. Its next attempt must not inherit a cached sequence.
        if let Some(refused) = self.refusal.swap(None) {
            refused.active.store(false, Ordering::Release);
            if let Some(changed) = self.changed.get() {
                changed.notify(usize::MAX);
            }
            if let Ok(mut attempt) = self.attempt.lock() {
                attempt.sequence = None;
            }
        }
    }
    fn revoke_for(&self, scopes: &[AuthorityScope], reason: &'static str) {
        if let Some(hint) = self.scope_hint.load_full() {
            if let Some(cause) = scopes.iter().find(|scope| hint.contains(scope)) {
                self.revoke(reason, Some(cause.diagnostic_class()));
            }
        }
    }
    fn published_scopes(&self) -> Option<Arc<Vec<AuthorityScope>>> {
        // A dormant descriptor has neither a factory result nor a retained
        // Reader. Activation signals the watcher before any new projection.
        if self
            .activation
            .as_ref()
            .is_some_and(|armed| !armed.load(Ordering::Acquire))
        {
            return None;
        }
        if let Some(current) = self.publication.load_full() {
            if !current.current() {
                let reason = if Instant::now() >= current.epoch.until {
                    "deadline"
                } else if !current.epoch.availability.current() {
                    "runtime-unavailable"
                } else if current.epoch.is_revoked() {
                    "already-invalidated"
                } else {
                    "facts-no-longer-current"
                };
                // Do not pin the resource while revoking publication.
                drop(current);
                self.revoke(reason, None);
            }
        }
        // Names only, with no file/SQL/authority owner: keep watching an old
        // scope after withdrawal so a cross-process writer's release can wake
        // exactly one fresh projection of an otherwise unchanged route.
        self.scope_hint.load_full()
    }
    fn publication_until(&self) -> Option<Instant> {
        self.publication.load().as_ref().map(|g| g.epoch.until)
    }
    fn refresh_at(&self, state: &Control, now: Instant) -> Option<Instant> {
        if !self.refresh_enabled.load(Ordering::Acquire)
            || self
                .activation
                .as_ref()
                .is_some_and(|armed| !armed.load(Ordering::Acquire))
        {
            return None;
        }
        if self.handles.load(Ordering::Acquire) == 0
            || self.publication.load().is_some()
            || !self.availability.current()
            || state.external_failed
            || self
                .scope_hint
                .load_full()
                .is_some_and(|hint| state.blocks(&hint))
        {
            return None;
        }
        // Same control -> attempt order and predicate as the factory.
        self.attempt.lock().ok()?.ready(state, false).then_some(now)
    }
    fn refresh_for(&self, registry: &Registry, requested: bool) {
        if !self.refresh_enabled.load(Ordering::Acquire)
            || self
                .activation
                .as_ref()
                .is_some_and(|armed| !armed.load(Ordering::Acquire))
        {
            return;
        }
        if self.handles.load(Ordering::Acquire) == 0 || self.publication.load().is_some() {
            return;
        }
        if !registry.availability.current() {
            return;
        }
        let (sequence, owner_epoch) = {
            let Ok(state) = registry.control.lock() else {
                return;
            };
            if state.external_failed
                || self
                    .scope_hint
                    .load_full()
                    .is_some_and(|hint| state.blocks(&hint))
            {
                return;
            }
            // Keep the same control -> attempt order as writer invalidation;
            // never carry an attempt guard into a later control acquisition.
            let Ok(mut attempt) = self.attempt.lock() else {
                return;
            };
            if !attempt.ready(&state, requested) {
                return;
            }
            attempt.sequence = Some(state.sequence);
            attempt.owner_epoch = state.owner_epoch;
            attempt.transient = false;
            attempt.release = None;
            (state.sequence, state.owner_epoch)
        };
        // This closure must capture Weak<Store>, use the existing slow guarded
        // projection, and be bounded. Never capture its OwnedWatcher/runtime.
        // A worker can also lose a local Store lock or a membership
        // settlement. Arm that exact release while the attempt runs. An
        // explicit control caller retains its own recording scope.
        let refresh = || {
            if requested {
                ((self.refresh)(), crate::NativeRecoveryWait::default())
            } else {
                crate::Store::contended_attempt(|| (self.refresh)())
            }
        };
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let ((result, mut blocked), reason) =
            crate::authority_fences::media_unlock::observe(refresh);
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        let (result, mut blocked) = refresh();
        let prepared = match result {
            Ok(prepared) => prepared,
            Err(error) => {
                let transient = matches!(
                    error.code.as_str(),
                    "authority-busy" | "storage-unavailable"
                );
                // Capture refused admission even when no successful
                // projection has published a scope hint yet.
                #[cfg(any(target_os = "macos", target_os = "linux"))]
                let release = if let Some(reason) =
                    reason.filter(|_| transient && registry.manager.is_some())
                {
                    let mut watch = Watch::new(&registry.changed);
                    if let Err(error) = watch.arm_refusal(registry, reason) {
                        tracing::warn!(code = %error.code, "Media authority release observer unavailable");
                        registry.availability.stop();
                        registry.invalidate_all();
                        return;
                    }
                    Some(watch)
                } else {
                    None
                };
                #[cfg(not(any(target_os = "macos", target_os = "linux")))]
                let release: Option<Watch> = None;
                let release = release.or_else(|| {
                    if !transient || !blocked.blocked() {
                        return None;
                    }
                    let mut watch = Watch::new(&registry.changed);
                    watch.listen(async move { blocked.released().await });
                    Some(watch)
                });
                if let Ok(mut attempt) = self.attempt.lock() {
                    if registry.stopped()
                        || attempt.sequence != Some(sequence)
                        || attempt.owner_epoch != owner_epoch
                    {
                        return;
                    }
                    attempt.definitive = !transient;
                    attempt.transient = transient;
                    attempt.release = release;
                }
                if !transient {
                    if let Ok(state) = registry.control.lock() {
                        if self.refresh_enabled.load(Ordering::Acquire)
                            && self.handles.load(Ordering::Acquire) > 0
                            && self.publication.load().is_none()
                            && state.sequence == sequence
                            && state.writers.is_empty()
                            && !state.external_busy()
                            && registry.availability.current()
                        {
                            self.refusal.store(Some(Arc::new(Refusal {
                                error,
                                active: AtomicBool::new(true),
                            })));
                            if let Some(changed) = self.changed.get() {
                                changed.notify(usize::MAX);
                            }
                        }
                    }
                }
                return;
            }
        };
        if Instant::now() >= prepared.until || !prepared.facts.current() {
            return;
        }
        let Ok(state) = registry.control.lock() else {
            return;
        };
        if !self.refresh_enabled.load(Ordering::Acquire)
            || self.handles.load(Ordering::Acquire) == 0
            || self.publication.load().is_some()
            || state.blocks(&prepared.scopes)
            || !registry.availability.current()
        {
            return;
        }
        let previous = self.generation.load(Ordering::Acquire);
        let Some(number) = previous.checked_add(1) else {
            return;
        };
        if let Ok(mut attempt) = self.attempt.lock() {
            attempt.definitive = false;
        }
        self.scope_hint
            .store(Some(Arc::new(prepared.scopes.to_vec())));
        let epoch = Epoch {
            availability: self.availability.clone(),
            state: Arc::new(AtomicU64::new(OPEN_EPOCH)),
            owner_retired: None,
            until: prepared.until,
            #[cfg(test)]
            first_revocation: Arc::new(std::sync::OnceLock::new()),
        };
        let next = Arc::new(Generation {
            number,
            prepared,
            epoch,
        });
        // Prepared retains its complete actual Read fences through publication.
        // The same control mutex orders this exact-scope check against local
        // writer notification. A disjoint writer/sequence change cannot make
        // these fenced facts stale; unknown-footprint failures stay global.
        let route = if snapshot_tracing_enabled() {
            next.prepared
                .facts
                .diagnostic_route()
                .map(|(target, source)| (target.to_owned(), source.map(str::to_owned)))
        } else {
            None
        };
        self.publication.store(Some(next));
        self.generation.store(number, Ordering::Release);
        drop(state);
        if let Some(changed) = self.changed.get() {
            changed.notify(usize::MAX);
        }
        let reason = if previous == 0 {
            "initial"
        } else {
            "refreshed"
        };
        trace_snapshot::<T>(
            self.id,
            number,
            "publish",
            reason,
            None,
            route
                .as_ref()
                .map(|(target, source)| (target.as_str(), source.as_deref())),
        );
    }
}
impl<T: SnapshotFacts> Drop for Slot<T> {
    fn drop(&mut self) {
        self.revoke("slot-drop", None);
    }
}

// This trace runs only on the publication and withdrawal paths. Packet
// admission performs no formatting, timing, locking or extra lookup for it.
fn trace_snapshot<T>(
    slot: u64,
    generation: u64,
    event: &'static str,
    reason: &'static str,
    scope_class: Option<&'static str>,
    route: Option<(&str, Option<&str>)>,
) {
    const MAX_EVENTS: usize = 8192;
    static TRACED: AtomicUsize = AtomicUsize::new(0);
    if snapshot_tracing_enabled()
        && TRACED
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |events| {
                (events < MAX_EVENTS).then_some(events + 1)
            })
            .is_ok()
    {
        tracing::debug!(target: "connect_store::snapshot_lifecycle",
            slot, generation, event, reason, scope_class = scope_class.unwrap_or("none"),
            route_target = route.map(|(target, _)| target),
            route_source = route.and_then(|(_, source)| source), facts_type = std::any::type_name::<T>(), "Media authorization publication");
    }
}
fn snapshot_tracing_enabled() -> bool {
    tracing::enabled!(target: "connect_store::snapshot_lifecycle", tracing::Level::DEBUG)
}
struct Pending {
    id: u64,
    scopes: Vec<AuthorityScope>,
    // Only present when an assistant metadata wait keeps publication
    // suspended after dropping the admission file.
    retry: Option<crate::runtime_membership::Generation>,
}
struct Control {
    assistants: assistant_reads::Readers,
    slots: Vec<Weak<dyn ErasedSlot>>,
    writers: Vec<Pending>,
    next_writer: u64,
    sequence: u64,
    owner_epoch: u64,
    refresh_cursor: usize,
    external_scopes: Vec<AuthorityScope>,
    external_failed: bool,
}
impl Control {
    fn external_busy(&self) -> bool {
        self.external_failed || !self.external_scopes.is_empty()
    }
    fn blocks(&self, scopes: &[AuthorityScope]) -> bool {
        self.external_failed
            || intersects(&self.external_scopes, scopes)
            || self
                .writers
                .iter()
                .any(|writer| intersects(&writer.scopes, scopes))
    }
}
mod registration;
mod session_owners;

pub(crate) struct Registry {
    pub(crate) endpoints: crate::endpoint_directory::Index,
    pub(crate) session_owners: session_owners::Index,
    pub(crate) established: established::Index,
    control: registration::Lock,
    changed: Arc<Event>,
    probe: Box<Probe>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    manager: Option<Weak<crate::authority_fences::Manager>>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    unlocks: Arc<crate::authority_fences::media_unlock::Unlocks>,
    availability: Arc<Availability>,
    watcher_started: AtomicBool,
    #[cfg(feature = "test-support")]
    worker_pause: Mutex<Option<Arc<watcher_pause::State>>>,
    #[cfg(test)]
    original_idle_waits: AtomicUsize,
    #[cfg(test)]
    wait_started: Event,
}
impl Registry {
    // Existing synthetic kernel-probe controls retain their explicit Busy
    // meaning. Production Manager composition uses the typed observer below.
    #[cfg(test)]
    pub(crate) fn new(
        probe: impl Fn(&[AuthorityScope]) -> Result<()> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Self::new_with_probe(None, Arc::default(), move |scopes| match probe(scopes) {
            Ok(()) => Ok(ProbeObservation::Clear),
            Err(error) if error.code == "authority-busy" => Ok(ProbeObservation::Blocked),
            Err(error) => Err(error),
        })
    }
    pub(crate) fn new_with_probe(
        manager: Option<Weak<crate::authority_fences::Manager>>,
        changed: Arc<Event>,
        probe: impl Fn(&[AuthorityScope]) -> Result<ProbeObservation> + Send + Sync + 'static,
    ) -> Arc<Self> {
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        let _ = manager;
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let unlocks = manager
            .as_ref()
            .and_then(Weak::upgrade)
            .map(|owner| owner.media_unlocks.clone())
            .unwrap_or_default();
        let mut session_owners = session_owners::Index::default();
        session_owners.changed = changed;
        Arc::new(Self {
            endpoints: Default::default(),
            changed: session_owners.changed.clone(),
            session_owners,
            established: Default::default(),
            control: registration::Lock::new(Control {
                assistants: Default::default(),
                slots: Vec::new(),
                writers: Vec::new(),
                next_writer: 0,
                sequence: 0,
                owner_epoch: 0,
                refresh_cursor: 0,
                external_scopes: Vec::new(),
                external_failed: false,
            }),
            probe: Box::new(probe),
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            manager,
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            unlocks,
            availability: Arc::new(Availability(AtomicU8::new(DISABLED))),
            watcher_started: AtomicBool::new(false),
            #[cfg(feature = "test-support")]
            worker_pause: Mutex::new(None),
            #[cfg(test)]
            original_idle_waits: AtomicUsize::new(0),
            #[cfg(test)]
            wait_started: Event::new(),
        })
    }
    pub(crate) fn established_epoch(
        &self,
        until: Instant,
        owner_retired: Arc<AtomicBool>,
    ) -> Result<Epoch> {
        self.availability.check()?;
        if Instant::now() >= until || owner_retired.load(Ordering::Acquire) {
            return Err(Error::forbidden());
        }
        Ok(Epoch {
            state: Arc::new(AtomicU64::new(OPEN_EPOCH)),
            owner_retired: Some(owner_retired),
            availability: self.availability.clone(),
            until,
            #[cfg(test)]
            first_revocation: Arc::new(std::sync::OnceLock::new()),
        })
    }

    /// Call only after the persistent coordinated-writer boundary is verified.
    /// Merely registering SQLite functions is not that proof.
    pub(crate) fn enable_after_writer_boundary(&self) -> Result<()> {
        if self.availability.stopped() || !self.watcher_started.load(Ordering::Acquire) {
            return Err(Error::forbidden());
        }
        self.availability.enable()?;
        self.changed.notify(usize::MAX);
        Ok(())
    }
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub(crate) fn watching(&self) -> bool {
        self.watcher_started.load(Ordering::Acquire) && !self.stopped()
    }
    pub(crate) fn stopped(&self) -> bool {
        self.availability.stopped()
    }
    pub(crate) fn register<T: SnapshotFacts>(
        self: &Arc<Self>,
        refresh: impl Fn() -> Result<Prepared<T>> + Send + Sync + 'static,
    ) -> Result<Handle<T>> {
        self.register_with_hints(&[], refresh)
    }
    pub(crate) fn register_with_hints<T: SnapshotFacts>(
        self: &Arc<Self>,
        hints: &[AuthorityScope],
        refresh: impl Fn() -> Result<Prepared<T>> + Send + Sync + 'static,
    ) -> Result<Handle<T>> {
        self.register_impl(hints, refresh, false, false)
    }
    pub(crate) fn try_register_with_hints<T: SnapshotFacts>(
        self: &Arc<Self>,
        hints: &[AuthorityScope],
        refresh: impl Fn() -> Result<Prepared<T>> + Send + Sync + 'static,
    ) -> Result<Handle<T>> {
        self.register_impl(hints, refresh, true, false)
    }
    /// Allocate only a cold job descriptor. No factory, authority, or attempt
    /// exists until the same registry activates this exact retained handle.
    pub(crate) fn try_register_dormant_with_hints<T: SnapshotFacts>(
        self: &Arc<Self>,
        hints: &[AuthorityScope],
        refresh: impl Fn() -> Result<Prepared<T>> + Send + Sync + 'static,
    ) -> Result<Handle<T>> {
        self.register_impl(hints, refresh, true, true)
    }
    /// Scheduling only, off media. The caller must establish its actual phase;
    /// every factory/admission still independently checks current authority.
    pub(crate) fn try_activate_dormant<T: SnapshotFacts>(&self, handle: &Handle<T>) -> Result<()> {
        if !Arc::ptr_eq(&self.availability, &handle.slot.availability) {
            return Err(Error::forbidden());
        }
        let armed = handle
            .slot
            .activation
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        let state = self.control.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => busy(),
            std::sync::TryLockError::Poisoned(_) => Error::storage(),
        })?;
        self.availability.check()?;
        // Same mutex as the worker work predicate. One-way state
        // never clears a refusal, changes generation, or renews a queued stamp.
        let first = !armed.swap(true, Ordering::AcqRel);
        drop(state);
        if first {
            self.changed.notify(usize::MAX);
        }
        Ok(())
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn with_registration_control_held_for_test<T>(
        &self,
        hold: impl FnOnce() -> T,
    ) -> Result<T> {
        let _guard = self.control.lock().map_err(|_| Error::storage())?;
        if !matches!(
            self.control.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ) {
            return Err(Error::storage());
        }
        Ok(hold())
    }
    fn register_impl<T: SnapshotFacts>(
        self: &Arc<Self>,
        hints: &[AuthorityScope],
        refresh: impl Fn() -> Result<Prepared<T>> + Send + Sync + 'static,
        immediate: bool,
        dormant: bool,
    ) -> Result<Handle<T>> {
        #[cfg(feature = "test-support")]
        crate::Store::note_packet_registration_for_test();
        if self.stopped() {
            return Err(Error::forbidden());
        }
        let hints = AuthorityScope::merged(
            &hints
                .iter()
                .map(AuthorityScope::read_scope)
                .collect::<Vec<_>>(),
        )?;
        let id = NEXT_SLOT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::storage())?;
        let slot = Arc::new(Slot {
            id,
            vacancy: Default::default(),
            changed: std::sync::OnceLock::new(),
            handles: AtomicUsize::new(1),
            generation: AtomicU64::new(0),
            refresh_enabled: AtomicBool::new(true),
            publication: ArcSwapOption::empty(),
            events: Mutex::new(None),
            refusal: ArcSwapOption::empty(),
            scope_hint: ArcSwapOption::new((!hints.is_empty()).then(|| Arc::new(hints))),
            attempt: Mutex::new(RefreshAttempt {
                sequence: None,
                transient: false,
                definitive: false,
                owner_epoch: 0,
                release: None,
            }),
            availability: self.availability.clone(),
            activation: dormant.then(|| AtomicBool::new(false)),
            refresh: Box::new(refresh),
        });
        let erased: Arc<dyn ErasedSlot> = slot.clone();
        let mut state = if immediate {
            self.control.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => busy(),
                std::sync::TryLockError::Poisoned(_) => Error::storage(),
            })?
        } else {
            self.control.lock().map_err(|_| Error::storage())?
        };
        let seen = self.control.vacated.seen();
        state.slots.retain(|s| s.strong_count() > 0);
        if state.slots.len() >= MAX_PUBLICATIONS {
            crate::release_wait::note_expired(&self.control.vacated, seen);
            return Err(Error::new(
                "capacity-exceeded",
                "Media snapshot publication capacity exceeded",
            ));
        }
        state.slots.push(Arc::downgrade(&erased));
        slot.vacancy
            .get_or_init(|| crate::wake::Released(self.control.vacated.clone()));
        drop(state);
        self.changed.notify(usize::MAX);
        Ok(Handle { slot })
    }
    /// One control-plane refresh, never called by packet admission. The
    /// original factory owns all SQL/file work outside Registry/map locks.
    /// Success is an observation only; subsequent IO must still admit normally.
    pub(crate) fn try_prepare_current<T: SnapshotFacts>(&self, handle: &Handle<T>) -> Result<()> {
        if !Arc::ptr_eq(&self.availability, &handle.slot.availability) {
            return Err(Error::forbidden());
        }
        self.availability.check()?;
        // Off-media expiry/owner retirement only. Never refresh an old queued
        // stamp or retain the temporary admission beyond this control call.
        drop(handle.slot.published_scopes());
        if handle.admit().is_ok() {
            return Ok(());
        }
        // A new control request may try an unattributed transient once.
        // Packet admission and stale original stamps never take this path.
        handle.slot.refresh_for(self, true);
        // An off-worker attempt can install a new scope or release latch
        // while the watcher is parked without any probe deadline.
        self.changed.notify(usize::MAX);
        drop(handle.observe()?);
        Ok(())
    }

    /// Retain the already-published, originally fenced proof during a
    /// committed route's ordinary enrollment. Stop refilling the old slot
    /// without withdrawing its valid packets or changing its original expiry.
    pub(crate) fn try_stop_refresh<T: SnapshotFacts>(&self, handle: &Handle<T>) -> Result<()> {
        if !Arc::ptr_eq(&self.availability, &handle.slot.availability) {
            return Err(Error::forbidden());
        }
        let state = self.control.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => busy(),
            std::sync::TryLockError::Poisoned(_) => Error::storage(),
        })?;
        self.availability.check()?;
        handle.slot.refresh_enabled.store(false, Ordering::Release);
        drop(state);
        self.changed.notify(usize::MAX);
        Ok(())
    }

    /// Exclude publication before a writer waits for the resource fence. Retain
    /// the notice until the original Write interval and SQL outcome have ended.
    pub(crate) fn before_write(
        self: &Arc<Self>,
        scopes: &[AuthorityScope],
    ) -> Result<WriterNotice> {
        // Notification names only. Actual Manager Write proofs are untouched.
        let scopes = AuthorityScope::merged(
            &scopes
                .iter()
                .map(AuthorityScope::read_scope)
                .collect::<Vec<_>>(),
        )?;
        let mut state = self.control.lock().map_err(|_| Error::storage())?;
        if state.writers.len() >= MAX_WRITERS {
            return Err(Error::new(
                "capacity-exceeded",
                "Media writer notification capacity exceeded",
            ));
        }
        state.next_writer = state
            .next_writer
            .checked_add(1)
            .ok_or_else(Error::storage)?;
        state.sequence = state.sequence.checked_add(1).ok_or_else(Error::storage)?;
        let id = state.next_writer;
        state.slots.retain(|s| s.strong_count() > 0);
        for slot in state.slots.iter().filter_map(Weak::upgrade) {
            slot.revoke_refusal();
            slot.revoke_for(&scopes, "local-writer");
        }
        let mut assistant_wake = crate::runtime_membership::Withdrawals::default();
        state.assistants.yield_to(&scopes, &mut assistant_wake);
        state.writers.push(Pending {
            id,
            scopes,
            retry: None,
        });
        drop(state);
        drop(assistant_wake);
        self.changed.notify(usize::MAX);
        Ok(WriterNotice {
            registry: Arc::downgrade(self),
            id,
        })
    }
    /// Promotion from a standalone owner changes the eligibility predicate
    /// for already published standalone replacement preparations.
    pub(crate) fn owner_changed(&self) {
        // Record a promotion even if it raced an in-flight factory. Healthy
        // publications and attributed blockers retain their exact lifetimes.
        if let Ok(mut state) = self.control.lock() {
            state.owner_epoch = state.owner_epoch.saturating_add(1);
        } else {
            self.availability.disable();
        }
        self.changed.notify(usize::MAX);
    }
    /// A refused route is asked for again after the next writer. A committed
    /// device move changes who may be heard without one, so it says so here.
    /// Routes that are published stay as they are.
    pub(crate) fn reconsider_refusals(&self) {
        if let Ok(mut state) = self.control.lock() {
            state.sequence = state.sequence.saturating_add(1);
            for slot in state.slots.iter().filter_map(Weak::upgrade) {
                slot.revoke_refusal();
            }
        } else {
            self.availability.disable();
        }
        self.changed.notify(usize::MAX);
    }
    pub(crate) fn invalidate_all(&self) {
        self.availability.disable();
        let mut assistant_wake = crate::runtime_membership::Withdrawals::default();
        if let Ok(mut state) = self.control.lock() {
            state.assistants.drain(&mut assistant_wake);
            state.sequence = state.sequence.saturating_add(1);
            for slot in state.slots.iter().filter_map(Weak::upgrade) {
                slot.revoke("registry-invalidated", None);
            }
        }
        self.changed.notify(usize::MAX);
    }
    // Observe the original lock, even when the aggregate probe failed
    // half-way through admission. Failed metadata lookups already carry
    // the release event. Reader publication collisions have already seen a
    // newer shard and need one fresh turn without waiting for a future event.
    fn probe_scopes(
        &self,
        scopes: &[AuthorityScope],
        _pending: &mut Watch,
    ) -> Result<ProbeObservation> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if self.manager.is_some() {
            let (result, reason) =
                crate::authority_fences::media_unlock::observe(|| (self.probe)(scopes));
            let observation = result?;
            match observation {
                ProbeObservation::Clear => {}
                ProbeObservation::Deferred => {
                    if let Some(reason) = reason {
                        _pending.arm_refusal(self, reason)?;
                    } else {
                        // A newer Reader shard warrants a probe turn only.
                        self.changed.notify(usize::MAX);
                    }
                }
                ProbeObservation::Blocked if scopes.len() == 1 => {
                    _pending.arm_refusal(self, reason.ok_or_else(Error::storage)?)?;
                }
                ProbeObservation::Blocked => {} // identify each blocked file below
            }
            return Ok(observation);
        }
        (self.probe)(scopes)
    }

    // None means this whole observation is inconclusive. Preserve previous
    // blocked scopes/failure knowledge; never clear them from partial evidence.
    fn blocked_external_scopes(
        &self,
        scopes: &[AuthorityScope],
        pending: &mut Watch,
    ) -> Result<Option<Vec<AuthorityScope>>> {
        let scopes = AuthorityScope::merged(scopes)?;
        if scopes.is_empty() {
            return Ok(Some(Vec::new()));
        }
        match self.probe_scopes(&scopes, pending)? {
            ProbeObservation::Clear => return Ok(Some(Vec::new())),
            ProbeObservation::Deferred => return Ok(None),
            ProbeObservation::Blocked if scopes.len() == 1 => return Ok(Some(scopes)),
            ProbeObservation::Blocked => {}
        }
        let mut blocked = Vec::new();
        for scope in scopes {
            match self.probe_scopes(std::slice::from_ref(&scope), pending)? {
                ProbeObservation::Clear => {}
                ProbeObservation::Blocked => blocked.push(scope),
                ProbeObservation::Deferred => return Ok(None),
            }
        }
        Ok(Some(blocked))
    }
    pub(crate) fn start_watcher(self: &Arc<Self>, interval: Duration) -> Result<OwnedWatcher> {
        if self.stopped()
            || self
                .watcher_started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return Err(Error::forbidden());
        }
        // Arm before the first live publication. A missing or unusable
        // transport on a qualified platform cannot safely be bypassed.
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let waiter = match &self.manager {
            Some(manager) => {
                let armed = manager
                    .upgrade()
                    .ok_or_else(Error::storage)
                    .and_then(|manager| {
                        crate::authority_fences::media_wake::Waiter::new(&manager).map_err(
                            |error| {
                                tracing::warn!(?error, "Media wake transport unavailable");
                                Error::storage()
                            },
                        )
                    });
                match armed {
                    Ok(waiter) => Some(waiter),
                    Err(error) => {
                        self.availability.stop();
                        self.invalidate_all();
                        return Err(error);
                    }
                }
            }
            None => None, // synthetic probes only
        };
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let _ = interval;
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        let interval = interval.clamp(Duration::from_millis(1), Duration::from_millis(20));
        let registry = self.clone();
        let thread = match std::thread::Builder::new()
            .name("connect-media-auth".into())
            .spawn(move || {
                let _exit = WatcherExit(registry.clone());
                while !registry.stopped() {
                    // Listen before sampling either index. Registration, writer
                    // release, shutdown and an earlier expiry all survive a race
                    // with the probe or any of the bounded refresh factories.
                    let changed = registry.changed.listen();
                    #[cfg(any(target_os = "macos", target_os = "linux"))]
                    if registry.unlocks.failed() {
                        return;
                    }
                    let Ok(owner_due) = registry.session_owners.reclaim_and_next() else {
                        return; // WatcherExit invalidates every existing epoch.
                    };
                    #[cfg(feature = "test-support")]
                    let worker_pause = registry.take_worker_pause_for_test();
                    let slots = match registry.control.lock() {
                        Ok(mut state) => {
                            let mut slots = Vec::with_capacity(state.slots.len());
                            state.slots.retain(|weak| {
                                let Some(slot) =
                                    weak.upgrade().filter(|slot| slot.still_registered())
                                else {
                                    return false;
                                };
                                slots.push(slot);
                                true
                            });
                            slots
                        }
                        Err(_) => {
                            registry.availability.stop();
                            registry.invalidate_all();
                            return;
                        }
                    };
                    // One off-media fence probe per unique Read scope, before
                    // any SQL refresh. A busy coordinated cross-process writer
                    // invalidates publication, then waits only for actual IO.
                    let scopes = slots
                        .iter()
                        .filter_map(|slot| slot.published_scopes())
                        .flat_map(|scopes| scopes.to_vec())
                        .collect::<Vec<_>>();
                    let mut pending = Watch::new(&registry.changed);
                    let blocked = registry.blocked_external_scopes(&scopes, &mut pending);
                    let deferred = matches!(&blocked, Ok(None));
                    if !deferred {
                        let mut assistant_wake = crate::runtime_membership::Withdrawals::default();
                        let Ok(mut state) = registry.control.lock() else {
                            return;
                        };
                        let (external_scopes, external_failed) = match &blocked {
                            Ok(Some(scopes)) => (scopes.as_slice(), false),
                            Ok(None) => unreachable!("deferred observation handled above"),
                            Err(_) => (&[][..], true),
                        };
                        // A scope-set change matters even when both probes are
                        // busy: an opaque failed derivation may depend on either.
                        if state.external_scopes.as_slice() != external_scopes
                            || state.external_failed != external_failed
                        {
                            if external_failed {
                                state.assistants.drain(&mut assistant_wake);
                            } else {
                                state
                                    .assistants
                                    .yield_to(external_scopes, &mut assistant_wake);
                            }
                            state.external_scopes = external_scopes.to_vec();
                            state.external_failed = external_failed;
                            state.sequence = state.sequence.saturating_add(1);
                            for slot in state.slots.iter().filter_map(Weak::upgrade) {
                                slot.revoke_refusal();
                            }
                        }
                    }
                    match &blocked {
                        Ok(Some(scopes)) if !scopes.is_empty() => {
                            for slot in &slots {
                                slot.revoke_for(scopes, "external-writer");
                            }
                        }
                        Ok(_) => {}
                        Err(_) => {
                            // Namespace/storage/owner failure is not a narrow
                            // busy scope. Preserve the original global refusal.
                            for slot in &slots {
                                slot.revoke("external-probe-failed", None);
                            }
                        }
                    }
                    // Bound new/invalidated refresh work between writer-intent
                    // probes. Factories retain their own existing short cutoff;
                    // no callback may perform an unbounded wait or network IO.
                    #[cfg(feature = "test-support")]
                    registry.pause_worker_turn_for_test(
                        worker_pause,
                        !scopes.is_empty()
                            && matches!(&blocked, Ok(Some(scopes)) if scopes.is_empty()),
                        blocked.is_err(),
                    );
                    #[cfg(any(target_os = "macos", target_os = "linux"))]
                    if let (Err(error), Some(_)) = (&blocked, &waiter) {
                        tracing::warn!(code = %error.code, "Media authority probe failed");
                        return; // a lost installed observer cannot authorize recovery
                    }
                    let cursor = match registry.control.lock() {
                        Ok(mut state) => {
                            let cursor = state.refresh_cursor;
                            state.refresh_cursor = cursor.wrapping_add(MAX_REFRESH_PER_TURN);
                            cursor
                        }
                        Err(_) => return,
                    };
                    // An inconclusive turn neither publishes nor renews any
                    // factory result. Existing publication still owns its real
                    // kernel Readers; expiry/cancellation remain immediate.
                    if !deferred && !slots.is_empty() {
                        for offset in 0..slots.len().min(MAX_REFRESH_PER_TURN) {
                            if registry.stopped() {
                                break;
                            }
                            slots[(cursor.wrapping_add(offset)) % slots.len()]
                                .refresh_if_missing(&registry);
                        }
                    }
                    let lifetime_due = slots
                        .iter()
                        .filter_map(|slot| slot.arm_lifetimes(&registry.changed))
                        .min();
                    let Ok(state) = registry.control.lock() else {
                        registry.availability.stop();
                        registry.invalidate_all();
                        return;
                    };
                    if registry.stopped() {
                        break;
                    }
                    // In installed macOS and Linux profiles, both a deferred
                    // observation and a blocked writer have release events.
                    // No independent deadline can renew their authority.
                    let now = Instant::now();
                    let mut due = owner_due.into_iter().chain(lifetime_due).min();
                    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
                    if !scopes.is_empty() {
                        let retry = now + interval;
                        due = Some(due.map_or(retry, |at| at.min(retry)));
                    }
                    for slot in state.slots.iter().filter_map(Weak::upgrade) {
                        let wake = match slot.publication_until() {
                            #[cfg(not(any(target_os = "macos", target_os = "linux")))]
                            Some(expiry) => Some(expiry.min(now + interval)),
                            #[cfg(any(target_os = "macos", target_os = "linux"))]
                            Some(expiry) => Some(expiry),
                            None if deferred => None,
                            None => slot.refresh_at(&state, now),
                        };
                        if let Some(at) = wake {
                            due = Some(due.map_or(at, |prior| prior.min(at)));
                            if at <= now {
                                break;
                            }
                        }
                    }
                    drop(state);
                    // Never extend an erased Slot's lifetime across a wait.
                    drop(slots);
                    if due.is_some_and(|at| at <= now) {
                        continue;
                    }
                    #[cfg(test)]
                    {
                        registry.original_idle_waits.fetch_add(1, Ordering::Relaxed);
                        registry.wait_started.notify(usize::MAX);
                    }
                    #[cfg(any(target_os = "macos", target_os = "linux"))]
                    if let Some(waiter) = &waiter {
                        if waiter.wait(changed, due).is_err() {
                            return; // invalidate all epochs on observer loss
                        }
                        continue;
                    }
                    match due {
                        Some(at) => {
                            let _ = changed.wait_deadline(at);
                        }
                        None => changed.wait(),
                    }
                }
            }) {
            Ok(thread) => thread,
            Err(_) => {
                self.watcher_started.store(false, Ordering::Release);
                return Err(Error::storage());
            }
        };
        Ok(OwnedWatcher {
            registry: self.clone(),
            thread: Some(thread),
        })
    }
}
impl Drop for Registry {
    fn drop(&mut self) {
        self.availability.dropped();
        let state = self
            .control
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for slot in state.slots.iter().filter_map(Weak::upgrade) {
            slot.revoke("registry-drop", None);
        }
    }
}
impl crate::RuntimeRetirementSignal for Registry {
    fn retire(&self) {
        self.availability.stop();
        self.invalidate_all();
    }
}
struct WatcherExit(Arc<Registry>);
impl Drop for WatcherExit {
    fn drop(&mut self) {
        self.0.availability.stop();
        self.0.invalidate_all();
    }
}
/// Separate service-runtime custody prevents Store refresh callbacks from
/// dropping/joining their own worker when a temporary upgraded Store Arc ends.
pub struct OwnedWatcher {
    registry: Arc<Registry>,
    thread: Option<JoinHandle<()>>,
}
impl OwnedWatcher {
    pub fn shutdown(&mut self) -> Result<()> {
        self.registry.availability.stop();
        self.registry.invalidate_all();
        self.registry.changed.notify(usize::MAX);
        if let Some(thread) = self.thread.take() {
            thread.join().map_err(|_| Error::storage())?;
        }
        Ok(())
    }
}
impl Drop for OwnedWatcher {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}
pub(crate) struct WriterNotice {
    registry: Weak<Registry>,
    id: u64,
}
impl WriterNotice {
    /// The locks whose readers this request asks to let go.
    pub(crate) fn scopes(&self) -> Vec<AuthorityScope> {
        let Some(registry) = self.registry.upgrade() else {
            return Vec::new();
        };
        let Ok(state) = registry.control.lock() else {
            return Vec::new();
        };
        state
            .writers
            .iter()
            .find(|pending| pending.id == self.id)
            .map(|pending| pending.scopes.clone())
            .unwrap_or_default()
    }
    /// Called while the writer still owns admission. A late reader must
    /// await this notice once instead of repeatedly yielding to it.
    pub(crate) fn defer_for_retry(self) -> Self {
        if let Some(registry) = self.registry.upgrade() {
            if let Ok(mut state) = registry.control.lock() {
                if let Some(pending) = state.writers.iter_mut().find(|p| p.id == self.id) {
                    pending.retry = Some(crate::runtime_membership::Generation::default());
                }
            }
        }
        self
    }
}
impl Drop for WriterNotice {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let mut wake = crate::runtime_membership::Withdrawals::default();
            if let Ok(mut state) = registry.control.lock() {
                state.writers.retain(|p| {
                    if p.id == self.id {
                        if let Some(retry) = &p.retry {
                            wake.invalidate(retry);
                        }
                        false
                    } else {
                        true
                    }
                });
                state.sequence = state.sequence.saturating_add(1);
            } else {
                registry.availability.disable();
            }
            registry.changed.notify(usize::MAX);
        }
    }
}

#[cfg(test)]
mod tests;
