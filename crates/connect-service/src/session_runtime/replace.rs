//! D6: `connection.replace` owned by the Session runtime.
//!
//! Admission, authorization, capture, preparation, the cut and old-receiver
//! retirement are decided in memory by the owner. The only durable writes go
//! through [`DurableSink`]: the accepted record (the owner's `RecordIntent`),
//! a Committing attempt immediately before the signed takeover is sent to the
//! devices, and the finished record with its journal entries (the owner's
//! `Settle`). Status reports the move done only once that finish committed.
//!
//! Authorization is granted from owner state at admission. One fresh durable
//! check runs at the switch, and only when the credential may have been
//! revoked by another process ([`ReplaceGrant::revocable_elsewhere`]).
use super::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableKeys, DurableRecord, DurableSink,
    DurableState, ExternalAttempt, Finish, JournalNote, OperationKey,
};
use super::{Admitted, Carriers, DurableOutcome, SessionRuntime};
use connect_session_runtime::capacity::{Budget, CapacityLedger, Scope, Units};
use connect_session_runtime::{
    ConnectionId, CutOutcome, CutPlan, Effect, MoveError, MoveRequest, MoveVariant, OriginalId,
    ParticipantId, ReceiptState, SlotRef, TenantId, TrackKey,
};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock, Weak};

/// Media and notification work, carried by the rvoip adapter
/// (`connect_media::replace`, the step-C interface): it takes the owner's
/// [`ReplaceLive`] snapshot and returns [`MediaEffect`]s instead of touching
/// the Store.
pub(crate) use connect_media::replace::ReplaceMedia;
use connect_media::replace::{
    FinishOutcome, LiveGenerations, MediaEffect, OwnerEvent, OwnerEvents, ReplaceLive,
};

/// The one fresh durable permission check at the switch.
pub(crate) trait FreshAuthority: Send + Sync + 'static {
    fn still_authorized(&self, credential: &str) -> bool;
}

/// The journal and receipt budgets a tenant's admissions are checked
/// against, as the service knows them (no storage read on the live path).
pub(crate) trait CapacityBudgets: Send + Sync + 'static {
    /// `(journal, receipts)`.
    fn budgets(&self, tenant: &TenantId) -> (Budget, Budget);
}

/// Fixed budgets, for tests and single-tenant installations.
pub(crate) struct FixedBudgets {
    pub(crate) journal: Budget,
    pub(crate) receipts: Budget,
}

impl CapacityBudgets for FixedBudgets {
    fn budgets(&self, _tenant: &TenantId) -> (Budget, Budget) {
        (self.journal, self.receipts)
    }
}

/// What the service already holds in memory about the submitter.
#[derive(Clone, Debug)]
pub(crate) struct ReplaceGrant {
    pub(crate) credential: String,
    /// The authenticated identity.
    pub(crate) identity: String,
    /// The credential's scope includes `connection.replace`.
    pub(crate) may_replace: bool,
    /// The identity that owns the participant being moved.
    pub(crate) participant_identity: String,
    /// The identity that owns the target endpoint.
    pub(crate) target_identity: String,
    /// Another process may revoke this credential (shared installation).
    pub(crate) revocable_elsewhere: bool,
    /// The identity's durable keys, carried by its credential binding.
    pub(crate) keys: DurableKeys,
}

#[derive(Clone, Debug)]
pub(crate) struct ReplaceSubmit {
    pub(crate) key: OperationKey,
    pub(crate) digest: String,
    pub(crate) conversation: String,
    pub(crate) session: String,
    pub(crate) participant: ParticipantId,
    pub(crate) old: ConnectionId,
    pub(crate) new: ConnectionId,
    pub(crate) required: Vec<TrackKey>,
    /// Milliseconds from now.
    pub(crate) within: u64,
    /// Participant identities that receive the finished journal entry.
    pub(crate) recipients: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReplaceRefusal {
    Forbidden,
    Conflict,
    Busy,
    Invalid,
    Stopped,
    /// The capacity reservation for the replace's terminal facts does not fit.
    Capacity,
}

/// The status a client may see.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReplaceStatus {
    Accepted,
    Preparing,
    /// The switch is decided or applied; the finish has not committed yet.
    Committing,
    /// A cancel was requested and the finish has not committed. Never
    /// reported as cancelled: only the committed finish record says that.
    CancelRequested,
    Finished(DurableRecord),
}

struct Live {
    record: AcceptRecord,
    credential: String,
    fresh_at_switch: bool,
    recipients: Vec<String>,
    accepted: Option<AcceptedRef>,
    /// The durable store already held this command (for example from before
    /// a restart). The live move is cancelled and this record answers.
    replayed: Option<DurableRecord>,
    finished: Option<DurableRecord>,
    result_json: Option<String>,
    /// In memory only: the cancel decision itself is never written.
    cancel_requested: bool,
    /// A finish attempt is running; another waits for it.
    finishing: bool,
    /// The decided outcome whose finish did not commit. The accepted handle
    /// is kept and the same finish is retried under the same operation ID
    /// until the writer recovers (ruling 3); a restart closes it instead.
    owed: Option<Finish>,
    /// The retry task for `owed` is running.
    retrying: bool,
    /// Owner revision of this replace: advanced by every media effect the
    /// owner takes, so a snapshot planned at an older revision is stale.
    revision: u64,
    /// Media effects returned for this replace, in order, for the owner to
    /// apply (step C/D integration).
    media_effects: Vec<MediaEffect>,
}

/// First wait before retrying a finish that did not commit, doubled each
/// time up to [`FINISH_RETRY_MAX`].
const FINISH_RETRY_FIRST: std::time::Duration = std::time::Duration::from_millis(50);
const FINISH_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(2);

/// The capacity scope of a tenant: its durable key, so start-up recovery
/// holds again under the same scope from the stored operation row alone.
pub(crate) fn capacity_tenant(tenant_k: i64) -> Option<TenantId> {
    TenantId::new(format!("tenant-k{tenant_k}")).ok()
}

/// The carriers of runtime-owned replaces.
pub(crate) struct ReplaceCarriers<S: DurableSink, M: ReplaceMedia> {
    me: Weak<Self>,
    sink: Arc<S>,
    media: Arc<M>,
    fresh: Arc<dyn FreshAuthority>,
    owner: OnceLock<Weak<SessionRuntime>>,
    live: Mutex<HashMap<OriginalId, Live>>,
    /// Protected room for every admitted replace's terminal facts.
    capacity: Mutex<CapacityLedger<OriginalId>>,
    budgets: Arc<dyn CapacityBudgets>,
    /// Owner-held lease generations (replace the Store's `.current()` leases).
    leases: Mutex<LiveGenerations>,
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    pub(crate) fn new(
        sink: Arc<S>,
        media: Arc<M>,
        fresh: Arc<dyn FreshAuthority>,
        budgets: Arc<dyn CapacityBudgets>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            sink,
            media,
            fresh,
            owner: OnceLock::new(),
            live: Mutex::new(HashMap::new()),
            capacity: Mutex::new(CapacityLedger::new()),
            budgets,
            leases: Mutex::new(LiveGenerations::default()),
        })
    }

    /// The snapshot the media path acts on for `original` (empty for
    /// effects that name no replace).
    pub(crate) fn snapshot(&self, original: Option<&OriginalId>) -> ReplaceLive {
        let Some(original) = original else {
            return ReplaceLive::default();
        };
        let revision = self.lock().get(original).map_or(0, |l| l.revision);
        ReplaceLive {
            original: original.as_str().to_owned(),
            revision,
            leases: self
                .leases
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .snapshot(),
            ..ReplaceLive::default()
        }
    }

    /// Keep what the media path returned for the owner to apply.
    fn take_effects(&self, original: Option<&OriginalId>, effects: Vec<MediaEffect>) {
        // Durable effects go to the writer; the rest is owner memory only.
        let (durable, effects): (Vec<_>, Vec<_>) =
            effects.into_iter().partition(MediaEffect::is_durable);
        for effect in &durable {
            if let Err(error) = self.record_durable(effect) {
                tracing::debug!(target: "connect_service::replace", ?error,
                    "Durable media effect not recorded");
            }
        }
        if effects.is_empty() {
            return;
        }
        let mut live = self.lock();
        match original.and_then(|o| live.get_mut(o)) {
            Some(entry) => {
                entry.revision += 1;
                entry.media_effects.extend(effects);
            }
            None => tracing::debug!(
                target: "connect_service::replace",
                count = effects.len(),
                "Media effects for no live replace dropped"
            ),
        }
    }

    /// Record one durable media effect and wait for the writer: dial begin
    /// (with its Call-ID) and cut begin as the replace's external attempts,
    /// and its one finish. A path calls this before it sends what the effect
    /// begins, so a restart finds the attempt. Owner-only effects are refused.
    pub(crate) fn record_durable(&self, effect: &MediaEffect) -> Result<(), DurableError> {
        let (original, attempt) = match effect {
            MediaEffect::DialBegun {
                original,
                revision: _,
                call_id,
            } => (
                original,
                ExternalAttempt {
                    id: format!("{original}:dial:{call_id}"),
                    provider: "sip-invite",
                    idempotency_key: call_id.clone(),
                },
            ),
            MediaEffect::CutBegun { original, revision } => (
                original,
                ExternalAttempt {
                    id: format!("{original}:cut:{revision}"),
                    provider: "telephone-cut",
                    idempotency_key: format!("{original}:{revision}"),
                },
            ),
            MediaEffect::Finished { original, outcome } => {
                let original = OriginalId::new(original).map_err(|_| DurableError::NotOpen)?;
                let finish = match outcome {
                    FinishOutcome::Committed { result_json } => Finish::Completed {
                        result_json: result_json.clone(),
                    },
                    FinishOutcome::Failed { stage } => Finish::Failed {
                        code: format!("failed-{stage}"),
                    },
                    FinishOutcome::Interrupted => Finish::Failed {
                        code: "interrupted".into(),
                    },
                    FinishOutcome::Unknown => Finish::Unknown,
                };
                return match self.finish(&original, finish) {
                    DurableOutcome::Committed => Ok(()),
                    DurableOutcome::Unknown => Err(DurableError::Unknown),
                    _ => Err(DurableError::Refused),
                };
            }
            _ => return Err(DurableError::Refused),
        };
        let original = OriginalId::new(original).map_err(|_| DurableError::NotOpen)?;
        let accepted = self
            .lock()
            .get(&original)
            .and_then(|entry| entry.accepted.clone())
            .ok_or(DurableError::NotOpen)?;
        self.sink.begin_external(&accepted, &attempt)
    }

    /// Effects the media path reported after its call returned.
    pub(crate) fn report(&self, effects: Vec<MediaEffect>) {
        for effect in effects {
            let original = OriginalId::new(effect_original(&effect)).ok();
            self.take_effects(original.as_ref(), vec![effect]);
        }
    }

    fn capacity(&self) -> std::sync::MutexGuard<'_, CapacityLedger<OriginalId>> {
        self.capacity.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Start-up recovery: hold again what an earlier process's Unknown
    /// replace still owes, before any new admission.
    pub(crate) fn rehold(
        &self,
        rehold: &[connect_session_runtime::recovery::Rehold],
    ) -> Result<(), connect_session_runtime::capacity::CapacityError> {
        let mut capacity = self.capacity();
        for entry in rehold {
            capacity.rehold(entry.original.clone(), entry.tenant.clone(), entry.kind)?;
        }
        Ok(())
    }

    /// Whether `original` is a replace this path admitted and still owns.
    pub(crate) fn owns(&self, original: &OriginalId) -> bool {
        self.lock().contains_key(original)
    }

    /// Units the replace's in-flight reservation holds, if any.
    pub(crate) fn held(&self, tenant: &TenantId) -> Units {
        self.capacity().held(Scope::Tenant(tenant))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<OriginalId, Live>> {
        self.live.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn owner(&self) -> Option<Arc<SessionRuntime>> {
        self.owner.get().and_then(Weak::upgrade)
    }

    fn finish(&self, original: &OriginalId, outcome: Finish) -> DurableOutcome {
        let (accepted, recipients, outcome) = {
            let mut live = self.lock();
            let Some(entry) = live.get_mut(original) else {
                return DurableOutcome::Committed;
            };
            if entry.finished.is_some() || entry.replayed.is_some() {
                return DurableOutcome::Committed;
            }
            let Some(accepted) = entry.accepted.clone() else {
                // Never accepted: nothing durable to finish.
                return DurableOutcome::Committed;
            };
            if entry.finishing {
                return DurableOutcome::Unknown;
            }
            entry.finishing = true;
            // The first decided outcome is the one retried.
            let outcome = entry.owed.clone().unwrap_or(outcome);
            (accepted, entry.recipients.clone(), outcome)
        };
        let body = match &outcome {
            Finish::Completed { result_json } => result_json.clone(),
            Finish::Failed { code } => serde_json::json!({ "code": code }).to_string(),
            Finish::Cancelled | Finish::Unknown => "{}".into(),
        };
        let journal: Vec<JournalNote> = recipients
            .into_iter()
            .map(|recipient| JournalNote {
                recipient,
                kind: "operation_updated",
                body_json: body.clone(),
                membership: None,
            })
            .collect();
        let written = self.sink.finish(&accepted, &outcome, &journal);
        let mut live = self.lock();
        let entry = live.get_mut(original);
        match written {
            Ok(record) => {
                // The terminal facts are written: an unknown outcome keeps its
                // reduced reservation until reconciliation, others release.
                if record.state == DurableState::Unknown {
                    let _ = self.capacity().uncertain(original);
                } else {
                    self.capacity().release(original);
                }
                if let Some(entry) = entry {
                    entry.finishing = false;
                    entry.owed = None;
                    entry.finished = Some(record);
                }
                DurableOutcome::Committed
            }
            Err(error) => {
                // Keep the handle and the decided outcome; retry the same
                // finish until the writer recovers.
                if let Some(entry) = entry {
                    entry.finishing = false;
                    entry.owed = Some(outcome);
                    if !entry.retrying {
                        entry.retrying = self.retry_later(original.clone());
                    }
                }
                match error {
                    DurableError::Unknown => DurableOutcome::Unknown,
                    _ => DurableOutcome::Refused,
                }
            }
        }
    }

    /// Start the retry of an owed finish. False when no runtime can run it.
    fn retry_later(&self, original: OriginalId) -> bool {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return false;
        };
        let me = self.me.clone();
        handle.spawn(async move {
            let mut delay = FINISH_RETRY_FIRST;
            loop {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(FINISH_RETRY_MAX);
                let Some(carriers) = me.upgrade() else { return };
                let owed = carriers
                    .lock()
                    .get(&original)
                    .and_then(|entry| entry.owed.clone());
                let Some(outcome) = owed else {
                    if let Some(entry) = carriers.lock().get_mut(&original) {
                        entry.retrying = false;
                    }
                    return;
                };
                let attempt = original.clone();
                let written =
                    tokio::task::spawn_blocking(move || carriers.finish(&attempt, outcome)).await;
                if matches!(written, Ok(DurableOutcome::Committed)) {
                    if let Some(carriers) = me.upgrade() {
                        if let Some(entry) = carriers.lock().get_mut(&original) {
                            entry.retrying = false;
                        }
                    }
                    return;
                }
            }
        });
        true
    }
}

fn finish_for(state: &ReceiptState, result_json: Option<String>) -> Finish {
    match state {
        ReceiptState::Published { .. } => Finish::Completed {
            result_json: result_json.unwrap_or_else(|| "{}".into()),
        },
        ReceiptState::Cancelled => Finish::Cancelled,
        ReceiptState::Expired => Finish::expired(),
        ReceiptState::Revoked => Finish::Failed {
            code: "revoked".into(),
        },
        ReceiptState::Refused(code) => Finish::Failed {
            code: (*code).into(),
        },
        ReceiptState::Uncertain => Finish::Unknown,
        ReceiptState::Accepted | ReceiptState::Preparing | ReceiptState::Publishing => {
            Finish::Unknown
        }
    }
}

impl<S: DurableSink, M: ReplaceMedia> Carriers for ReplaceCarriers<S, M> {
    fn media(&self, slot: SlotRef, effect: Effect) {
        let original = super::routed_carriers::original_of(&effect).cloned();
        let live = self.snapshot(original.as_ref());
        let effects = self.media.media(slot, effect, &live);
        self.take_effects(original.as_ref(), effects);
    }

    fn cut(&self, slot: SlotRef, plan: CutPlan) {
        // Committing and the takeover attempt are durable before anything is
        // sent; the fresh check, when needed, runs in the same blocking step.
        let original = plan.original.clone();
        let (accepted, credential, fresh) = {
            let live = self.lock();
            match live.get(&original) {
                Some(entry) => (
                    entry.accepted.clone(),
                    entry.credential.clone(),
                    entry.fresh_at_switch,
                ),
                None => (None, String::new(), false),
            }
        };
        let snapshot = self.snapshot(Some(&original));
        let me = self.me.clone();
        let sink = self.sink.clone();
        let media = self.media.clone();
        let authority = self.fresh.clone();
        let owner = self.owner.get().cloned();
        let attempt = ExternalAttempt {
            id: format!("{}:takeover:{}", original, plan.route_generation),
            provider: "device-takeover",
            idempotency_key: format!("{}:{}", original, plan.route_generation),
        };
        let send = move || {
            let allowed = !fresh || authority.still_authorized(&credential);
            let recorded = allowed
                && accepted
                    .as_ref()
                    .is_some_and(|a| sink.begin_external(a, &attempt).is_ok());
            if recorded {
                let effects = media.cut(slot, plan, &snapshot);
                if let Some(me) = me.upgrade() {
                    me.take_effects(Some(&original), effects);
                }
            } else if let Some(owner) = owner.and_then(|w| w.upgrade()) {
                // Not sent: definitely unpublished. A revoked grant ends the
                // move; an unrecorded attempt leaves it to its deadline.
                let _ = owner.complete_cut(slot, &original, CutOutcome::Unpublished);
                if !allowed {
                    let _ = owner.turn(slot, |s| ((), s.cancel(&original).unwrap_or_default()));
                }
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn_blocking(send);
            }
            Err(_) => send(),
        }
    }

    fn durable(&self, _slot: SlotRef, effect: &Effect) -> DurableOutcome {
        match effect {
            Effect::RecordIntent { original, .. } => {
                let Some(record) = self.lock().get(original).map(|l| l.record.clone()) else {
                    return DurableOutcome::Refused;
                };
                match self.sink.accept(&record) {
                    Ok(Accept::New(accepted)) => {
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.accepted = Some(accepted);
                        }
                        DurableOutcome::Committed
                    }
                    Ok(Accept::Replay(existing)) => {
                        self.capacity().release(original);
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.replayed = Some(existing);
                        }
                        DurableOutcome::Refused
                    }
                    Ok(Accept::Conflict) | Err(DurableError::Refused | DurableError::NotOpen) => {
                        self.capacity().release(original);
                        DurableOutcome::Refused
                    }
                    Err(DurableError::Unknown) => DurableOutcome::Unknown,
                }
            }
            Effect::Settle { original, state } => {
                let result = self
                    .lock()
                    .get(original)
                    .and_then(|l| l.result_json.clone());
                self.finish(original, finish_for(state, result))
            }
            Effect::Reconcile { original, .. } => self.finish(original, Finish::Unknown),
            // The finish carries every outcome; a reservation has nothing
            // else to release.
            _ => DurableOutcome::Committed,
        }
    }

    fn notice(&self, slot: SlotRef, effect: Effect) {
        let original = super::routed_carriers::original_of(&effect).cloned();
        let live = self.snapshot(original.as_ref());
        let effects = self.media.notice(slot, effect, &live);
        self.take_effects(original.as_ref(), effects);
    }
}

/// Owner events from rvoip callbacks (readiness, role, cut result, target
/// lost): handed to the media path in place of any polling.
impl<S: DurableSink, M: ReplaceMedia> OwnerEvents for ReplaceCarriers<S, M> {
    fn deliver(&self, slot: SlotRef, event: OwnerEvent) {
        let original = OriginalId::new(event_original(&event)).ok();
        let live = self.snapshot(original.as_ref());
        let effects = self.media.event(slot, event, &live);
        self.take_effects(original.as_ref(), effects);
    }
}

fn event_original(event: &OwnerEvent) -> &str {
    match event {
        OwnerEvent::ReadinessChanged { original, .. }
        | OwnerEvent::RoleChanged { original, .. }
        | OwnerEvent::CutResult { original, .. }
        | OwnerEvent::TargetLost { original, .. } => original,
    }
}

/// The replace a media effect belongs to.
fn effect_original(effect: &MediaEffect) -> &str {
    use MediaEffect as M;
    match effect {
        M::PreparationSnapshotRegistered { lease }
        | M::SceneSnapshotRegistered { lease }
        | M::AllocationBegun { lease }
        | M::StartBegun { lease } => &lease.original,
        M::PreflightFailed { original, .. }
        | M::CandidateClaimed { original, .. }
        | M::CandidateRetirementBegun { original, .. }
        | M::CandidateRetirementUncertain { original, .. }
        | M::CandidateRetired { original, .. }
        | M::PreparationBegun { original, .. }
        | M::PreparationUncertain { original, .. }
        | M::PreparationAborted { original, .. }
        | M::Prepared { original, .. }
        | M::PreparationStopped { original, .. }
        | M::CandidateActivationBegun { original, .. }
        | M::MediaPhaseBegun { original, .. }
        | M::MediaPhaseRecorded { original, .. }
        | M::AllocationUncertain { original, .. }
        | M::Allocated { original, .. }
        | M::AllocationStopped { original, .. }
        | M::StartUncertain { original, .. }
        | M::Started { original, .. }
        | M::StartedCandidateStopped { original, .. }
        | M::UncertainStartStopped { original, .. }
        | M::CommitPrepared { original, .. }
        | M::Committed { original, .. }
        | M::CommitUncertain { original, .. }
        | M::CommitNotSubmitted { original, .. }
        | M::TelephonePhase { original, .. }
        | M::TelephoneResources { original, .. }
        | M::TelephoneAllocated { original, .. }
        | M::TelephoneSubmitted { original, .. }
        | M::TelephoneUncertain { original, .. }
        | M::TelephoneCommitUncertain { original, .. }
        | M::TelephoneAbandoned { original, .. }
        | M::TelephoneProgrammeStaged { original, .. }
        | M::TelephoneProgrammeCommitted { original, .. }
        | M::RoutePublicationPrepared { original, .. }
        | M::RoutePublicationCompleted { original, .. }
        | M::TelephoneConnectionCleanupSettled { original, .. }
        | M::SipEstablishedInstalled { original, .. }
        | M::PacketObserversRetained { original, .. }
        | M::Progress { original, .. }
        | M::DialBegun { original, .. }
        | M::CutBegun { original, .. }
        | M::Finished { original, .. } => original,
    }
}

/// Wall time in Unix milliseconds, for the durable deadline.
fn wall_ms() -> Option<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
}

/// The service's entry points for runtime-owned replaces.
pub(crate) struct Replacer<S: DurableSink, M: ReplaceMedia> {
    owner: Arc<SessionRuntime>,
    carriers: Arc<ReplaceCarriers<S, M>>,
}

impl<S: DurableSink, M: ReplaceMedia> Replacer<S, M> {
    pub(crate) fn new(owner: Arc<SessionRuntime>, carriers: Arc<ReplaceCarriers<S, M>>) -> Self {
        let _ = carriers.owner.set(Arc::downgrade(&owner));
        Self { owner, carriers }
    }

    pub(crate) fn owner(&self) -> &Arc<SessionRuntime> {
        &self.owner
    }

    /// Admit one replace. Authorization is decided from the grant the
    /// service holds; nothing here reads storage.
    pub(crate) fn submit(
        &self,
        slot: SlotRef,
        grant: &ReplaceGrant,
        submit: ReplaceSubmit,
    ) -> Result<ReplaceStatus, ReplaceRefusal> {
        if !grant.may_replace
            || grant.identity != grant.participant_identity
            || grant.identity != grant.target_identity
            || grant.identity != submit.key.owner
            || grant.keys != submit.key.keys
        {
            return Err(ReplaceRefusal::Forbidden);
        }
        let original =
            OriginalId::new(&submit.key.operation).map_err(|_| ReplaceRefusal::Invalid)?;
        {
            let mut live = self.carriers.lock();
            if let Some(existing) = live.get(&original) {
                if existing.record.digest != submit.digest || existing.record.key != submit.key {
                    return Err(ReplaceRefusal::Conflict);
                }
            } else {
                let tenant =
                    capacity_tenant(submit.key.keys.tenant).ok_or(ReplaceRefusal::Invalid)?;
                let (journal, receipts) = self.carriers.budgets.budgets(&tenant);
                // One unit per recipient of the finish, plus one (the
                // runtime's `Resources::reserve` rule), at most 257.
                let reserve = u16::try_from(submit.recipients.len() + 1)
                    .unwrap_or(u16::MAX)
                    .min(257);
                // The accepted record is the admission's own receipt.
                let immediate = Units {
                    journal: 0,
                    receipts: 1,
                };
                let mut capacity = self.carriers.capacity();
                // With no live entry, a held reservation is a start-up
                // re-hold of an earlier attempt: this retry replaces it.
                capacity.release(&original);
                capacity
                    .admit(
                        original.clone(),
                        tenant.clone(),
                        reserve,
                        immediate,
                        Scope::Tenant(&tenant),
                        journal,
                        receipts,
                    )
                    .map_err(|_| ReplaceRefusal::Capacity)?;
                live.insert(
                    original.clone(),
                    Live {
                        record: AcceptRecord {
                            key: submit.key.clone(),
                            command_type: "connection.replace",
                            digest: submit.digest.clone(),
                            conversation: submit.conversation.clone(),
                            session: submit.session.clone(),
                            terminal_reserve: reserve,
                            expires_at: wall_ms()
                                .and_then(|now| now.checked_add(submit.within))
                                .and_then(|at| i64::try_from(at).ok()),
                        },
                        credential: grant.credential.clone(),
                        fresh_at_switch: grant.revocable_elsewhere,
                        recipients: submit.recipients.clone(),
                        accepted: None,
                        replayed: None,
                        finished: None,
                        result_json: None,
                        cancel_requested: false,
                        revision: 0,
                        media_effects: Vec::new(),
                        finishing: false,
                        owed: None,
                        retrying: false,
                    },
                );
            }
        }
        // The successor may receive exactly what the incumbent receives now.
        let old = submit.old.clone();
        let new = submit.new.clone();
        let participant = submit.participant.clone();
        let grant_sources: BTreeSet<ConnectionId> = self
            .owner
            .turn(slot, |s| {
                let _ = s.attach(new.clone(), participant.clone());
                let sources = s
                    .edges()
                    .filter(|e| e.receiver == old && e.source != new)
                    .map(|e| e.source.clone())
                    .collect();
                (sources, Vec::new())
            })
            .map_err(|_| ReplaceRefusal::Stopped)?;
        let request = MoveRequest {
            original: original.clone(),
            digest: submit.digest.clone(),
            variant: MoveVariant::ReplaceAttachment {
                participant: submit.participant,
                old: submit.old,
                new: submit.new,
            },
            required: submit.required,
            deadline: self.owner.now() + submit.within,
            drain: None,
            durable: true,
            successor_may_receive: grant_sources,
        };
        let refused = match self.owner.admit(slot, request) {
            Ok(Ok(Admitted::Accepted | Admitted::Replay(_))) => {
                return Ok(self.status(slot, &original))
            }
            Ok(Err(MoveError::Conflict)) => ReplaceRefusal::Conflict,
            Ok(Err(MoveError::Busy)) => ReplaceRefusal::Busy,
            Ok(Err(_)) => ReplaceRefusal::Invalid,
            Err(_) => ReplaceRefusal::Stopped,
        };
        // Not admitted: nothing was written, so nothing stays reserved.
        let mut live = self.carriers.lock();
        if live
            .get(&original)
            .is_some_and(|l| l.accepted.is_none() && l.replayed.is_none())
        {
            live.remove(&original);
            self.carriers.capacity().release(&original);
        }
        Err(refused)
    }

    /// Ordinary status: owner memory plus the committed finish. A move the
    /// owner has published is Committing until its finish commits.
    pub(crate) fn status(&self, slot: SlotRef, original: &OriginalId) -> ReplaceStatus {
        if let Some(entry) = self.carriers.lock().get(original) {
            if let Some(done) = entry.finished.as_ref().or(entry.replayed.as_ref()) {
                return if done.state.is_final() {
                    ReplaceStatus::Finished(done.clone())
                } else if done.state == DurableState::Committing {
                    ReplaceStatus::Committing
                } else {
                    ReplaceStatus::Accepted
                };
            }
            if entry.cancel_requested {
                return ReplaceStatus::CancelRequested;
            }
        }
        match self
            .owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
        {
            Some(ReceiptState::Accepted) | None => ReplaceStatus::Accepted,
            Some(ReceiptState::Preparing) => ReplaceStatus::Preparing,
            Some(_) => ReplaceStatus::Committing,
        }
    }

    /// The result the finish records when the move publishes.
    pub(crate) fn set_result(&self, original: &OriginalId, result_json: String) {
        if let Some(entry) = self.carriers.lock().get_mut(original) {
            entry.result_json = Some(result_json);
        }
    }

    /// The adapter observed the successor present one required track.
    pub(crate) fn ready(
        &self,
        slot: SlotRef,
        original: &OriginalId,
        successor: &ConnectionId,
        track: &TrackKey,
    ) {
        let generation = self.owner.read(slot, |s| match s.phase(original) {
            Some(connect_session_runtime::MovePhase::Preparing) => {
                s.attachment(successor).map(|a| a.generation)
            }
            _ => None,
        });
        if let Ok(Some(generation)) = generation {
            let _ = self.owner.observe_ready(slot, original, track, generation);
        }
    }

    pub(crate) fn complete_cut(&self, slot: SlotRef, original: &OriginalId, outcome: CutOutcome) {
        let _ = self.owner.complete_cut(slot, original, outcome);
    }

    /// The target device left or lost its authority before or after the cut.
    pub(crate) fn target_lost(&self, slot: SlotRef, connection: &ConnectionId) {
        let _ = self.owner.project_detach(slot, connection);
    }

    /// Request a cancel. The answer is `CancelRequested` (pending) or the
    /// committed finish; never "cancelled" before the finish commits. The
    /// decision is memory only: the finish record is the one durable write.
    pub(crate) fn cancel(&self, slot: SlotRef, original: &OriginalId) -> ReplaceStatus {
        // Marked before the owner turn so the finish it triggers reads it;
        // undone when the owner refuses because the cut is already in flight
        // (or published): the replace then stays Committing to its finish.
        let marked = {
            let mut live = self.carriers.lock();
            match live.get_mut(original) {
                Some(entry)
                    if entry.finished.is_none()
                        && entry.replayed.is_none()
                        && !entry.cancel_requested =>
                {
                    entry.cancel_requested = true;
                    true
                }
                _ => false,
            }
        };
        let decided = self.owner.cancel(slot, original);
        if marked {
            let refused = matches!(
                decided,
                Ok(Err(MoveError::NotPreparing | MoveError::AlreadyPublished))
            );
            let mut live = self.carriers.lock();
            if let Some(entry) = live.get_mut(original) {
                if refused {
                    entry.cancel_requested = false;
                } else {
                    let _ = self.carriers.capacity().cancel_requested(original);
                }
            }
        }
        self.status(slot, original)
    }

    /// Forget finished entries (bounded retention; the durable record keeps
    /// duplicate protection).
    pub(crate) fn forget(&self, original: &OriginalId) {
        let mut live = self.carriers.lock();
        if live
            .get(original)
            .is_some_and(|l| l.finished.is_some() || l.replayed.is_some())
        {
            live.remove(original);
        }
    }
}

#[cfg(test)]
#[path = "replace_tests.rs"]
mod tests;
