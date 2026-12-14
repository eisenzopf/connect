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
mod admission;
mod dispatch;
mod effects;
pub(crate) mod observation;
mod operations;
mod retention;
mod settlement;
mod snapshot;

use effects::effect_original;
use settlement::finish_for;
#[cfg(test)]
use snapshot::assemble;

#[path = "replace_adapter.rs"]
pub(crate) mod adapter;
#[path = "replace_audio.rs"]
pub(crate) mod audio;
#[path = "replace_index.rs"]
mod index;
#[path = "replace_peer.rs"]
pub(crate) mod peer;
use super::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableKeys, DurableRecord, DurableSink,
    DurableState, ExternalAttempt, Finish, JournalNote, OperationKey,
};
use super::{Carriers, DurableOutcome, SessionRuntime};
use connect_session_runtime::capacity::{Budget, CapacityLedger, Scope, Units};
use connect_session_runtime::{
    ConnectionId, CutAttempt, CutOutcome, CutPlan, Effect, MoveError, MoveRequest, MoveVariant,
    OriginalId, ParticipantId, ReceiptState, SlotRef, TenantId, TrackKey,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use connect_media::replace::live::{CurrentMembership, LiveCredential, ReplaceOrigin};
use connect_media::replace::media_path::Authority;
/// Media and notification work, carried by the rvoip adapter
/// (`connect_media::replace`, the step-C interface): it takes the owner's
/// [`ReplaceLive`] snapshot and returns [`MediaEffect`]s instead of touching
/// the Store.
pub(crate) use connect_media::replace::ReplaceMedia;
use connect_media::replace::{
    FinishOutcome, LiveGenerations, MediaEffect, OwnerEvent, OwnerEvents, ReplaceLive,
};
use connect_media::replace::{
    OwnerConnection, OwnerScope, OwnerSnapshot, ReplaceContext, TargetEndpoint,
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
    /// Core scopes live Sessions by authenticated installation. Durable
    /// operations remain scoped by the independent business tenant.
    pub(crate) session: connect_session_runtime::SessionKey,
    pub(crate) tenant: String,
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
    /// Unix seconds at which the submitting credential lapses.
    pub(crate) credential_expires_at: Option<i64>,
}

/// What admission learned about the replace beyond the move itself: the
/// submitted request and the retained and candidate connections. The
/// snapshot builds the media path's origin and context from these and the
/// Session owner; none of it is read back from the Store.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReplaceScope {
    pub(crate) native: Option<Arc<crate::canonical_media::owner_move::NativeMove>>,
    pub(crate) request: Option<connect_protocol::transitions::TransitionRequest>,
    pub(crate) retained: Option<ConnectionId>,
    pub(crate) candidate: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct ReplaceSubmit {
    pub(crate) key: OperationKey,
    pub(crate) digest: String,
    pub(crate) conversation: String,
    /// The conversation's integer key, from the Session owner.
    pub(crate) conversation_k: i64,
    pub(crate) authority: Option<super::durable_sink::ReplacementAuthority>,
    pub(crate) session: String,
    pub(crate) participant: ParticipantId,
    pub(crate) old: ConnectionId,
    pub(crate) new: ConnectionId,
    pub(crate) required: Vec<TrackKey>,
    /// Milliseconds from now.
    pub(crate) within: u64,
    /// Participant identities that receive the finished journal entry.
    pub(crate) recipients: Vec<String>,
    /// The scope fields the client's operation record names.
    pub(crate) named: super::replace_submit::Named,
    pub(crate) scope: ReplaceScope,
}

/// What a client's operation record says about an accepted live replace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AcceptView {
    pub(crate) record_id: String,
    /// Unix seconds.
    pub(crate) created_at: i64,
    /// Unix seconds.
    pub(crate) expires_at: Option<i64>,
    /// The state a pending cancel leaves unchanged.
    pub(crate) underlying: connect_protocol::transitions::OperationState,
}

/// How long a submit waits for its accepted record before answering that
/// the outcome is not known yet (the client retries the same operation ID).
const ACCEPT_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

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
    result_json: Arc<OnceLock<String>>,
    closed: bool,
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
    /// The Session, moving participant and incumbent connection: the
    /// snapshot's membership is read from the owner for these, never taken
    /// from a request.
    slot: SlotRef,
    participant: ParticipantId,
    old: ConnectionId,
    /// The successor connection and the tracks it must present: the target
    /// path reports readiness for these (E-b).
    new: ConnectionId,
    required: Vec<TrackKey>,
    /// The media path finished preparation, so the target's allocation is
    /// accepted: only then may status say Preparing (strict gate 1).
    prepared: bool,
    named: super::replace_submit::Named,
    /// Admission's request, retained and candidate connections.
    scope: ReplaceScope,
    /// The submitter as its credential binding held it at admission.
    identity: String,
    tenant: String,
    may_replace: bool,
    credential_expires_at: Option<i64>,
    /// The endpoint the signed target bound at allocation; first bind wins.
    target: Option<TargetEndpoint>,
    /// The telephone route the transfer may use, as its owner filled it
    /// (C4's `LiveRoute`: a connect-media value, never a Store row).
    route: Option<connect_media::replace::live::LiveRoute>,
    /// Unix seconds at admission.
    created_at: i64,
    /// The accepted record's write ended (committed, replayed or refused).
    accept_settled: bool,
    accept_refused: Option<ReplaceRefusal>,
    /// Submits waiting for the accepted record; woken once, never polled.
    accept_waiters: Vec<tokio::sync::oneshot::Sender<()>>,
}

impl Live {
    fn settle_accept(&mut self, refused: Option<ReplaceRefusal>) {
        self.accept_settled = true;
        self.accept_refused = refused;
        for waiter in self.accept_waiters.drain(..) {
            let _ = waiter.send(());
        }
    }
}

/// What a snapshot copies out of one live entry before reading the owner
/// (the carriers' lock is never held across an owner read).
struct Held {
    record_id: Option<String>,
    revision: u64,
    slot: SlotRef,
    participant: ParticipantId,
    old: ConnectionId,
    conversation: String,
    session: String,
    credential: String,
    digest: String,
    identity: String,
    tenant: String,
    may_replace: bool,
    credential_expires_at: Option<i64>,
    scope: ReplaceScope,
    target: Option<TargetEndpoint>,
    route: Option<connect_media::replace::live::LiveRoute>,
}

impl Held {
    fn of(l: &Live) -> Self {
        Self {
            revision: l.revision,
            record_id: l.accepted.as_ref().map(|a| a.record_id.clone()),
            slot: l.slot,
            participant: l.participant.clone(),
            old: l.old.clone(),
            conversation: l.record.conversation.clone(),
            session: l.record.session.clone(),
            credential: l.credential.clone(),
            digest: l.record.digest.clone(),
            identity: l.identity.clone(),
            tenant: l.tenant.clone(),
            may_replace: l.may_replace,
            credential_expires_at: l.credential_expires_at,
            scope: l.scope.clone(),
            target: l.target.clone(),
            route: l.route.clone(),
        }
    }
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
    live: Mutex<index::Index>,
    /// Protected room for every admitted replace's terminal facts.
    capacity: Mutex<CapacityLedger<OriginalId>>,
    budgets: Arc<dyn CapacityBudgets>,
    /// Owner-held lease generations (replace the Store's `.current()` leases).
    leases: Mutex<LiveGenerations>,
    /// The durable lane: durable media effects in order, written on the
    /// blocking pool, never on the media, notice or event call that
    /// returned them (host.rs: storage never blocks media).
    lane: OnceLock<tokio::sync::mpsc::UnboundedSender<(SlotRef, MediaEffect)>>,
    /// The target side of each replace (E-b), owner memory only.
    targets: Mutex<HashMap<OriginalId, target::TargetLive>>,
    /// The service runtime the durable lane, the cut send and finish
    /// retries run on. Held from construction, so a media or rvoip thread
    /// outside tokio still hands its effects to the lane: no durable write
    /// ever runs on the thread that returned the effect.
    runtime: tokio::runtime::Handle,
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    pub(crate) fn new(
        sink: Arc<S>,
        media: Arc<M>,
        fresh: Arc<dyn FreshAuthority>,
        budgets: Arc<dyn CapacityBudgets>,
        runtime: tokio::runtime::Handle,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            sink,
            media,
            fresh,
            owner: OnceLock::new(),
            live: Mutex::new(index::Index::default()),
            capacity: Mutex::new(CapacityLedger::new()),
            budgets,
            leases: Mutex::new(LiveGenerations::default()),
            lane: OnceLock::new(),
            targets: Mutex::new(HashMap::new()),
            runtime,
        })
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

    fn lock(&self) -> std::sync::MutexGuard<'_, index::Index> {
        self.live.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn owner(&self) -> Option<Arc<SessionRuntime>> {
        self.owner.get().and_then(Weak::upgrade)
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

    pub(crate) fn complete_cut(&self, slot: SlotRef, attempt: &CutAttempt, outcome: CutOutcome) {
        self.carriers.deliver(
            slot,
            OwnerEvent::CutResult {
                attempt: attempt.clone(),
                outcome,
            },
        );
    }

    /// The authorized Session role of the participant behind `connection`
    /// changed (for example a demotion to observer). The owner's projection
    /// takes it, and every live replace moving that attachment is told
    /// through [`OwnerEvent::RoleChanged`]; its next snapshot carries the
    /// new role. An unattached connection projects nothing.
    pub(crate) fn role_changed(
        &self,
        connection: &ConnectionId,
        conversation: &str,
        revision: u64,
        role: &str,
    ) {
        self.role_changed_at(connection, conversation, revision, role, None);
    }

    /// The target device left or lost its authority before or after the cut.
    pub(crate) fn target_lost(&self, slot: SlotRef, connection: &ConnectionId) {
        // The target memory goes with it: a later readiness or start finds
        // no allocation, and the leases it held are no longer current.
        self.carriers.forget_target(slot, connection);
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
            drop(live);
            self.carriers
                .release_targets(std::iter::once(original.clone()));
        }
    }
}

#[path = "replace_target.rs"]
pub(crate) mod target;

#[cfg(test)]
#[path = "replace_tests.rs"]
mod tests;
