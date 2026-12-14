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
#[path = "replace_index.rs"]
mod index;
#[path = "replace_adapter.rs"]
pub(crate) mod adapter;
#[path = "replace_peer.rs"]
mod peer;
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

    /// The snapshot the media path acts on for `original` (empty for
    /// effects that name no replace).
    pub(crate) fn snapshot(&self, original: Option<&OriginalId>) -> ReplaceLive {
        let Some(original) = original else {
            return ReplaceLive::assemble(OwnerSnapshot::default());
        };
        let held = self.lock().get(original).map(Held::of);
        let Some(held) = held else {
            return ReplaceLive::assemble(OwnerSnapshot {
                original: original.as_str().to_owned(),
                leases: self.lease_snapshot(),
                ..OwnerSnapshot::default()
            });
        };
        let membership = self.membership(held.slot, &held.participant, &held.old);
        let scope = membership.as_ref().and_then(|m| self.owner_scope(&held, m));
        let side = self
            .targets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(original)
            .map(target::TargetLive::side);
        assemble(
            original,
            &held,
            self.lease_snapshot(),
            membership,
            scope,
            side,
        )
    }

    fn lease_snapshot(
        &self,
    ) -> std::collections::BTreeMap<(connect_media::replace::LeaseKind, String), u64> {
        self.leases
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .snapshot()
    }

    /// The owner-held half of the context: the participant's current
    /// membership and the source and retained attachments as the Session
    /// owner and the registry's projection hold them now. None when either
    /// attachment is gone, belongs to someone else, or has no public ID.
    fn owner_scope(&self, held: &Held, membership: &CurrentMembership) -> Option<OwnerScope> {
        let owner = self.owner()?;
        let retained = held.scope.retained.clone()?;
        let (source_generation, retained_generation) = owner
            .read(held.slot, |s| {
                let source = s
                    .attachment(&held.old)
                    .filter(|a| a.participant == held.participant)?;
                let peer = s
                    .attachment(&retained)
                    .filter(|a| a.participant != held.participant)?;
                Some((source.generation, peer.generation))
            })
            .ok()
            .flatten()?;
        Some(OwnerScope {
            operation_record_id: held.record_id.clone()?,
            conversation_id: held.conversation.clone(),
            session_id: held.session.clone(),
            participant_id: membership.participant_id.clone(),
            identity_id: owner.owner_of(&held.old)?.to_string(),
            membership_epoch: membership.membership_epoch,
            role: membership.role.clone(),
            source: OwnerConnection {
                connection_id: owner.public_of(&held.old)?.to_string(),
                runtime_connection_id: held.old.as_str().to_owned(),
                generation: source_generation,
            },
            retained: OwnerConnection {
                connection_id: owner.public_of(&retained)?.to_string(),
                runtime_connection_id: retained.as_str().to_owned(),
                generation: retained_generation,
            },
            candidate_connection_id: held.scope.candidate.clone(),
        })
    }

    /// Record the endpoint the signed target proved at allocation. The first
    /// bind wins; the same endpoint again is accepted, another is refused.
    pub(crate) fn bind_target(&self, original: &OriginalId, target: TargetEndpoint) -> bool {
        let mut live = self.lock();
        let Some(entry) = live.get_mut(original) else {
            return false;
        };
        match &entry.target {
            Some(bound) => *bound == target,
            None => {
                entry.target = Some(target);
                true
            }
        }
    }

    /// Fill the telephone route of a live replace (D2). The caller converts
    /// the configured route and its credential into connect-media's
    /// `LiveRoute` at its own boundary (E-d's `live_route`); the snapshot
    /// holds only that value. The route of an unknown replace is refused.
    pub(crate) fn set_route(
        &self,
        original: &OriginalId,
        route: connect_media::replace::live::LiveRoute,
    ) -> bool {
        match self.lock().get_mut(original) {
            Some(entry) => {
                entry.route = Some(route);
                true
            }
            None => false,
        }
    }

    /// `StartAuthority::current` for a held media invocation: the credential
    /// still holds by the fresh check and no cancel was requested. An
    /// unknown replace has no authority (never a default of true). The fresh
    /// check may read storage, so it runs on the blocking pool: callers are
    /// the per-invocation admission, never the media lane (M1).
    pub(crate) async fn authority(&self, original: &OriginalId) -> Authority {
        let held = self.lock().get(original).map(|l| {
            (
                l.credential.clone(),
                l.cancel_requested || l.finished.is_some(),
            )
        });
        let Some((credential, cancelled)) = held else {
            return Authority {
                credential_current: false,
                cancelled: true,
            };
        };
        let fresh = self.fresh.clone();
        let credential_current =
            tokio::task::spawn_blocking(move || fresh.still_authorized(&credential))
                .await
                .unwrap_or(false);
        Authority {
            credential_current,
            cancelled,
        }
    }

    /// The moving participant's membership as the Session owner holds it
    /// now: its published permit (epoch), its projected Session role and
    /// whether the incumbent attachment is still active. None when the
    /// owner holds no permit or no role.
    /// Requests and command payloads never fill this.
    fn membership(
        &self,
        slot: SlotRef,
        participant: &ParticipantId,
        old: &ConnectionId,
    ) -> Option<CurrentMembership> {
        let owner = self.owner()?;
        // The Session role as the owner's projection holds it; without one
        // there is no membership to act on (never a default role).
        let role = owner.role_of(old)?;
        owner
            .read(slot, |s| {
                let permit = s.permit_of(participant)?;
                let present = s.attachment(old).is_some_and(|a| {
                    &a.participant == participant
                        && matches!(a.state, connect_session_runtime::AttachmentState::Active)
                });
                Some(CurrentMembership {
                    participant_id: participant.as_str().to_owned(),
                    membership_epoch: permit.epoch,
                    role: role.to_string(),
                    present,
                    current: true,
                })
            })
            .ok()
            .flatten()
    }

    /// Keep what the media path returned for the owner to apply.
    fn take_effects(
        &self,
        slot: SlotRef,
        original: Option<&OriginalId>,
        effects: Vec<MediaEffect>,
    ) {
        // Durable effects go to the durable lane; the rest is owner memory.
        let (durable, effects): (Vec<_>, Vec<_>) =
            effects.into_iter().partition(MediaEffect::is_durable);
        if !durable.is_empty() {
            self.to_durable_lane(slot, durable);
        }
        if effects.is_empty() {
            return;
        }
        let mut live = self.lock();
        match original.and_then(|o| live.get_mut(o)) {
            Some(entry) => {
                entry.revision += 1;
                entry.prepared |= effects
                    .iter()
                    .any(|e| matches!(e, MediaEffect::Prepared { .. }));
                entry.media_effects.extend(effects);
            }
            None => tracing::debug!(
                target: "connect_service::replace",
                count = effects.len(),
                "Media effects for no live replace dropped"
            ),
        }
    }

    /// Hand durable effects to the durable lane, in order. Always the lane,
    /// on the service runtime held since construction, whichever thread
    /// calls (a media or rvoip thread outside tokio included): there is no
    /// inline write.
    fn to_durable_lane(&self, slot: SlotRef, durable: Vec<MediaEffect>) {
        let lane = self.lane.get_or_init(|| {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            self.runtime.spawn(durable_lane(self.me.clone(), rx));
            tx
        });
        for effect in durable {
            if let Err(refused) = lane.send((slot, effect)) {
                // The lane is gone (shutdown): nothing was recorded, so
                // nothing it would begin may be sent.
                let (slot, effect) = refused.0;
                self.recorded(slot, &effect, false);
            }
        }
    }

    /// A durable effect's write ended. A dial or cut begin is reported to
    /// the media path, which sends the INVITE or the cut only when it was
    /// recorded (M2). A failed finish is already kept and retried with the
    /// same handle by [`Self::finish`].
    fn recorded(&self, slot: SlotRef, effect: &MediaEffect, recorded: bool) {
        if let Some((original, begun)) = connect_media::replace::Begun::of(effect) {
            if !recorded {
                tracing::warn!(target: "connect_service::replace", %original, ?begun,
                    "Begin record failed; the step is not sent");
            }
            self.deliver(
                slot,
                OwnerEvent::BeginRecorded {
                    original: original.to_owned(),
                    begun,
                    recorded,
                },
            );
        }
    }

    /// Record one durable media effect and wait for the writer: dial begin
    /// (with its Call-ID) and cut begin as the replace's external attempts,
    /// and its one finish. Blocking: call it only on the durable lane or a
    /// blocking thread, never on a media, notice or event call. Owner-only
    /// effects are refused.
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
                    // The problem code is what the record carries; the
                    // stage is diagnostic.
                    // An expired finish from the path follows its proven
                    // teardown (C4): nothing took effect.
                    FinishOutcome::Failed {
                        problem: connect_media::replace::FinishProblem::Expired,
                        ..
                    } => Finish::ExpiredAfterTeardown,
                    FinishOutcome::Failed { problem, .. } => Finish::Failed { problem: *problem },
                    FinishOutcome::Cancelled => Finish::Cancelled,
                    // Closed out as recovery does: retryable, never final.
                    FinishOutcome::Interrupted => Finish::Interrupted,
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
    pub(crate) fn report(&self, slot: SlotRef, effects: Vec<MediaEffect>) {
        for effect in effects {
            let original = OriginalId::new(effect_original(&effect)).ok();
            self.take_effects(slot, original.as_ref(), vec![effect]);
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

    fn lock(&self) -> std::sync::MutexGuard<'_, index::Index> {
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
            Finish::Failed { problem } => serde_json::json!({ "code": problem.code() }).to_string(),
            Finish::ExpiredAfterTeardown => serde_json::json!({ "code": "expired" }).to_string(),
            Finish::Interrupted => serde_json::json!({ "code": "interrupted" }).to_string(),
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

    /// Start the retry of an owed finish on the service runtime.
    fn retry_later(&self, original: OriginalId) -> bool {
        let me = self.me.clone();
        self.runtime.spawn(async move {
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

/// The media path's snapshot from owner memory ([`Held`]: session-runtime
/// IDs, admission's request, the bound [`TargetEndpoint`] and route), the
/// owner's lease generations, membership, [`OwnerScope`] and target side.
/// `ReplaceLive::assemble` is the only constructor connect-media offers
/// outside its crate (no `Default`, no literal: see its `compile_fail`
/// examples), and connect-media cannot name a Store type, so no Store row
/// can reach the snapshot.
fn assemble(
    original: &OriginalId,
    held: &Held,
    leases: std::collections::BTreeMap<(connect_media::replace::LeaseKind, String), u64>,
    membership: Option<CurrentMembership>,
    scope: Option<OwnerScope>,
    target_side: Option<connect_media::replace::TargetSide>,
) -> ReplaceLive {
    ReplaceLive::assemble(OwnerSnapshot {
        original: original.as_str().to_owned(),
        revision: held.revision,
        leases,
        origin: held.scope.request.clone().zip(held.record_id.clone()).map(
            |(request, record_id)| ReplaceOrigin {
                record_id,
                request,
                credential: held.credential.clone(),
                digest: held.digest.clone(),
            },
        ),
        credential: Some(LiveCredential {
            credential_id: held.credential.clone(),
            identity_id: held.identity.clone(),
            tenant_id: held.tenant.clone(),
            scopes: if held.may_replace {
                vec![super::replace_submit::COMMAND_TYPE.to_owned()]
            } else {
                Vec::new()
            },
            // An unknown expiry is no authority (never "forever").
            expires_at: held.credential_expires_at.unwrap_or(i64::MIN),
        }),
        scope,
        target: held.target.clone(),
        membership,
        route: held.route.clone(),
        target_side,
    })
}

/// The problem of an owner refusal code. A code with no problem of its own
/// is a plain refusal.
fn refused_problem(code: &str) -> connect_media::replace::FinishProblem {
    use connect_media::replace::FinishProblem as P;
    P::from_code(code).unwrap_or_else(|| match code {
        "forbidden" | "not_permitted" => P::Forbidden,
        "conflict" => P::Conflict,
        "invalid" | "invalid_request" => P::Invalid,
        "target_lost" | "detached" => P::TargetLost,
        _ => P::Refused,
    })
}

fn finish_for(state: &ReceiptState, result_json: Option<String>) -> Finish {
    match state {
        ReceiptState::Published { .. } => Finish::Completed {
            result_json: result_json.unwrap_or_else(|| "{}".into()),
        },
        ReceiptState::Cancelled => Finish::Cancelled,
        ReceiptState::Expired => Finish::expired(),
        ReceiptState::Revoked => Finish::Failed {
            problem: connect_media::replace::FinishProblem::CredentialRevoked,
        },
        ReceiptState::Refused(code) => Finish::Failed {
            problem: refused_problem(code),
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
        self.take_effects(slot, original.as_ref(), effects);
    }

    fn cut(&self, slot: SlotRef, plan: CutPlan) {
        // Committing and the takeover attempt are durable before anything is
        // sent; the fresh check, when needed, runs in the same blocking step.
        let original = plan.attempt.original.clone();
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
        let stamp = &plan.attempt;
        let attempt = ExternalAttempt {
            id: format!(
                "{}:takeover:{}:{}",
                original, stamp.route_generation, stamp.sequence
            ),
            provider: "device-takeover",
            idempotency_key: format!("{}:{}:{}", original, stamp.route_generation, stamp.sequence),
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
                    me.take_effects(slot, Some(&original), effects);
                }
            } else if let Some(owner) = owner.and_then(|w| w.upgrade()) {
                // Not sent: definitely unpublished. A revoked grant ends the
                // move; an unrecorded attempt leaves it to its deadline.
                let completed = owner.complete_cut(slot, &plan.attempt, CutOutcome::Unpublished);
                if !allowed && matches!(completed, Ok(Ok(()))) {
                    let _ = owner.turn(slot, |s| ((), s.cancel(&original).unwrap_or_default()));
                }
            }
        };
        // Off the calling thread always: the send re-checks authority and
        // may write.
        self.runtime.spawn_blocking(send);
    }

    fn durable(&self, _slot: SlotRef, effect: &Effect) -> DurableOutcome {
        match effect {
            Effect::RecordIntent { original, .. } => {
                let Some(record) = self.lock().get(original).map(|l| l.record.clone()) else {
                    return DurableOutcome::Refused;
                };
                match self.sink.accept(&record) {
                    Ok(Accept::New(accepted)) => self.lock().accept(original, accepted),
                    Ok(Accept::Replay(existing)) => {
                        self.capacity().release(original);
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.created_at = existing.created_at;
                            entry.record.expires_at =
                                existing.expires_at.map(|s| s.saturating_mul(1000));
                            entry.replayed = Some(existing);
                            entry.settle_accept(None);
                        }
                        DurableOutcome::Refused
                    }
                    Ok(Accept::Conflict) => {
                        self.capacity().release(original);
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.settle_accept(Some(ReplaceRefusal::Conflict));
                        }
                        DurableOutcome::Refused
                    }
                    Err(DurableError::Refused | DurableError::NotOpen) => {
                        self.capacity().release(original);
                        if let Some(entry) = self.lock().get_mut(original) {
                            entry.settle_accept(Some(ReplaceRefusal::Stopped));
                        }
                        DurableOutcome::Refused
                    }
                    // The worker retries the same write; waiters stay.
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
            Effect::Reconcile { attempt } => self.finish(&attempt.original, Finish::Unknown),
            // The finish carries every outcome; a reservation has nothing
            // else to release.
            _ => DurableOutcome::Committed,
        }
    }

    fn notice(&self, slot: SlotRef, effect: Effect) {
        let original = super::routed_carriers::original_of(&effect).cloned();
        let live = self.snapshot(original.as_ref());
        let effects = self.media.notice(slot, effect, &live);
        self.take_effects(slot, original.as_ref(), effects);
    }
}

/// Owner events from rvoip callbacks (readiness, role, cut result, target
/// lost): handed to the media path in place of any polling.
impl<S: DurableSink, M: ReplaceMedia> OwnerEvents for ReplaceCarriers<S, M> {
    fn deliver(&self, slot: SlotRef, event: OwnerEvent) {
        if let OwnerEvent::CutResult { attempt, outcome } = &event {
            let Some(owner) = self.owner.get().and_then(Weak::upgrade) else {
                return;
            };
            if !matches!(owner.complete_cut(slot, attempt, *outcome), Ok(Ok(()))) {
                // Never forward a stale result to a leg handling a retry.
                return;
            }
        }
        let original = OriginalId::new(event.original()).ok();
        let live = self.snapshot(original.as_ref());
        let effects = self.media.event(slot, event, &live);
        self.take_effects(slot, original.as_ref(), effects);
    }
}

/// The durable lane's worker: one write at a time on the blocking pool, in
/// the order the media path returned them. Ends with the carriers.
async fn durable_lane<S: DurableSink, M: ReplaceMedia>(
    me: Weak<ReplaceCarriers<S, M>>,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<(SlotRef, MediaEffect)>,
) {
    while let Some((slot, effect)) = rx.recv().await {
        let Some(carriers) = me.upgrade() else { return };
        let job = effect.clone();
        let recorded = tokio::task::spawn_blocking(move || carriers.record_durable(&job).is_ok())
            .await
            .unwrap_or(false);
        let Some(carriers) = me.upgrade() else { return };
        carriers.recorded(slot, &effect, recorded);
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
            || grant
                .credential_expires_at
                .is_none_or(|until| until <= chrono::Utc::now().timestamp())
            || grant.identity != grant.participant_identity
            || grant.identity != grant.target_identity
            || grant.identity != submit.key.owner
            || grant.keys != submit.key.keys
        {
            return Err(ReplaceRefusal::Forbidden);
        }
        let session = super::session_key(Some(&submit.key.tenant), &submit.session)
            .ok_or(ReplaceRefusal::Forbidden)?;
        if self.owner.resolve(&session).ok() != Some(slot)
            || !self
                .owner
                .read(slot, |s| {
                    s.conversation() == Some(submit.conversation.as_str())
                })
                .unwrap_or(false)
        {
            return Err(ReplaceRefusal::Forbidden);
        }
        let expected_revision = submit
            .named
            .expected_revision
            .ok_or(ReplaceRefusal::Invalid)?;
        let original = submit.key.replacement_id().ok_or(ReplaceRefusal::Invalid)?;
        {
            let mut live = self.carriers.lock();
            if let Some(existing) = live.get(&original) {
                if existing.record.digest != submit.digest
                    || existing.record.key != submit.key
                    || existing.slot != slot
                {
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
                            conversation_k: submit.conversation_k,
                            session: submit.session.clone(),
                            connection: submit.named.connection_id.clone(),
                            expected_revision: submit.named.expected_revision,
                            authority: submit.authority.clone(),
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
                        slot,
                        participant: submit.participant.clone(),
                        old: submit.old.clone(),
                        new: submit.new.clone(),
                        required: submit.required.clone(),
                        prepared: false,
                        named: submit.named.clone(),
                        scope: submit.scope.clone(),
                        identity: grant.identity.clone(),
                        tenant: submit.key.tenant.clone(),
                        may_replace: grant.may_replace,
                        credential_expires_at: grant.credential_expires_at,
                        target: submit.scope.native.as_ref().map(|plan| plan.target()),
                        route: None,
                        created_at: wall_ms().map_or(0, |ms| i64::try_from(ms / 1000).unwrap_or(0)),
                        accept_settled: false,
                        accept_refused: None,
                        accept_waiters: Vec::new(),
                    },
                );
            }
        }
        // Resolve receive permissions, attach the candidate and decide in
        // one owner turn. A rejected intent leaves no unowned candidate.
        let request = MoveRequest {
            expected_revision,
            original: original.clone(),
            digest: submit.digest,
            variant: MoveVariant::ReplaceAttachment {
                participant: submit.participant,
                old: submit.old,
                new: submit.new,
            },
            required: submit.required,
            deadline: self.owner.now().saturating_add(submit.scope.native.as_ref().map_or(submit.within, |plan| {
                let remaining = plan.deadline.saturating_duration_since(tokio::time::Instant::now());
                submit.within.min(u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX))
            })),
            drain: None,
            durable: true,
            successor_may_receive: Default::default(),
        };
        let decision = self
            .owner
            .turn(slot, |s| match s.admit_replacement(request) {
                Ok(connect_session_runtime::AdmitOutcome::Accepted(effects)) => (Ok(()), effects),
                Ok(connect_session_runtime::AdmitOutcome::Replay(_)) => (Ok(()), Vec::new()),
                Err(refused) => (Err(refused), Vec::new()),
            });
        let refused = match decision {
            Ok(Ok(())) => return Ok(self.status(slot, &original)),
            Ok(Err(MoveError::Conflict | MoveError::StaleRevision)) => ReplaceRefusal::Conflict,
            Ok(Err(MoveError::NotPermitted)) => ReplaceRefusal::Forbidden,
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
        let prepared = self
            .carriers
            .lock()
            .get(original)
            .is_some_and(|entry| entry.prepared);
        match self
            .owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
        {
            Some(ReceiptState::Accepted) | None => ReplaceStatus::Accepted,
            // Strict gate 1: Preparing only once the target's allocation is
            // accepted, which the media path says by finishing preparation.
            Some(ReceiptState::Preparing) if prepared => ReplaceStatus::Preparing,
            Some(ReceiptState::Preparing) => ReplaceStatus::Accepted,
            Some(_) => ReplaceStatus::Committing,
        }
    }

    /// Wait for the accepted record of a submitted replace: woken by the
    /// durable worker when the write ends. The replayed record of a command
    /// accepted before (for example before a restart) answers as accepted.
    pub(crate) async fn accepted(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Result<AcceptView, ReplaceRefusal> {
        let waiting = {
            let mut live = self.carriers.lock();
            let entry = live.get_mut(original).ok_or(ReplaceRefusal::Stopped)?;
            if entry.accept_settled {
                None
            } else {
                let (tx, rx) = tokio::sync::oneshot::channel();
                entry.accept_waiters.push(tx);
                Some(rx)
            }
        };
        if let Some(rx) = waiting {
            match tokio::time::timeout(ACCEPT_WAIT, rx).await {
                Ok(Ok(())) => {}
                _ => return Err(ReplaceRefusal::Stopped),
            }
        }
        self.view(slot, original).ok_or(ReplaceRefusal::Stopped)
    }

    /// The record view of an accepted live replace, if it is accepted.
    pub(crate) fn view(&self, slot: SlotRef, original: &OriginalId) -> Option<AcceptView> {
        let (record_id, created_at, expires_at) = {
            let live = self.carriers.lock();
            let entry = live.get(original)?;
            if let Some(refused) = entry.accept_refused {
                let _ = refused;
                return None;
            }
            let record_id = entry
                .accepted
                .as_ref()
                .map(|a| a.record_id.clone())
                .or_else(|| {
                    entry
                        .replayed
                        .as_ref()
                        .map(|r| r.accepted.record_id.clone())
                })?;
            (
                record_id,
                entry.created_at,
                entry.record.expires_at.map(|ms| ms / 1000),
            )
        };
        let underlying = match self
            .owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
        {
            Some(ReceiptState::Preparing)
                if self
                    .carriers
                    .lock()
                    .get(original)
                    .is_some_and(|entry| entry.prepared) =>
            {
                connect_protocol::transitions::OperationState::Preparing
            }
            Some(ReceiptState::Accepted | ReceiptState::Preparing) | None => {
                connect_protocol::transitions::OperationState::Accepted
            }
            Some(_) => connect_protocol::transitions::OperationState::Committing,
        };
        Some(AcceptView {
            record_id,
            created_at,
            expires_at,
            underlying,
        })
    }

    /// Why the accepted record was refused, once its write ended.
    pub(crate) fn accept_refused(&self, original: &OriginalId) -> Option<ReplaceRefusal> {
        self.carriers
            .lock()
            .get(original)
            .and_then(|entry| entry.accept_refused)
    }

    /// Resolve the original under its exact tenant, principal and public ID.
    pub(crate) fn find(
        &self,
        key: &OperationKey,
    ) -> Option<(OriginalId, SlotRef, super::replace_submit::Named)> {
        let original = key.replacement_id()?;
        let live = self.carriers.lock();
        let entry = live.get(&original)?;
        (&entry.record.key == key).then(|| (original, entry.slot, entry.named.clone()))
    }

    /// The stored record of a replace this process does not hold live
    /// (after a restart, or forgotten): one durable read.
    pub(crate) fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        self.carriers.sink.stored(key)
    }

    #[cfg(test)]
    pub(crate) fn receipt_state_for_test(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Option<ReceiptState> {
        self.owner
            .receipt(slot, original)
            .ok()
            .flatten()
            .map(|r| r.state)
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
        if !self
            .owner
            .project_role_revision(connection, conversation, revision, role)
        {
            return;
        }
        let moving: Vec<(OriginalId, SlotRef, ParticipantId)> = self
            .carriers
            .lock()
            .iter()
            .filter(|(_, l)| &l.old == connection && l.finished.is_none())
            .map(|(o, l)| (o.clone(), l.slot, l.participant.clone()))
            .collect();
        for (original, slot, participant) in moving {
            self.carriers.deliver(
                slot,
                OwnerEvent::RoleChanged {
                    original: original.as_str().to_owned(),
                    participant: participant.as_str().to_owned(),
                    role: role.to_owned(),
                },
            );
        }
    }

    /// The target device left or lost its authority before or after the cut.
    pub(crate) fn target_lost(&self, slot: SlotRef, connection: &ConnectionId) {
        // The target memory goes with it: a later readiness or start finds
        // no allocation, and the leases it held are no longer current.
        self.carriers.forget_target(connection);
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
                .targets
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(original);
        }
    }
}

#[path = "replace_target.rs"]
mod target;

#[cfg(test)]
#[path = "replace_tests.rs"]
mod tests;
