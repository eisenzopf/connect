//! One membership turn, one durable append and one correlated completion.
//! The worker owns completion even if the initiating transport disappears.
use connect_durable::{
    session_journal::{Delivery, Fact, Phase},
    Cost, Durable, Error as Storage,
};
use connect_protocol::session_control::{Action, Request, Target};
use connect_session_runtime::{
    membership::{
        Actor, ConversationId, Decision, Grant, IdentityId, MembershipAction, MembershipRequest,
        MembershipStage, MembershipStamp, MembershipWrite, Original, PendingInvitation, Refusal,
        Role, SessionLimits,
    },
    OriginalId, ParticipantId, Runtime, SessionId, SessionKey, SlotRef, TenantId,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};
use tokio::{sync::oneshot, time::Instant};

#[path = "membership_journal/catalog.rs"]
mod catalog;
#[path = "membership_journal/consultation.rs"]
mod consultation;
pub(crate) mod counted;
#[path = "membership_journal/delivery.rs"]
pub(crate) mod delivery;
#[path = "membership_journal/end_attempt.rs"]
mod end_attempt;
#[path = "membership_journal/switch_turn.rs"]
mod switch_turn;
pub(crate) use switch_turn::{Following, Silences, SwitchTurn};
#[path = "membership_journal/host.rs"]
pub(crate) mod host;
#[path = "membership_journal/projection.rs"]
pub(crate) mod projection;
#[path = "membership_journal/replacement.rs"]
mod replacement;
#[path = "membership_journal/routed.rs"]
mod routed;
#[path = "membership_journal/routed_call.rs"]
mod routed_call;
#[path = "membership_journal/topology.rs"]
mod topology;
pub(crate) use catalog::Catalog;

#[path = "membership_journal/close_journal.rs"]
mod close_journal;
#[path = "membership_journal/grants.rs"]
mod grants;
#[path = "membership_journal/withdrawal.rs"]
mod withdrawal;
use connect_session_runtime::membership::{
    Conversation, ConversationLimits, Member as RuntimeMember,
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering as MemoryOrder},
    Mutex,
};
const SUBJECT_SESSION: i64 = 7;

/// An exact, currently admitted conversation appearance. Keys come from
/// provisioning. No requester can choose the mapping to the durable audience.
#[derive(Clone, Serialize, Deserialize, Eq, PartialEq, Debug)]
pub(crate) struct Member {
    pub principal: i64,
    pub kind: connect_protocol::provisioning::IdentityKind,
    pub identity: String,
    pub participant: String,
    pub epoch: u64,
    pub role: String,
}

/// Supplied by the conversation owner once per membership generation.
/// All aliases share one map, so an ambiguous spelling cannot pick a target.
pub(crate) struct Directory {
    pub tenant_k: i64,
    revoked: std::sync::RwLock<std::collections::HashSet<String>>,
    tenant_label: String,
    history: HashMap<String, Vec<Member>>,
    // Live profile data is private to this generation. Only the joined
    // observation freezes a label, never each command's whole audience.
    display_names: HashMap<String, String>,
    // The activation pins the exact provisioning epoch used to resolve names.
    // A standalone, unprovisioned shard has no Store witness.
    provisioning: Option<connect_store::RuntimeSessionDirectory>,
    conversation_revision: u64,
    owner_identity: IdentityId,
    closed: bool,
    pub conversation_k: i64,
    pub conversation: ConversationId,
    pub tenant: TenantId,
    members: HashMap<String, Arc<Member>>,
    owner: Arc<Mutex<Conversation>>,
    generation: AtomicU64,
    withdrawing: AtomicU64,
    propagation_failed: AtomicBool,
    // Receipt admission. Commands and topology hold it shared through their
    // commit; reconciliation, withdrawal and close hold it exclusively.
    //
    // Lock order for one Conversation, outermost first:
    //   room cell (`Host::activate`) -> invitation turn -> receipts
    //     -> Durable writer -> owner mutex.
    // A Store authority guard set may be held while `receipts` is taken
    // without waiting. Waiting for `receipts` holds no authority guard, room
    // cell or Durable transaction; a contended caller releases them first and
    // re-validates after the wait. A caller already inside a Durable
    // transaction (topology publication) may only try. Every wait is bounded by
    // the request deadline (`Refusal::Deadline`) and by server stop.
    receipts: counted::Receipts,
}

/// Wait for receipt admission until `expires` or server stop. The caller holds
/// nothing that a receipts writer can need; see the lock order on `receipts`.
pub(super) async fn await_receipts<G>(
    stop: Option<tokio_util::sync::CancellationToken>,
    expires: Instant,
    take: impl std::future::Future<Output = G>,
) -> Result<G, Refusal> {
    let stop = stop.unwrap_or_default();
    tokio::select! { biased;
        _ = stop.cancelled() => Err(Refusal::Unavailable),
        taken = tokio::time::timeout_at(expires, take) => taken.map_err(|_| Refusal::Deadline),
    }
}

/// The answer to a Session command once its Conversation has begun to close.
/// The Store's own check of a closed Conversation makes the same distinction:
/// work that only ends a Session finds nothing left to end.
fn closed_refusal(request: &Request) -> Refusal {
    if matches!(
        request.action,
        Action::End { .. } | Action::Leave { .. } | Action::Cancel { .. } | Action::Reject { .. }
    ) {
        Refusal::WrongState
    } else {
        Refusal::ConversationClosed
    }
}

impl Directory {
    fn publication_current(&self, generation: u64) -> bool {
        self.generation.load(MemoryOrder::Acquire) == generation
            && self.withdrawing.load(MemoryOrder::Acquire) == 0
            && !self.propagation_failed.load(MemoryOrder::Acquire)
    }

    pub fn new(
        tenant: TenantId,
        tenant_k: i64,
        conversation: ConversationId,
        conversation_k: i64,
        owner_id: IdentityId,
        revision: u64,
        rows: Vec<Member>,
    ) -> Result<Self, Refusal> {
        let mut members = HashMap::new();
        let mut keys = std::collections::HashSet::new();
        if tenant_k <= 0 || conversation_k <= 0 {
            return Err(Refusal::WrongScope);
        }
        let mut owner = Conversation::restore(
            conversation.clone(),
            owner_id.clone(),
            revision,
            ConversationLimits::default(),
        );
        for row in rows {
            if row.epoch == 0 || row.principal <= 0 || !keys.insert(row.principal) {
                return Err(Refusal::WrongScope);
            }
            let identity = IdentityId::new(&row.identity).map_err(|_| Refusal::InvalidRequest)?;
            let participant =
                ParticipantId::new(&row.participant).map_err(|_| Refusal::InvalidRequest)?;
            let role = Role::new(&row.role).map_err(|_| Refusal::InvalidRequest)?;
            owner.restore_member(
                participant,
                RuntimeMember {
                    identity,
                    epoch: row.epoch,
                    role,
                    active: true,
                },
            )?;
            let row = Arc::new(row);
            for key in [&row.identity, &row.participant] {
                if members
                    .insert(key.clone(), row.clone())
                    .is_some_and(|old| !Arc::ptr_eq(&old, &row))
                {
                    return Err(Refusal::WrongScope);
                }
            }
        }

        Ok(Self {
            revoked: Default::default(),
            tenant_label: tenant.as_str().to_owned(),
            history: HashMap::new(),
            display_names: HashMap::new(),
            provisioning: None,
            conversation_revision: revision,
            owner_identity: owner_id,
            closed: false,
            owner: Arc::new(Mutex::new(owner)),
            generation: AtomicU64::new(1),
            withdrawing: AtomicU64::new(0),
            propagation_failed: AtomicBool::new(false),
            receipts: Default::default(),
            tenant_k,
            conversation_k,
            tenant,
            conversation,
            members,
        })
    }

    pub fn tenant_name(&self) -> String {
        self.tenant_label.clone()
    }
    /// Whether the membership this was read from still stands.
    fn provisioned(&self) -> bool {
        self.provisioning.as_ref().is_none_or(|p| p.current())
    }
    pub fn revision(&self) -> u64 {
        self.conversation_revision
    }
    pub fn active_member(
        &self,
        alias: &str,
    ) -> Result<connect_protocol::membership::MemberView, Refusal> {
        let row = self.member(alias)?;
        if self
            .revoked
            .read()
            .map_err(|_| Refusal::Unavailable)?
            .contains(&row.identity)
        {
            return Err(Refusal::StaleEpoch);
        }
        Ok(connect_protocol::membership::MemberView {
            participant_id: row.participant.clone(),
            identity_id: row.identity.clone(),
            membership_epoch: row.epoch,
            kind: row.kind.clone(),
            conversation_id: self.conversation.as_str().into(),
            role: row.role.clone(),
            active: true,
            removal_reason: None,
        })
    }
    fn member(&self, key: &str) -> Result<&Member, Refusal> {
        self.members
            .get(key)
            .map(AsRef::as_ref)
            .ok_or(Refusal::Forbidden)
    }
    fn grant(&self, member: &Member, session: &SessionId) -> Result<Grant, Refusal> {
        Ok(Grant {
            conversation: self.conversation.clone(),
            session: session.clone(),
            participant: ParticipantId::new(&member.participant)
                .map_err(|_| Refusal::InvalidRequest)?,
            identity: IdentityId::new(&member.identity).map_err(|_| Refusal::InvalidRequest)?,
            epoch: member.epoch,
            role: Role::new(&member.role).map_err(|_| Refusal::InvalidRequest)?,
        })
    }
}

/// The service assigns the installation's stable numeric Session key.
/// An authenticated issuer, deadline and generation guard travel together.
#[derive(Clone)]
pub(crate) struct Admission {
    pub(crate) codec: Option<Arc<crate::canonical_session_codecs::aggregate::Plan>>,
    // Never deserialized. Only the local owner of an admitted explicit close
    // can attach this exact in-process child reservation.
    closing: Option<connect_session_runtime::membership::close::Ticket>,
    pub actor: Actor,
    pub session_k: i64,
    pub directory: Arc<Directory>,
    pub deadline: u64,
    pub occurred_ms: i64,
    pub initial: bool,
    pub pending: Option<PendingInvitation>,
    pub original_request: Option<Request>,
    /// The switch whose record this end or leave waits for.
    pub follows: Option<Following>,
    /// Whose sound this end or leave stops before it waits for a record.
    pub silences: Option<Silences>,
    /// Given up before this command waits for another change of its Session.
    pub intervals: Option<connect_store::RuntimeSessionIntervals>,
    pub gateway_digest: Option<String>,
    pub record_retention: Option<connect_protocol::record_retention::Policy>,
}

impl Admission {
    /// The change that holds the Session's turn may need the very intervals
    /// of this command to be recorded. Waiting with them would hold that
    /// record back until this command runs out.
    fn give_way(&self) {
        if let Some(intervals) = &self.intervals {
            intervals.give_up();
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_intent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    consultation_parent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    end_witness: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    codec: Option<crate::canonical_session_codecs::aggregate::Plan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reconnect_grace_ms: Option<u64>,
    tenant: String,
    request: Request,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original_request: Option<Request>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gateway_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    record_retention: Option<connect_protocol::record_retention::Policy>,
    issuer: Member,
    admin: bool,
    manage_sessions: bool,
    initial: bool,
    terminal: bool,
    base_revision: u64,
    revision: u64,
    // Frozen resolved targets, not a copy of the entire active directory.
    targets: Vec<Member>,
    // Read-only history shares never enter the roster or confer an issuer grant.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    shared: Vec<Member>,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    Applied { seq: i64, revision: u64, cost: Cost },
    Replay { revision: u64 },
}

type Gate = dyn Fn(&SessionId, &mut dyn FnMut() -> Result<SlotRef, Refusal>) -> Result<SlotRef, Refusal>
    + Send
    + Sync;

enum Stage {
    Replay(SlotRef, u64),
    Append(
        SlotRef,
        MembershipStamp,
        Fact,
        Box<Body>,
        connect_session_runtime::membership::Intent,
    ),
}

/// A pure owner turn can be used on the ordered reader during activation.
/// It cannot retain the durable handle or submit another worker job.
struct Turn {
    gate: Arc<Gate>,
    clock: Instant,
    limits: SessionLimits,
}

#[derive(Clone)]
pub(crate) struct Writer {
    pub catalog: Arc<Catalog>,
    pub delivery: Arc<delivery::DeliveryIndex>,
    pub views: Arc<projection::Views>,
    pub host: Arc<host::Host>,
    pub bindings: Arc<Mutex<Catalog>>,
    pub gate: Arc<Gate>,
    pub runtime: Arc<Runtime>,
    pub journal: Arc<Durable>,
    pub clock: Instant,
    pub limits: SessionLimits,
}

fn tick(clock: Instant) -> u64 {
    clock.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

fn check_policy(
    proposal: &projection::Proposal,
    request: &Request,
    intent: &connect_session_runtime::membership::Intent,
) -> Result<(), Refusal> {
    if !matches!(
        request.action,
        Action::Upgrade { .. } | Action::Renegotiate { .. }
    ) {
        return Ok(());
    }
    use connect_orchestration::typed::connection_selection::{
        step, Event, GuardValues, SessionUpdate, State,
    };
    let (_, row) = step(
        State {
            // Applied consumes the prepared update only. Engagement was
            // selected by the roster before the proposal was constructed.
            session_update: SessionUpdate::Preparing,
            ..Default::default()
        },
        Event::SessionUpdateApplied,
        &GuardValues {
            event_custody_matches_fact_custody: request.operation_id == intent.original.as_str()
                && intent
                    .session
                    .as_ref()
                    .is_some_and(|s| s.as_str() == request.session_id)
                && request.conversation_id == intent.conversation.as_str(),
            event_applied_witness: proposal.prepared(request, intent),
            ..Default::default()
        },
    )
    .map_err(|_| Refusal::WrongState)?;
    if row.effects != [connect_orchestration::Effect::JournalRecordSessionUpdate] {
        return Err(Refusal::WrongState);
    }
    Ok(())
}

impl Admission {
    /// The caller with the place this directory gives them, so a manager who
    /// is not in the call can still end it, cancel it or change its codecs.
    fn caller(&self) -> Result<Actor, Refusal> {
        let member = self.directory.member(self.actor.identity.as_str())?;
        Ok(Actor {
            place: Some((
                ParticipantId::new(&member.participant).map_err(|_| Refusal::InvalidRequest)?,
                member.epoch,
            )),
            ..self.actor.clone()
        })
    }

    fn prepare(
        &self,
        request: &Request,
        issuer: &Member,
        session: &SessionId,
    ) -> Result<(MembershipAction, Vec<Member>), Refusal> {
        if self.initial && !matches!(request.action, Action::Invite { .. }) {
            return Err(Refusal::WrongState);
        }
        if self.pending.is_some()
            && !matches!(
                request.action,
                Action::Accept { .. } | Action::Reject { .. }
            )
        {
            return Err(Refusal::WrongScope);
        }
        let directory = &self.directory;
        let id = |s: &str| ParticipantId::new(s).map_err(|_| Refusal::InvalidRequest);
        let mut targets = Vec::new();
        let action = match &request.action {
            Action::Invite { participants, .. } => {
                let mut invited = Vec::with_capacity(participants.len());
                for name in participants {
                    let Target::Member(name) =
                        Target::parse(name).map_err(|_| Refusal::InvalidRequest)?
                    else {
                        return Err(Refusal::WrongScope);
                    };
                    let member = directory.member(&name)?;
                    invited.push(directory.grant(member, session)?);
                    targets.push(member.clone());
                }
                if self.initial {
                    MembershipAction::Open {
                        creator: directory.grant(issuer, session)?,
                        invited,
                    }
                } else {
                    MembershipAction::Invite { invited }
                }
            }
            Action::Accept { .. } => match &self.pending {
                Some(t) => MembershipAction::Reply {
                    target: t.clone(),
                    reject: None,
                },
                None => MembershipAction::Accept,
            },
            Action::Reject { reason, .. } => match &self.pending {
                Some(t) => MembershipAction::Reply {
                    target: t.clone(),
                    reject: Some(reason.clone()),
                },
                None => MembershipAction::Reject {
                    reason: reason.clone(),
                },
            },
            Action::Cancel {
                reason,
                reason_code,
            } => MembershipAction::Cancel {
                by: id(&issuer.participant)?,
                epoch: issuer.epoch,
                reason: reason.clone(),
                reason_code: (*reason_code)
                    .try_into()
                    .map_err(|_| Refusal::InvalidRequest)?,
                cancelled_at: self.occurred_ms / 1000,
            },
            Action::Leave { participant_id } => MembershipAction::Leave {
                target: id(participant_id)?,
            },
            Action::Role {
                participant_id,
                role,
            } => MembershipAction::Role {
                target: id(participant_id)?,
                role: Role::new(role).map_err(|_| Refusal::InvalidRequest)?,
            },
            Action::End {
                reason_code,
                reason,
            } => MembershipAction::End {
                reason_code: (*reason_code)
                    .try_into()
                    .map_err(|_| Refusal::InvalidRequest)?,
                reason: reason.clone(),
            },
            Action::Upgrade { .. } => MembershipAction::Parameters { codec: false },
            Action::Renegotiate { .. } => MembershipAction::Parameters { codec: true },
        };
        Ok((action, targets))
    }
}

fn recipients(dir: &Directory, stamp: &MembershipStamp) -> Result<Vec<Delivery>, Refusal> {
    stamp
        .audience()
        .iter()
        .map(|member| {
            let known = dir.member(member.identity.as_str())?;
            if known.identity != member.identity.as_str()
                || known.participant != member.participant.as_str()
                || known.epoch != member.epoch
            {
                return Err(Refusal::StaleEpoch);
            }
            Ok(Delivery {
                recipient_k: known.principal,
                membership_epoch: Some(
                    known
                        .epoch
                        .try_into()
                        .map_err(|_| Refusal::InvalidRequest)?,
                ),
                projection: 1,
            })
        })
        .collect()
}

impl Writer {
    /// The precommit predicate is a single nonblocking comparison against the
    /// retained admission. The callback may only enqueue effects for this slot.
    pub fn execute(
        &self,
        admission: Admission,
        request: Request,
        current: impl Fn() -> bool + Send + Sync + 'static,
        publish: impl FnOnce(SlotRef, Decision) + Send + 'static,
    ) -> crate::back_reference::Work<'_, Result<Outcome, Refusal>> {
        self.execute_ordered(admission, request, current, move |slot, decision, _| {
            publish(slot, decision)
        })
    }

    pub(crate) fn execute_ordered(
        &self,
        admission: Admission,
        request: Request,
        current: impl Fn() -> bool + Send + Sync + 'static,
        publish: impl FnOnce(SlotRef, Decision, i64) + Send + 'static,
    ) -> crate::back_reference::Work<'_, Result<Outcome, Refusal>> {
        self.execute_with_task(admission, request, None, false, current, publish)
    }

    pub(crate) fn execute_with_task(
        &self,
        mut admission: Admission,
        mut request: Request,
        mut task: Option<Box<connect_store::RuntimeTaskSession>>,
        routed_shutdown: bool,
        current: impl Fn() -> bool + Send + Sync + 'static,
        publish: impl FnOnce(SlotRef, Decision, i64) + Send + 'static,
    ) -> crate::back_reference::Work<'_, Result<Outcome, Refusal>> {
        Box::pin(async move {
            let deadline = admission.deadline;
            let directory = admission.directory.clone();
            let generation = directory.generation.load(MemoryOrder::Acquire);
            if directory.withdrawing.load(MemoryOrder::Acquire) != 0
                || directory.propagation_failed.load(MemoryOrder::Acquire)
            {
                return Err(Refusal::Unavailable);
            }
            // A competing invitation decision or End must observe the published
            // revision or a rollback. Wait before taking the directory read guard
            // so priority withdrawals never queue behind an invitation waiter.
            let (invitation_turn, in_flight) =
                match self.views.invitation_turn(&admission, &request)? {
                    Some(turn) => {
                        let expires = self
                            .clock
                            .checked_add(std::time::Duration::from_millis(deadline))
                            .ok_or(Refusal::Unavailable)?;
                        let turn = match turn.clone().try_lock_owned() {
                            Ok(turn) => turn,
                            Err(_) => {
                                admission.give_way();
                                let turn = self.turn_for(&mut admission, &request, turn, &current);
                                tokio::time::timeout_at(expires, turn)
                                    .await
                                    .map_err(|_| Refusal::Unavailable)??
                            }
                        };
                        // The previous decision wakes a lifecycle writer before it
                        // releases this turn. Let that writer finish under the same
                        // absolute cutoff. A withdrawal invalidates the waiter even
                        // if its exclusive publication finishes before we resume.
                        let valid = || {
                            tick(self.clock) < deadline && directory.publication_current(generation)
                        };
                        if !valid() {
                            return Err(Refusal::Unavailable);
                        }
                        let permit = await_receipts(
                            self.host.stop(),
                            expires,
                            directory.receipts.clone().read_owned(),
                        )
                        .await?;
                        if !valid() {
                            return Err(Refusal::Unavailable);
                        }
                        (Some(turn), permit)
                    }
                    None => {
                        // Nothing is held here, so queue behind a writer rather than
                        // refuse. Re-validate the publication after the wait.
                        let expires = self
                            .clock
                            .checked_add(std::time::Duration::from_millis(deadline))
                            .ok_or(Refusal::Deadline)?;
                        let permit = await_receipts(
                            self.host.stop(),
                            expires,
                            directory.receipts.clone().read_owned(),
                        )
                        .await?;
                        if tick(self.clock) >= deadline {
                            return Err(Refusal::Deadline);
                        }
                        if !directory.publication_current(generation) {
                            return Err(Refusal::Unavailable);
                        }
                        (None, permit)
                    }
                };
            if let Some(revision) = admission
                .follows
                .as_ref()
                .and_then(|switch| switch.revision(request.expected_revision))
            {
                // The caller named the revision before the switch. The journal
                // keeps those words beside the revision this applies to.
                admission
                    .original_request
                    .get_or_insert_with(|| request.clone());
                request.expected_revision = Some(revision);
            }
            if admission.closing.is_none()
                && self
                    .host
                    .closure(directory.conversation.as_str())
                    .map_err(|_| Refusal::Unavailable)?
                    .is_some()
            {
                return Err(closed_refusal(&request));
            }
            directory.live_actor(&admission, &request)?;
            if self.host.installed()
                && task.is_none()
                && admission.closing.is_none()
                && matches!(request.action, Action::End { .. })
            {
                if let Some(refusal) = self.views.competing_end(&admission, &request)? {
                    if !current() || !directory.publication_current(generation) {
                        return Err(Refusal::Forbidden);
                    }
                    return Err(refusal);
                }
            }
            let address =
                SessionId::new(&request.session_id).map_err(|_| Refusal::InvalidRequest)?;
            let retained = admission;
            let admitted = directory.clone();
            let current = move || current() && admitted.publication_current(generation);
            let stage = loop {
                let found = self
                    .activate_if_cold(&retained, &address, generation)
                    .await?;
                #[cfg(test)]
                if let Some(slot) = found {
                    self.host.put_away_for_test(slot, &request.operation_id);
                }
                match self.turn().stage_bound(
                    &self.runtime,
                    retained.clone(),
                    request.clone(),
                    Some(self),
                    task.as_ref().map(|t| t.intent().to_owned()),
                ) {
                    Ok(stage) => break stage,
                    // An ended Session's slot is put away as soon as nothing
                    // holds it, also between that lookup and this turn. What
                    // was decided is saved, so look it up again. Each round
                    // has seen one slot go.
                    Err(Refusal::Unavailable)
                        if found.is_some_and(|slot| self.runtime.key(slot).is_err())
                            && tick(self.clock) < deadline => {}
                    Err(error) => {
                        // A conflict can disclose a saved original or the outcome of
                        // a competing decision. A revoked admission may observe neither.
                        if error.code() == "conflict" && !current() {
                            return Err(Refusal::Forbidden);
                        }
                        if matches!(error.code(), "conflict" | "invalid-request") {
                            if let Some(task) = task {
                                task.refused().map_err(|_| Refusal::Forbidden)?;
                            }
                        }
                        return Err(error);
                    }
                }
            };
            match stage {
                Stage::Replay(slot, revision) => {
                    self.host.retire_if_complete(slot);
                    // The Store already resolved exact task replays. A Session
                    // original alone cannot supply missing task provenance.
                    if task.is_some() {
                        return Err(Refusal::Conflict);
                    }
                    if !current() {
                        return Err(Refusal::Forbidden);
                    }
                    if tick(self.clock) >= deadline {
                        return Err(Refusal::Unavailable);
                    }
                    Ok(Outcome::Replay { revision })
                }
                Stage::Append(slot, stamp, mut fact, body, intent) => {
                    let mut retained = retained;
                    if let Some((_, at, _)) = stamp.end_issue() {
                        retained.occurred_ms = at;
                        fact.occurred_ms = at;
                    }
                    let (mut proposal, aggregate) = self
                        .views
                        .stage(&retained, &body.request, &intent)
                        .and_then(|mut proposal| {
                            proposal.widen(fact.deliveries.len());
                            check_policy(&proposal, &body.request, &intent)?;
                            if matches!(
                                body.request.action,
                                Action::Invite { .. } | Action::Accept { .. }
                            ) {
                                self.runtime.read_membership(slot, |roster| {
                                    self.delivery.reserve_end(
                                        &directory,
                                        roster,
                                        stamp.audience(),
                                        proposal.session_view(),
                                        &[],
                                    )
                                })??;
                            }
                            let aggregate = body
                                .codec
                                .as_ref()
                                .map(|plan| {
                                    if !plan.matches(&body.request, &body.issuer.identity, &fact) {
                                        return Err(Refusal::WrongScope);
                                    }
                                    plan.admission().map_err(|_| Refusal::Unavailable)
                                })
                                .transpose()?;
                            Ok((proposal, aggregate))
                        })
                        .inspect_err(|_| {
                            let _ = self.runtime.finish_membership(
                                &stamp,
                                tick(self.clock),
                                MembershipWrite::RolledBack,
                            );
                        })?;
                    let ending = matches!(body.request.action, Action::End { .. });
                    let installed_end = self.host.installed() && ending;
                    let departures = if ending {
                        self.delivery
                            .end_departures(&retained, &self.views, &body.request, &intent)
                            .inspect_err(|_| {
                                let _ = self.runtime.finish_membership(
                                    &stamp,
                                    tick(self.clock),
                                    MembershipWrite::RolledBack,
                                );
                            })?
                    } else {
                        Default::default()
                    };
                    let introduced = grants::introduced(intent.fact);
                    let views = self.views.clone();
                    let delivery = self.delivery.clone();
                    let host = self.host.clone();
                    let session_k = retained.session_k;
                    let held = grants::Grants::acquire(&directory, &address, &introduced)
                        .inspect_err(|_| {
                            let _ = self.runtime.finish_membership(
                                &stamp,
                                tick(self.clock),
                                MembershipWrite::RolledBack,
                            );
                        })?;
                    // Freeze the Task decision while the admission is live.
                    // Its signed draft travels with the private End attempt so
                    // restart can publish the same pair after proven release.
                    let mut aggregate = if let Some(task) = &mut task {
                        let staged = if aggregate.is_some() {
                            Err(Refusal::WrongScope)
                        } else {
                            task.stage(&self.journal, &fact, proposal.session_view())
                                .map_err(|_| Refusal::Unavailable)
                        };
                        Some(staged.inspect_err(|_| {
                            let _ = self.runtime.finish_membership(
                                &stamp,
                                tick(self.clock),
                                MembershipWrite::RolledBack,
                            );
                        })?)
                    } else {
                        aggregate
                    };
                    let (frozen, prefix) = if installed_end || !departures.is_empty() {
                        end_attempt::freeze(&fact, &departures, aggregate.as_ref()).inspect_err(
                            |_| {
                                let _ = self.runtime.finish_membership(
                                    &stamp,
                                    tick(self.clock),
                                    MembershipWrite::RolledBack,
                                );
                            },
                        )?
                    } else {
                        Default::default()
                    };
                    let mut issue_cost = Cost::default();
                    let current: Box<dyn Fn() -> bool + Send> = if installed_end {
                        let pin = Arc::new(current);
                        fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
                        issue_cost = host
                            .join_end(
                                slot,
                                &stamp,
                                &retained,
                                &body.request,
                                routed_shutdown,
                                self.clock,
                                &self.journal,
                                &mut fact,
                                aggregate.as_ref(),
                                &frozen,
                                pin.clone(),
                            )
                            .await
                            .inspect_err(|_| {
                                let _ = self.runtime.finish_membership(
                                    &stamp,
                                    tick(self.clock),
                                    MembershipWrite::RolledBack,
                                );
                            })?;
                        if let Some(task) = &mut task {
                            #[cfg(test)]
                            if connect_durable::fault::hit(
                                "task.end/expire-after-release",
                                &body.request.session_id,
                            ) {
                                // A mounted test uses a real short-lived credential.
                                let left = task.admission().expires_at * 1000
                                    - chrono::Utc::now().timestamp_millis();
                                assert!(left <= 3000);
                                tokio::time::sleep(std::time::Duration::from_millis(
                                    left.max(0) as u64 + 1,
                                ))
                                .await;
                            }
                            // Only the parent witness changes after release.
                            // The caller can no longer veto settlement.
                            aggregate = Some(
                                task.settle_end(&self.journal, &fact)
                                    .map_err(|_| Refusal::Unavailable)
                                    .inspect_err(|_| {
                                        let _ = self.runtime.finish_membership(
                                            &stamp,
                                            tick(self.clock),
                                            MembershipWrite::RolledBack,
                                        );
                                    })?,
                            );
                        }
                        // The end is physically released and its attempt
                        // settled: the public Settlement commits without the
                        // caller's pin (OPS-006, ALIGN-008), so a revoked
                        // caller cannot leave the Session ended but unread.
                        // Disclosure stays gated by the public caller's own
                        // check after the outcome (RTEST-319).
                        drop(pin);
                        Box::new(|| true)
                    } else {
                        Box::new(current)
                    };
                    let occurred_ms = fact.occurred_ms;
                    let confirmed = stamp.clone();
                    let role_update = host.role_update(slot, &body.request.action);
                    let loss = host::Loss::new(
                        &host,
                        &body.request.session_id,
                        views.foresee(&directory, &[&proposal]),
                    );
                    let lost = loss.clone();
                    let admission = proposal.admission();
                    receipt::submit(
                        self,
                        slot,
                        stamp,
                        fact,
                        aggregate,
                        prefix,
                        loss,
                        admission,
                        current,
                        move |slot, decision, seq| {
                            // The receipt owns this turn even if its caller disconnects.
                            let _invitation_turn = invitation_turn;
                            held.committed(&decision.releases);
                            // Set while the Store lacks this change: do our views hold it?
                            let mut unshown = Some(false);
                            let result = (|| {
                                if let Some(task) = task {
                                    task.publish(seq).map_err(|_| Refusal::Unavailable)?;
                                }
                                views.commit_live(proposal, seq, &confirmed, slot)?;
                                if let Some(apply) = role_update {
                                    apply(decision.revision);
                                }
                                unshown = Some(true);
                                #[cfg(test)]
                                lost.assert_foreseen(&views, &directory, session_k);
                                host.publish(&views, &directory, session_k)?;
                                unshown = None;
                                delivery.publish_end_departures(
                                    &body.request.session_id,
                                    departures,
                                    seq,
                                )?;
                                delivery.apply(
                                    &directory,
                                    &body,
                                    &decision,
                                    &views,
                                    occurred_ms,
                                )?;
                                Ok(())
                            })();
                            if result.is_err() {
                                directory
                                    .propagation_failed
                                    .store(true, MemoryOrder::Release);
                                if let Some(projected) = unshown {
                                    lost.silence(projected);
                                }
                            }
                            drop(in_flight);
                            drop(host.publication());
                            if result.is_ok() {
                                publish(slot, decision, seq);
                            } else {
                                host.dispatch(slot, decision);
                            }
                            if body.terminal && result.is_ok() {
                                host.retire_if_complete(slot);
                            }
                            result
                        },
                    )
                    .await
                    .map(|mut outcome| {
                        if let Outcome::Applied { cost, .. } = &mut outcome {
                            *cost = *cost + issue_cost;
                        }
                        outcome
                    })
                }
            }
        })
    }

    fn turn(&self) -> Turn {
        Turn {
            gate: self.gate.clone(),
            clock: self.clock,
            limits: self.limits,
        }
    }
}

impl Turn {
    #[cfg(test)]
    fn stage(
        &self,
        runtime: &Runtime,
        admission: Admission,
        request: Request,
        writer: Option<&Writer>,
    ) -> Result<Stage, Refusal> {
        self.stage_bound(runtime, admission, request, writer, None)
    }

    fn stage_bound(
        &self,
        runtime: &Runtime,
        admission: Admission,
        request: Request,
        writer: Option<&Writer>,
        task_intent: Option<String>,
    ) -> Result<Stage, Refusal> {
        self.stage_after(runtime, admission, request, writer, task_intent, None, None)
    }

    fn stage_after(
        &self,
        runtime: &Runtime,
        admission: Admission,
        mut request: Request,
        writer: Option<&Writer>,
        task_intent: Option<String>,
        invitation: Option<&MembershipStamp>,
        consultation_parent: Option<String>,
    ) -> Result<Stage, Refusal> {
        if tick(self.clock) >= admission.deadline {
            return Err(Refusal::Unavailable);
        }
        request.normalize().map_err(|_| Refusal::InvalidRequest)?;
        let dir = &admission.directory;
        let issuer = dir.member(admission.actor.identity.as_str())?;
        if issuer.identity != admission.actor.identity.as_str()
            || request.conversation_id != dir.conversation.as_str()
            || request
                .by_participant
                .as_ref()
                .is_some_and(|id| *id != issuer.participant)
            || admission.session_k <= 0
            || admission.occurred_ms <= 0
        {
            return Err(Refusal::Forbidden);
        }
        let session = SessionId::new(&request.session_id).map_err(|_| Refusal::InvalidRequest)?;
        let (action, targets) = admission.prepare(&request, issuer, &session)?;
        let key = SessionKey {
            tenant: dir.tenant.clone(),
            session,
        };
        // Bind only after validating the request. A known key that leaves
        // memory between activation and this turn must be recovered again.
        // A scratch replay owns a private directory with no live allocations.
        let reserve = || match writer {
            Some(writer) if admission.initial => {
                writer.bind_address(&key, dir, admission.session_k, true)
            }
            _ => Ok(false),
        };
        let slot = match runtime.resolve(&key) {
            Ok(slot) => {
                reserve()?;
                slot
            }
            Err(connect_session_runtime::RuntimeError::UnknownSession) if admission.initial => {
                (self.gate)(&key.session, &mut || {
                    if reserve()? {
                        return Err(Refusal::Unavailable);
                    }
                    runtime.open(key.clone()).map_err(|_| Refusal::Unavailable)
                })?
            }
            Err(_) => return Err(Refusal::Unavailable),
        };
        runtime.reserve_membership(slot, dir.conversation.clone(), self.limits)?;
        runtime.bind_membership_address(
            slot,
            [dir.tenant_k, dir.conversation_k, admission.session_k],
            &dir.owner,
        )?;
        let bytes = serde_jcs::to_vec(&(
            &request,
            &admission.original_request,
            &admission.gateway_digest,
            dir.tenant.as_str(),
            issuer.principal,
            issuer.epoch,
            issuer.participant.as_str(),
            dir.tenant_k,
            dir.conversation_k,
            admission.session_k,
        ))
        .map_err(|_| Refusal::InvalidRequest)?;
        // Keep ordinary digests stable. A public original cannot impersonate
        // an authenticated task attempt even when its wire name is known.
        if consultation_parent.is_some()
            && (!request.operation_id.starts_with("pvj_")
                || !matches!(
                    &request.action,
                    Action::Invite { .. } | Action::Accept { .. }
                )
                || admission.initial)
        {
            return Err(Refusal::WrongScope);
        }
        let digest: [u8; 32] = match (&task_intent, &consultation_parent) {
            (Some(intent), None) => Sha256::new()
                .chain_update(b"task-session/v1")
                .chain_update(intent.as_bytes())
                .chain_update(bytes)
                .finalize()
                .into(),
            (None, Some(parent)) => Sha256::new()
                .chain_update(b"consultation-child/v1")
                .chain_update((parent.len() as u64).to_le_bytes())
                .chain_update(parent.as_bytes())
                .chain_update(bytes)
                .finalize()
                .into(),
            (None, None) => Sha256::digest(bytes).into(),
            (Some(_), Some(_)) => return Err(Refusal::WrongScope),
        };
        let draft = MembershipRequest {
            actor: admission.caller()?,
            expected: request.expected_revision,
            deadline: admission.deadline,
            action,
            original: Original {
                id: OriginalId::new(&request.operation_id).map_err(|_| Refusal::InvalidRequest)?,
                digest: hex::encode(digest),
            },
        };
        let original = match writer {
            Some(w) => w
                .views
                .retained_original(&admission, &request.operation_id)?,
            None => None,
        };
        let stage = if let Some(first) = invitation {
            if original.is_some() || admission.initial || task_intent.is_some() {
                return Err(Refusal::Conflict);
            }
            runtime.stage_consultation_accept(first, tick(self.clock), draft)?
        } else {
            runtime.stage_membership_with_original(
                slot,
                tick(self.clock),
                draft,
                original.as_deref(),
            )?
        };
        let (stamp, intent) = match stage {
            MembershipStage::Replay { revision } => return Ok(Stage::Replay(slot, revision)),
            MembershipStage::Write { stamp, intent } => (stamp, intent),
        };
        let revision = intent.revision;
        let build = || -> Result<(Fact, Box<Body>), Refusal> {
            let phase = Phase::Immediate {
                mutation_id: request.operation_id.clone(),
                digest,
            };
            let mut deliveries = recipients(dir, &stamp)?;
            let mut seen: std::collections::HashSet<i64> =
                deliveries.iter().map(|d| d.recipient_k).collect();
            let mut shared = Vec::new();
            for reader in dir.history.get(&request.session_id).into_iter().flatten() {
                if !seen.insert(reader.principal) {
                    continue;
                }
                deliveries.push(Delivery {
                    recipient_k: reader.principal,
                    membership_epoch: Some(
                        reader
                            .epoch
                            .try_into()
                            .map_err(|_| Refusal::InvalidRequest)?,
                    ),
                    projection: 2,
                });
                shared.push(reader.clone());
            }
            let data = Box::new(Body {
                task_intent,
                consultation_parent,
                end_witness: None,
                codec: admission.codec.as_deref().cloned(),
                shared,
                reconnect_grace_ms: admission.initial.then_some(self.limits.reconnect_grace_ms),
                original_request: admission.original_request.clone(),
                gateway_digest: admission.gateway_digest.clone(),
                record_retention: admission
                    .record_retention
                    .clone()
                    .filter(|_| projection::is_terminal(&intent)),
                terminal: projection::is_terminal(&intent),
                tenant: dir.tenant.as_str().to_owned(),
                request,
                issuer: issuer.clone(),
                targets,
                initial: admission.initial,
                admin: admission.actor.admin,
                manage_sessions: admission.actor.manage_sessions,
                base_revision: intent.base_revision,
                revision,
            });
            let body = serde_jcs::to_vec(&data).map_err(|_| Refusal::InvalidRequest)?;
            Ok((
                Fact {
                    tenant_k: dir.tenant_k,
                    conversation_k: Some(dir.conversation_k),
                    session_k: Some(admission.session_k),
                    subject_kind: SUBJECT_SESSION,
                    subject_k: admission.session_k,
                    actor_k: issuer.principal,
                    revision: Some(revision.try_into().map_err(|_| Refusal::InvalidRequest)?),
                    occurred_ms: admission.occurred_ms,
                    phase,
                    body,
                    deliveries,
                },
                data,
            ))
        };
        let rollback = || {
            let _ =
                runtime.finish_membership(&stamp, tick(self.clock), MembershipWrite::RolledBack);
        };
        let (fact, body) = build().inspect_err(|_| rollback())?;
        Ok(Stage::Append(slot, stamp, fact, body, intent))
    }
}

#[path = "membership_journal/recovery.rs"]
mod recovery;

#[path = "membership_journal/receipt.rs"]
mod receipt;

#[cfg(test)]
#[path = "membership_journal/tests.rs"]
pub(crate) mod tests;
