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
pub(crate) use catalog::Catalog;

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
    pub identity: String,
    pub participant: String,
    pub epoch: u64,
    pub role: String,
}

/// Supplied by the conversation owner once per membership generation.
/// All aliases share one map, so an ambiguous spelling cannot pick a target.
pub(crate) struct Directory {
    pub tenant_k: i64,
    pub conversation_k: i64,
    pub conversation: ConversationId,
    pub tenant: TenantId,
    members: HashMap<String, Arc<Member>>,
    owner: Arc<Mutex<Conversation>>,
    generation: AtomicU64,
    withdrawing: AtomicU64,
    propagation_failed: AtomicBool,
    receipts: Arc<tokio::sync::RwLock<()>>,
}

impl Directory {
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
        if tenant_k <= 0 || conversation_k <= 0 || rows.is_empty() {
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
        if owner.participant_of(&owner_id).is_none() {
            return Err(Refusal::WrongScope);
        }
        Ok(Self {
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
pub(crate) struct Admission {
    pub actor: Actor,
    pub session_k: i64,
    pub directory: Arc<Directory>,
    pub deadline: u64,
    pub occurred_ms: i64,
    pub initial: bool,
    pub pending: Option<PendingInvitation>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    tenant: String,
    request: Request,
    issuer: Member,
    admin: bool,
    manage_sessions: bool,
    initial: bool,
    base_revision: u64,
    revision: u64,
    // Frozen resolved targets, not a copy of the entire active directory.
    targets: Vec<Member>,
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
    Replay(u64),
    Append(SlotRef, MembershipStamp, Fact, Vec<(ParticipantId, u64)>),
}

/// A pure owner turn can be used on the ordered reader during activation.
/// It cannot retain the durable handle or submit another worker job.
struct Turn {
    gate: Arc<Gate>,
    clock: Instant,
    limits: SessionLimits,
}

pub(crate) struct Writer {
    pub catalog: Arc<Catalog>,
    pub bindings: Mutex<Catalog>,
    pub gate: Arc<Gate>,
    pub runtime: Arc<Runtime>,
    pub journal: Arc<Durable>,
    pub clock: Instant,
    pub limits: SessionLimits,
}

fn tick(clock: Instant) -> u64 {
    clock.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

impl Admission {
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
            Action::Upgrade { .. } | Action::Renegotiate { .. } | Action::End { .. } => {
                return Err(Refusal::InvalidRequest)
            }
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
    pub async fn execute(
        &self,
        admission: Admission,
        request: Request,
        current: impl FnOnce() -> bool + Send + 'static,
        publish: impl FnOnce(SlotRef, Decision) + Send + 'static,
    ) -> Result<Outcome, Refusal> {
        let deadline = admission.deadline;
        let directory = admission.directory.clone();
        let generation = directory.generation.load(MemoryOrder::Acquire);
        if directory.withdrawing.load(MemoryOrder::Acquire) != 0 {
            return Err(Refusal::Unavailable);
        }
        // Shared by ordinary requests, including after cancellation. Only
        // the ordered publication of a priority withdrawal needs exclusivity.
        let in_flight = directory
            .receipts
            .clone()
            .try_read_owned()
            .map_err(|_| Refusal::Unavailable)?;
        directory.live_actor(&admission.actor)?;
        let address = SessionId::new(&request.session_id).map_err(|_| Refusal::InvalidRequest)?;
        self.activate_if_cold(&admission, &address, generation)
            .await?;
        let admitted = directory.clone();
        let current =
            move || current() && admitted.generation.load(MemoryOrder::Acquire) == generation;
        match self
            .turn()
            .stage(&self.runtime, admission, request, Some(self))?
        {
            Stage::Replay(revision) => {
                if !current() {
                    return Err(Refusal::Forbidden);
                }
                if tick(self.clock) >= deadline {
                    return Err(Refusal::Unavailable);
                }
                Ok(Outcome::Replay { revision })
            }
            Stage::Append(slot, stamp, fact, introduced) => {
                let held = grants::Grants::acquire(&directory, &address, &introduced).inspect_err(
                    |_| {
                        let _ = self.runtime.finish_membership(
                            &stamp,
                            tick(self.clock),
                            MembershipWrite::RolledBack,
                        );
                    },
                )?;
                receipt::submit(self, slot, stamp, fact, current, move |slot, decision| {
                    held.committed(&decision.releases);
                    drop(in_flight);
                    publish(slot, decision)
                })
                .await
            }
        }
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
    fn stage(
        &self,
        runtime: &Runtime,
        admission: Admission,
        mut request: Request,
        writer: Option<&Writer>,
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
            dir.tenant.as_str(),
            issuer.principal,
            issuer.epoch,
            issuer.participant.as_str(),
            dir.tenant_k,
            dir.conversation_k,
            admission.session_k,
        ))
        .map_err(|_| Refusal::InvalidRequest)?;
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        let draft = MembershipRequest {
            actor: admission.actor.clone(),
            expected: request.expected_revision,
            deadline: admission.deadline,
            action,
            original: Original {
                id: OriginalId::new(&request.operation_id).map_err(|_| Refusal::InvalidRequest)?,
                digest: hex::encode(digest),
            },
        };
        let (stamp, intent) = match runtime.stage_membership(slot, tick(self.clock), draft)? {
            MembershipStage::Replay { revision } => return Ok(Stage::Replay(revision)),
            MembershipStage::Write { stamp, intent } => (stamp, intent),
        };
        let revision = intent.revision;
        let build = || -> Result<Fact, Refusal> {
            let phase = Phase::Immediate {
                mutation_id: request.operation_id.clone(),
                digest,
            };
            let deliveries = recipients(dir, &stamp)?;
            let body = serde_jcs::to_vec(&Body {
                tenant: dir.tenant.as_str().to_owned(),
                request,
                issuer: issuer.clone(),
                targets,
                initial: admission.initial,
                admin: admission.actor.admin,
                manage_sessions: admission.actor.manage_sessions,
                base_revision: intent.base_revision,
                revision,
            })
            .map_err(|_| Refusal::InvalidRequest)?;
            Ok(Fact {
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
            })
        };
        let rollback = || {
            let _ =
                runtime.finish_membership(&stamp, tick(self.clock), MembershipWrite::RolledBack);
        };
        let fact = build().inspect_err(|_| rollback())?;
        Ok(Stage::Append(
            slot,
            stamp,
            fact,
            grants::introduced(intent.fact),
        ))
    }
}

#[path = "membership_journal/recovery.rs"]
mod recovery;

#[path = "membership_journal/receipt.rs"]
mod receipt;

#[cfg(test)]
#[path = "membership_journal/tests.rs"]
pub(crate) mod tests;
