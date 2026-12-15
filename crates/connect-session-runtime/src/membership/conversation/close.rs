//! Explicit close belongs to the Conversation. A child can confirm only
//! its own joined release. Idle expiry cannot enter this command path.
use super::{Conversation, ConversationId, IdentityId, Original, Refusal, SessionId};
use crate::{OriginalId, TenantId};
use chart::{ConversationLifecycle as Phase, Event, GuardValues, State};
use connect_orchestration::{
    typed::{conversation_lifecycle as chart, Refusal as Denied},
    Effect,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

/// The original digest includes the submitted revision and close reason.
/// The immutable numeric key distinguishes incarnations of the public ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope {
    pub tenant: TenantId,
    pub conversation: ConversationId,
    pub conversation_key: i64,
    pub actor: IdentityId,
    pub epoch: u64,
    pub original: Original,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Child {
    pub session: SessionId,
    /// Stable installation Session key, never a recyclable runtime slot.
    pub generation: u64,
    pub operation: OriginalId,
}

/// Persist this set at admission, before asking a child to shut down.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    pub scope: Scope,
    pub revision: u64,
    pub children: Vec<Child>,
}

/// A late callback cannot satisfy a new reservation, even on an exact retry.
#[derive(Clone, Debug)]
pub struct Ticket(Arc<Plan>);

impl Ticket {
    pub fn plan(&self) -> &Plan {
        &self.0
    }
}

#[derive(Debug)]
pub enum Action {
    /// Submit only the admission. The reservation prevents concurrent edits.
    Reserve(Ticket),
    /// The admission committed. Fence the scope and join this set once.
    EndOwned(Ticket),
    /// Immediate for an empty set, otherwise Final linked to the admission.
    Append(Ticket),
    /// No effect on replay or while waiting for the remaining originals.
    Pending,
    Refused,
    Closed {
        revision: u64,
        sequence: i64,
    },
}

#[derive(Clone, Debug)]
pub enum Observation {
    Admitted(i64),
    AdmissionRefused,
    /// Evidence from the child owner after the actual physical join.
    Joined {
        child: Child,
        release_sequence: i64,
    },
    Committed(i64),
    /// Neither time passing nor an unsuccessful release proves a join.
    Unresolved,
}

pub(super) struct Pending {
    ticket: Ticket,
    state: State,
    children: BTreeMap<SessionId, (u64, OriginalId, Option<i64>)>,
    recovering: bool,
    releases: BTreeSet<i64>,
    remaining: usize,
    admission: Option<i64>,
    latest: i64,
}

fn step(
    state: State,
    event: Event,
    facts: GuardValues,
    effects: &[Effect],
) -> Result<State, Refusal> {
    let (next, selected) = chart::step(state, event, &facts).map_err(|r| match r {
        Denied::GuardRejected("currentRevision") => Refusal::StaleRevision,
        Denied::GuardRejected("finiteCapacity") => Refusal::Capacity,
        Denied::GuardRejected(_) => Refusal::Forbidden,
        Denied::OutOfState => Refusal::WrongState,
    })?;
    (selected.effects == effects)
        .then_some(next)
        .ok_or(Refusal::WrongState)
}

impl Pending {
    fn reserve(
        plan: Plan,
        expected: Option<u64>,
        authorized: bool,
        capacity: usize,
    ) -> Result<Self, Refusal> {
        if plan.scope.conversation_key <= 0
            || plan.scope.epoch == 0
            || plan.revision >= 9_007_199_254_740_991
            || plan.scope.original.digest.is_empty()
        {
            return Err(Refusal::InvalidRequest);
        }
        let count = plan.children.len();
        let (event, effects): (_, &[Effect]) = if count == 0 {
            (
                Event::ConversationCloseEmpty,
                &[Effect::AuthorityCloseScope, Effect::JournalClose],
            )
        } else {
            (
                Event::ConversationCloseOwned,
                &[Effect::JournalReserveClose],
            )
        };
        let state = step(
            State {
                conversation_lifecycle: Phase::Open,
            },
            event,
            GuardValues {
                fact_current_authority: authorized,
                fact_revision: Some(plan.revision),
                event_revision: expected.or(Some(plan.revision)),
                fact_reserved_capacity: capacity >= count.saturating_add(1),
                fact_owned_set_empty: count == 0,
                fact_owned_set_nonempty: count > 0,
                ..Default::default()
            },
            effects,
        )?;
        let mut children = BTreeMap::new();
        let mut operations = BTreeSet::new();
        let mut generations = BTreeSet::new();
        for child in &plan.children {
            if child.generation == 0
                || child.generation > i64::MAX as u64
                || child.operation == plan.scope.original.id
                || !operations.insert(&child.operation)
                || !generations.insert(child.generation)
                || children
                    .insert(
                        child.session.clone(),
                        (child.generation, child.operation.clone(), None),
                    )
                    .is_some()
            {
                return Err(Refusal::InvalidRequest);
            }
        }
        Ok(Self {
            ticket: Ticket(Arc::new(plan)),
            state,
            children,
            recovering: false,
            releases: BTreeSet::new(),
            remaining: count,
            latest: 0,
            admission: None,
        })
    }

    pub(super) fn closed(&self) -> bool {
        self.state.conversation_lifecycle == Phase::Closed
    }

    fn status(&self) -> Action {
        if self.closed() {
            Action::Closed {
                revision: self.ticket.plan().revision + 1,
                sequence: self.latest,
            }
        } else {
            Action::Pending
        }
    }

    fn observe(&mut self, ticket: &Ticket, observation: Observation) -> Result<Action, Refusal> {
        let correlated = Arc::ptr_eq(&self.ticket.0, &ticket.0);
        if !correlated {
            return Err(Refusal::WrongScope);
        }
        let facts = |seq: i64| GuardValues {
            event_custody_matches_fact_custody: correlated,
            event_applied_witness: seq > 0,
            ..Default::default()
        };
        match observation {
            Observation::Admitted(seq) => {
                if self.admission == Some(seq) {
                    return Ok(self.status());
                }
                self.state = step(
                    self.state,
                    Event::CloseAdmitted,
                    facts(seq),
                    &[Effect::AuthorityCloseScope, Effect::WorkerEndOwnedSessions],
                )?;
                self.admission = Some(seq);
                self.latest = seq;
                Ok(Action::EndOwned(self.ticket.clone()))
            }
            Observation::AdmissionRefused => {
                self.state = step(
                    self.state,
                    Event::CloseAdmissionRefused,
                    GuardValues {
                        event_definitely_not_applied: true,
                        ..facts(0)
                    },
                    &[],
                )?;
                Ok(Action::Refused)
            }
            Observation::Unresolved => Ok(self.status()),
            Observation::Joined {
                child,
                release_sequence: seq,
            } => {
                let admission = self.admission.ok_or(Refusal::WrongState)?;
                let (generation, operation, prior) = self
                    .children
                    .get_mut(&child.session)
                    .ok_or(Refusal::WrongScope)?;
                if child.generation != *generation
                    || child.operation != *operation
                    || seq <= admission
                {
                    return Err(Refusal::WrongScope);
                }
                if let Some(old) = prior {
                    return if *old == seq {
                        Ok(self.status())
                    } else {
                        Err(Refusal::Conflict)
                    };
                }
                if self.releases.contains(&seq) {
                    return Err(Refusal::Conflict);
                }
                if self.remaining == 1 {
                    self.state = step(
                        self.state,
                        Event::CloseChildrenJoined,
                        GuardValues {
                            fact_owned_set_joined: true,
                            ..facts(seq)
                        },
                        &[Effect::JournalClose],
                    )?;
                }
                self.releases.insert(seq);
                *prior = Some(seq);
                self.remaining -= 1;
                self.latest = self.latest.max(seq);
                Ok(if self.remaining == 0 {
                    Action::Append(self.ticket.clone())
                } else {
                    Action::Pending
                })
            }
            Observation::Committed(seq) => {
                if self.closed() && self.latest == seq {
                    return Ok(self.status());
                }
                if seq <= self.latest || self.remaining != 0 {
                    return Err(Refusal::WrongState);
                }
                self.state = step(
                    self.state,
                    Event::ConversationClosedAndJoined,
                    facts(seq),
                    &[],
                )?;
                self.latest = seq;
                Ok(self.status())
            }
        }
    }
}

impl Conversation {
    fn active_close_grant(&self, scope: &Scope) -> bool {
        scope.conversation == self.id
            && self
                .active_participant(&scope.actor)
                .and_then(|p| self.members.get(p))
                .is_some_and(|m| m.epoch == scope.epoch)
    }

    /// The journal reservation may allow one ordinary authorized end
    /// through this fence. It can grant neither an unrelated command nor
    /// a new issue of a child recovered after a crash.
    pub fn joining_child(&self, ticket: &Ticket, child: &Child) -> bool {
        self.close.as_ref().is_some_and(|pending| {
            !self.fenced
                && !pending.recovering
                && pending.state.conversation_lifecycle == Phase::Joining
                && Arc::ptr_eq(&pending.ticket.0, &ticket.0)
                && self.active_close_grant(&ticket.plan().scope)
                && pending.children.get(&child.session).is_some_and(
                    |(generation, operation, seq)| {
                        seq.is_none()
                            && *generation == child.generation
                            && *operation == child.operation
                    },
                )
        })
    }

    fn covers_sessions(&self, pending: &Pending) -> bool {
        self.sessions <= pending.children.len()
            && self.dependents.values().all(|set| {
                set.keys()
                    .all(|session| pending.children.contains_key(session))
            })
    }

    /// The caller freezes the complete roster under the current revision.
    /// Capacity includes one close owner and one slot per release obligation.
    pub fn start_close(
        &mut self,
        scope: Scope,
        expected: Option<u64>,
        authorized: bool,
        children: Vec<Child>,
        capacity: usize,
    ) -> Result<Action, Refusal> {
        if !authorized || !self.active_close_grant(&scope) {
            return Err(Refusal::Forbidden);
        }
        if let Some(pending) = &self.close {
            let plan = pending.ticket.plan();
            if plan.scope != scope || expected.is_some_and(|r| r != plan.revision) {
                return Err(Refusal::Conflict);
            }
            return Ok(pending.status());
        }
        let pending = self.prepare_close(scope, expected, authorized, children, capacity)?;
        let ticket = pending.ticket.clone();
        let action = if pending.children.is_empty() {
            Action::Append(ticket)
        } else {
            Action::Reserve(ticket)
        };
        self.close = Some(Box::new(pending));
        Ok(action)
    }

    fn prepare_close(
        &self,
        scope: Scope,
        expected: Option<u64>,
        authorized: bool,
        children: Vec<Child>,
        capacity: usize,
    ) -> Result<Pending, Refusal> {
        if self.is_fenced() || !self.unconfirmed.is_empty() {
            return Err(Refusal::Unavailable);
        }
        if self
            .originals
            .check(&scope.original.id, &scope.original.digest)?
            .is_some()
        {
            return Err(Refusal::Conflict);
        }
        let pending = Pending::reserve(
            Plan {
                scope,
                revision: self.revision,
                children,
            },
            expected,
            authorized,
            capacity,
        )?;
        if !self.covers_sessions(&pending) {
            return Err(Refusal::WrongScope);
        }
        Ok(pending)
    }

    /// Only a confirmed journal commit publishes Closed. An uncertain
    /// writer response keeps the original reserved for reconciliation.
    pub fn observe_close(
        &mut self,
        ticket: &Ticket,
        observation: Observation,
    ) -> Result<Action, Refusal> {
        let close = self.close.as_mut().ok_or(Refusal::WrongState)?;
        let action = close.observe(ticket, observation)?;
        match action {
            Action::Refused => self.close = None,
            Action::Closed { revision, .. } => self.revision = revision,
            _ => {}
        }
        Ok(action)
    }
}

/// An empty close has a single journal boundary. Keep its YAML decision
/// private under the caller's exclusive admission guard until that write
/// commits or becomes uncertain. A proven rollback discards this proposal
/// without applying CloseAdmissionRefused, which belongs to owned Sessions.
pub struct EmptyProposal {
    owner: Arc<Mutex<Conversation>>,
    pending: Box<Pending>,
}

impl EmptyProposal {
    pub fn stage(
        owner: &Arc<Mutex<Conversation>>,
        scope: Scope,
        expected: Option<u64>,
        authorized: bool,
        capacity: usize,
    ) -> Result<Self, Refusal> {
        let current = owner.lock().map_err(|_| Refusal::Unavailable)?;
        if !authorized || !current.active_close_grant(&scope) {
            return Err(Refusal::Forbidden);
        }
        let pending = current.prepare_close(scope, expected, authorized, vec![], capacity)?;
        Ok(Self {
            owner: owner.clone(),
            pending: Box::new(pending),
        })
    }

    pub fn ticket(&self) -> &Ticket {
        &self.pending.ticket
    }

    pub fn install(self) -> Result<(), Refusal> {
        let mut owner = self.owner.lock().map_err(|_| Refusal::Unavailable)?;
        if owner.is_fenced()
            || owner.revision != self.pending.ticket.plan().revision
            || !owner.unconfirmed.is_empty()
            || !owner.covers_sessions(&self.pending)
        {
            owner.fenced = true;
            return Err(Refusal::Unavailable);
        }
        owner.close = Some(self.pending);
        Ok(())
    }
}

/// Recovered tickets correlate observations only. They never instruct a
/// worker to resubmit a child end that might already have taken effect.
#[derive(Debug)]
pub enum Recovery {
    Reconcile(Ticket),
    Finalize(Ticket),
    Closed { revision: u64, sequence: i64 },
}

impl Conversation {
    /// Fold one verified journal original and its ordered evidence into a
    /// cold owner. Install nothing on malformed input. The original admission
    /// is evidence of past authorization only. Replay checks current rights.
    pub fn recover_close(
        &mut self,
        plan: Plan,
        admission: Option<i64>,
        joined: &[(Child, i64)],
        committed: Option<i64>,
        capacity: usize,
    ) -> Result<Recovery, Refusal> {
        if self.is_fenced()
            || !self.unconfirmed.is_empty()
            || plan.scope.conversation != self.id
            || plan.revision != self.revision
            || admission.is_some() == plan.children.is_empty()
            || (admission.is_none() && committed.is_none())
            || joined.len() > plan.children.len()
        {
            return Err(Refusal::WrongScope);
        }
        let mut pending = Pending::reserve(plan, Some(self.revision), true, capacity)?;
        pending.recovering = true;
        if !self.covers_sessions(&pending) {
            return Err(Refusal::WrongScope);
        }
        let ticket = pending.ticket.clone();
        if let Some(seq) = admission {
            pending.observe(&ticket, Observation::Admitted(seq))?;
        }
        for (child, seq) in joined {
            if *seq <= pending.latest {
                return Err(Refusal::Conflict);
            }
            pending.observe(
                &ticket,
                Observation::Joined {
                    child: child.clone(),
                    release_sequence: *seq,
                },
            )?;
        }
        let recovered = if let Some(seq) = committed {
            let Action::Closed { revision, sequence } =
                pending.observe(&ticket, Observation::Committed(seq))?
            else {
                return Err(Refusal::WrongState);
            };
            self.revision = revision;
            Recovery::Closed { revision, sequence }
        } else if pending.remaining == 0 {
            Recovery::Finalize(ticket)
        } else {
            Recovery::Reconcile(ticket)
        };
        self.close = Some(Box::new(pending));
        Ok(recovered)
    }
}
