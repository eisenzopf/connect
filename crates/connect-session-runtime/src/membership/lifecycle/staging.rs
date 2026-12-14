//! One outstanding journal proposal per owner. A private copy of the roster
//! runs the regular membership transitions against an isolated route view.
//! No route table, attachment, media ticket or live move is copied.
use super::*;
use crate::SlotRef;

mod proposal;

#[derive(Clone, Debug)]
pub enum MembershipAction {
    Open {
        creator: Grant,
        invited: Vec<Grant>,
    },
    Invite {
        invited: Vec<Grant>,
    },
    Accept,
    Reject {
        reason: String,
    },
    /// Queued answers retain the exact invitation and target appearance.
    Reply {
        target: PendingInvitation,
        reject: Option<String>,
    },
    Cancel {
        by: ParticipantId,
        epoch: u64,
        reason_code: u16,
        reason: String,
        cancelled_at: i64,
    },
    Leave {
        target: ParticipantId,
    },
    Role {
        target: ParticipantId,
        role: Role,
    },
}

#[derive(Clone, Debug)]
pub struct MembershipRequest {
    pub original: Original,
    pub actor: Actor,
    pub expected: Option<u64>,
    /// Exclusive deadline in the same monotonic ticks as the Session.
    pub deadline: u64,
    pub action: MembershipAction,
}

#[derive(Debug)]
struct Ticket {
    slot: SlotRef,
    deadline: u64,
    issuer: IdentityId,
    original: Original,
    audience: Vec<SessionMember>,
}

/// The allocation identity distinguishes even two attempts with the same
/// original, digest, slot and revision. Only the writer receives a stamp.
#[derive(Clone, Debug)]
pub struct MembershipStamp(Arc<Ticket>);

impl MembershipStamp {
    pub(crate) fn slot(&self) -> SlotRef {
        self.0.slot
    }
    pub fn deadline(&self) -> u64 {
        self.0.deadline
    }
    pub fn issuer(&self) -> &IdentityId {
        &self.0.issuer
    }
    pub fn original(&self) -> &Original {
        &self.0.original
    }
    /// Membership epochs in the same order as the intent's frozen audience.
    pub fn audience(&self) -> &[SessionMember] {
        &self.0.audience
    }
}

#[derive(Debug)]
#[must_use]
pub enum MembershipStage {
    Write {
        stamp: MembershipStamp,
        intent: Intent,
    },
    Replay {
        revision: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MembershipWrite {
    Committed,
    RolledBack,
    /// Keep exclusive ownership until the original writer resolves the outcome.
    Unknown,
}

struct Proposal {
    stamp: MembershipStamp,
    roster: SessionMembership,
    decision: Box<Decision>,
    submitted: bool,
    revoked: bool,
}

pub(crate) struct Owner {
    pub(crate) address: Option<(
        [i64; 3],
        Arc<std::sync::Mutex<crate::membership::Conversation>>,
    )>,
    live: SessionMembership,
    pending: Option<Proposal>,
    /// A confirmed write racing a forced authority or topology change needs
    /// recovery from the original durable record before another proposal.
    reload: bool,
}

impl Owner {
    pub(crate) fn new(
        conversation: ConversationId,
        session: SessionId,
        limits: SessionLimits,
    ) -> Self {
        let mut live = SessionMembership::new(conversation, session, limits);
        live.scoped_originals = true;
        Self {
            live,
            address: None,
            pending: None,
            reload: false,
        }
    }

    pub(crate) fn current(&self) -> Result<&SessionMembership, Refusal> {
        if self.reload {
            return Err(Refusal::Unavailable);
        }
        Ok(&self.live)
    }

    pub(crate) fn verify_recovered(&self, session: &Session) -> Result<(), Refusal> {
        if self.pending.is_some() || self.address.is_none() || self.live.phase == Phase::Reserved {
            return Err(Refusal::Unavailable);
        }
        self.current()?.require_routes(session)
    }

    /// Dropping an active roster also loses the targets for grant
    /// withdrawal. Only an unused reservation or a retired roster may go.
    pub(crate) fn holds_slot(&self) -> bool {
        self.reload
            || self.awaiting_write()
            || matches!(self.live.phase, Phase::Invited | Phase::Accepted)
    }

    pub(crate) fn awaiting_write(&self) -> bool {
        self.pending.as_ref().is_some_and(|p| p.submitted)
    }

    pub(crate) fn stage(
        &mut self,
        slot: SlotRef,
        session: &Session,
        request: MembershipRequest,
    ) -> Result<MembershipStage, Refusal> {
        self.current()?;
        let now = session.owner_tick();
        if now >= request.deadline {
            return Err(Refusal::Unavailable);
        }
        if let Some(old) = &self.pending {
            if old.submitted || now < old.stamp.deadline() {
                if old.stamp.issuer() == &request.actor.identity
                    && old.stamp.original().id == request.original.id
                    && old.stamp.original().digest != request.original.digest
                {
                    return Err(Refusal::Conflict);
                }
                return Err(Refusal::Unavailable);
            }
            self.pending = None;
        }
        let (mut roster, mut preview) = self.live.preview(session)?;
        let answer = request.decide(&mut roster, &mut preview)?;
        let mut decision = match answer {
            Answer::Replay { revision } => return Ok(MembershipStage::Replay { revision }),
            Answer::Applied(decision) => decision,
        };
        if session.fenced_for_end() || decision.revision > 9_007_199_254_740_991 {
            return Err(Refusal::Ended);
        }
        // No provisional effect may escape. Build real effects at publication
        // against the then-current attachment and route generations.
        decision.effects.clear();
        let intent = decision
            .intent
            .as_ref()
            .ok_or(Refusal::Unavailable)?
            .clone();
        let stamp = MembershipStamp(Arc::new(Ticket {
            slot,
            deadline: request.deadline,
            issuer: request.actor.identity,
            original: request.original,
            audience: roster.recipients(&intent)?,
        }));
        self.pending = Some(Proposal {
            stamp: stamp.clone(),
            roster,
            decision,
            submitted: false,
            revoked: false,
        });
        Ok(MembershipStage::Write { stamp, intent })
    }

    fn exact(&mut self, stamp: &MembershipStamp) -> Result<&mut Proposal, Refusal> {
        self.pending
            .as_mut()
            .filter(|p| Arc::ptr_eq(&p.stamp.0, &stamp.0))
            .ok_or(Refusal::Unavailable)
    }

    pub(crate) fn precommit(
        &mut self,
        session: &Session,
        stamp: &MembershipStamp,
        authorized: bool,
    ) -> Result<(), Refusal> {
        let proposal = self.exact(stamp)?;
        if proposal.submitted {
            return Err(Refusal::Conflict);
        }
        let checked = if !authorized || proposal.revoked {
            Err(Refusal::Forbidden)
        } else if session.owner_tick() >= stamp.deadline() {
            Err(Refusal::Unavailable)
        } else {
            proposal.check_base(session)
        };
        if checked.is_err() {
            self.pending = None;
            return checked;
        }
        proposal.submitted = true;
        Ok(())
    }

    pub(crate) fn finish(
        &mut self,
        session: &mut Session,
        stamp: &MembershipStamp,
        result: MembershipWrite,
    ) -> Result<Option<Decision>, Refusal> {
        let pending = self.exact(stamp)?;
        if result == MembershipWrite::RolledBack {
            self.pending = None;
            return Ok(None);
        }
        if !pending.submitted {
            return Err(Refusal::WrongState);
        }
        if result == MembershipWrite::Unknown {
            return Ok(None);
        }
        // An acknowledgement can legitimately arrive after the deadline.
        // A confirmed durable change may never be retried as a fresh write.
        let proposal = self.pending.take().ok_or(Refusal::Unavailable)?;
        match proposal.publish(session, &mut self.live) {
            Ok(decision) => Ok(Some(decision)),
            Err(error) => {
                self.reload = true;
                Err(error)
            }
        }
    }

    /// Physical closure also applies while the roster needs recovery.
    /// Start the grace deadline at loss of the last flow, even if the
    /// writer is still completing an earlier command.
    pub(crate) fn fence_now(
        &mut self,
        session: &mut Session,
        revocation: &Revocation,
    ) -> Result<Vec<Effect>, Refusal> {
        let live = &self.live;
        if live.conversation() != &revocation.conversation
            || !revocation.sessions.contains(live.session())
        {
            return Err(Refusal::WrongScope);
        }
        let id = &revocation.participant;
        let epoch = session
            .closing_epochs
            .get_or_insert_with(Default::default)
            .entry(id.clone())
            .or_default();
        *epoch = (*epoch).max(revocation.epoch);
        if session
            .permit_of(id)
            .is_some_and(|p| p.epoch <= revocation.epoch)
        {
            let had_public = session.public_participants() != 0;
            let effects = session.permit(id, None);
            if had_public && session.public_participants() == 0 {
                self.live.lost_last(session);
            }
            Ok(effects)
        } else {
            Ok(Vec::new())
        }
    }

    pub(crate) fn revoke(
        &mut self,
        session: &mut Session,
        revocation: &Revocation,
    ) -> Result<Decision, Refusal> {
        if self.reload {
            return Err(Refusal::Unavailable);
        }
        if revocation.conversation != self.live.conversation
            || !revocation.sessions.contains(&self.live.session)
        {
            return Err(Refusal::WrongScope);
        }
        let id = &revocation.participant;
        let fresh = revocation.epoch > self.live.closed_epoch(id);
        let decision = self.live.revoke(session, revocation)?;
        if fresh {
            if let Some(proposal) = self.pending.as_mut() {
                // A delayed closure of a prior epoch must survive publication
                // without fencing a newer, unrelated appearance. The proposal
                // may introduce a target not yet present in the live roster.
                let staged = proposal
                    .roster
                    .presence
                    .get(id)
                    .is_some_and(|p| p.state.live() && p.epoch <= revocation.epoch);
                let addressed = proposal
                    .stamp
                    .audience()
                    .iter()
                    .any(|m| &m.participant == id && m.epoch <= revocation.epoch);
                proposal.revoked |= decision.intent.is_some() || staged || addressed;
                proposal.roster.closed.insert(id.clone(), revocation.epoch);
            }
        }
        Ok(decision)
    }
}

#[cfg(test)]
mod tests;
