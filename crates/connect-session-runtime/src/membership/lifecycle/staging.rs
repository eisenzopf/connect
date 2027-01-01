//! One outstanding journal proposal per owner. A private copy of the roster
//! runs the regular membership transitions against an isolated route view.
//! No route table, attachment, media ticket or live move is copied.
use super::*;
use crate::SlotRef;

mod media;
mod proposal;

#[derive(Clone, Debug)]
pub enum MembershipAction {
    /// A confirmed movement from the authenticated media owner. This
    /// records an effect and cannot originate from a public Session command.
    ConfirmTopology {
        handoff: Option<(ParticipantId, u64, Role, ParticipantId, u64, bool)>,
        /// The published cut of this handoff, if the owner followed it. Its
        /// reservation of revision `expected + 1` is then committed as is.
        reservation: Option<crate::CutAttempt>,
    },
    Open {
        creator: Grant,
        invited: Vec<Grant>,
    },
    Invite {
        invited: Vec<Grant>,
    },
    End {
        reason_code: u16,
        reason: String,
    },
    Parameters {
        codec: bool,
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
    // A reservation may wait behind other jobs on the ordered writer. Only
    // the final check can authorize publication. A prior fence wins this race.
    approval: std::sync::OnceLock<Result<(), Refusal>>,
    // Once an end is durably issued, its known release is recorded under this
    // separate decision. Withdrawing an audience member cannot recall the
    // physical end, so it must not discard the original's settlement.
    settlement: std::sync::OnceLock<Result<(), Refusal>>,
    #[cfg(test)]
    refusal_row: std::sync::OnceLock<&'static str>,
    confirmed: std::sync::OnceLock<(Arc<MembershipOriginal>, Option<Box<Decision>>)>,
    // Sequence, original time and frozen command + audience fingerprint.
    // A fresh reply lease for a confirmed release must reuse this attempt.
    end_issue: Arc<std::sync::OnceLock<(i64, i64, [u8; 32])>>,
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
    /// Only a successfully published decision can supply a retained original.
    pub fn confirmed_original(&self) -> Option<Arc<MembershipOriginal>> {
        self.0.confirmed.get().map(|(original, _)| original.clone())
    }

    /// Only the paired acceptance has a second delivery decision.
    pub fn confirmed_consultation_accept(&self) -> Option<&Decision> {
        self.0.confirmed.get()?.1.as_deref()
    }

    pub fn end_issue(&self) -> Option<(i64, i64, [u8; 32])> {
        self.0.end_issue.get().copied()
    }

    pub fn record_end_issue(
        &self,
        seq: i64,
        at: i64,
        fingerprint: [u8; 32],
    ) -> Result<(), Refusal> {
        if seq <= 0 || seq == i64::MAX || at <= 0 {
            return Err(Refusal::InvalidRequest);
        }
        self.0
            .end_issue
            .set((seq, at, fingerprint))
            .map_err(|_| Refusal::Conflict)
    }

    pub(crate) fn approve(&self, now: u64, authorized: bool) -> Result<(), Refusal> {
        let check = if !authorized {
            Err(Refusal::Forbidden)
        } else if now >= self.deadline() {
            Err(Refusal::Unavailable)
        } else {
            Ok(())
        };
        self.gate().set(check).map_err(|_| Refusal::Forbidden)?;
        check
    }

    /// The decision that governs this ticket's next journal commit.
    fn gate(&self) -> &std::sync::OnceLock<Result<(), Refusal>> {
        if self.end_issue().is_some() {
            &self.0.settlement
        } else {
            &self.0.approval
        }
    }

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

/// The owner can prove non-application locally until it hands out a
/// reservation. After that, only the original writer can prove rollback.
enum Disposal {
    NeverSubmitted,
    Writer(MembershipWrite),
}

struct Proposal {
    acceptance: Option<Box<Proposal>>,
    stamp: MembershipStamp,
    roster: SessionMembership,
    decision: Box<Decision>,
    end_fence: Option<Arc<()>>,
    end_confirmed: bool,
    issuing_end: bool,
    retryable: bool,
    submitted: bool,
    revoked: bool,
    reserved: Option<crate::CutAttempt>,
    confirms_handoff: bool,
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
        retained: Option<&MembershipOriginal>,
    ) -> Result<MembershipStage, Refusal> {
        self.current()?;
        let now = session.owner_tick();
        if now >= request.deadline {
            return Err(Refusal::Unavailable);
        }
        if let Some(old) = self.pending.as_mut().filter(|old| old.end_fence.is_some()) {
            if retained.is_some() {
                return Err(Refusal::Unavailable);
            }
            // Reissue custody, never the physical operation. Only the same
            // authenticated original with proven rollback may resume a join.
            if old.stamp.issuer() != &request.actor.identity
                || old.stamp.original().id != request.original.id
            {
                return Err(Refusal::Ended);
            }
            if old.stamp.original() != &request.original
                || !matches!(request.action, MembershipAction::End { .. })
            {
                return Err(Refusal::Conflict);
            }
            if !old.retryable || !old.end_confirmed || old.submitted || slot != old.stamp.slot() {
                return Err(Refusal::Unavailable);
            }
            old.check_base(session)?;
            if !self.live.actor(&request.actor).is_some_and(|id| {
                self.live.state_of(id) == Some(PresenceState::Accepted)
                    || self.live.is_manager(&request.actor)
            }) {
                return Err(Refusal::Forbidden);
            }
            let intent = old
                .decision
                .intent
                .as_ref()
                .ok_or(Refusal::WrongState)?
                .clone();
            if request.expected != Some(intent.base_revision) {
                return Err(Refusal::StaleRevision);
            }
            let stamp = MembershipStamp(Arc::new(Ticket {
                approval: Default::default(),
                settlement: Default::default(),
                #[cfg(test)]
                refusal_row: Default::default(),
                confirmed: Default::default(),
                end_issue: old.stamp.0.end_issue.clone(),
                slot,
                deadline: request.deadline,
                issuer: request.actor.identity,
                original: request.original,
                audience: old.stamp.audience().to_vec(),
            }));
            old.stamp = stamp.clone();
            old.retryable = false;
            return Ok(MembershipStage::Write { stamp, intent });
        }
        if let Some(old) = &self.pending {
            if old.issuing_end || old.submitted || now < old.stamp.deadline() {
                if old.stamp.issuer() == &request.actor.identity
                    && old.stamp.original().id == request.original.id
                    && old.stamp.original().digest != request.original.digest
                {
                    return Err(Refusal::Conflict);
                }
                return Err(Refusal::Unavailable);
            }
            let expired = old.stamp.clone();
            self.discard(&expired, Disposal::NeverSubmitted)?;
        }
        let reserved = request.in_window(session)?;
        let confirms_handoff = request.confirms_handoff();
        let (mut roster, mut preview) = self.live.preview(session)?;
        if let Some(saved) = retained {
            saved.supply(&self.live, &mut roster, &request)?;
        }
        let answer = request.decide(&mut roster, &mut preview, reserved.is_some())?;
        let mut decision = match answer {
            Answer::Replay { revision } => return Ok(MembershipStage::Replay { revision }),
            Answer::Applied(_) if retained.is_some() => return Err(Refusal::Conflict),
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
        // The isolated preview has no physical claims. Never replace an
        // appearance retained by a pending device or transport handoff.
        if let Fact::ParticipantsInvited { invited } = &intent.fact {
            if invited
                .iter()
                .any(|(id, _)| session.has_public_appearance(id))
            {
                return Err(Refusal::WrongState);
            }
        }
        let stamp = MembershipStamp(Arc::new(Ticket {
            approval: Default::default(),
            settlement: Default::default(),
            #[cfg(test)]
            refusal_row: Default::default(),
            confirmed: Default::default(),
            end_issue: Default::default(),
            slot,
            deadline: request.deadline,
            issuer: request.actor.identity,
            original: request.original,
            audience: roster.recipients(&intent)?,
        }));
        self.pending = Some(Proposal {
            acceptance: None,
            stamp: stamp.clone(),
            roster,
            decision,
            end_fence: None,
            end_confirmed: false,
            issuing_end: false,
            retryable: false,
            submitted: false,
            revoked: false,
            reserved,
            confirms_handoff,
        });
        Ok(MembershipStage::Write { stamp, intent })
    }

    /// Stage consent from the one named invitee on the same private roster.
    /// The invitation may be the Session's opening (a routed incoming call).
    /// Only the first ticket can reserve or complete this writer job. Neither
    /// decision can publish before both receipts and the binding commit.
    pub(crate) fn consultation_accept(
        &mut self,
        session: &Session,
        invited: &MembershipStamp,
        request: MembershipRequest,
    ) -> Result<MembershipStage, Refusal> {
        let prior = self.exact(invited)?;
        prior.check_base(session)?;
        let opening = prior.decision.intent.as_ref().ok_or(Refusal::WrongState)?;
        // The invitation either joins a running Session or opens this one.
        // An opening pairs only while its one invitee has yet to answer.
        let targets = match &opening.fact {
            Fact::ParticipantsInvited { invited } => invited,
            Fact::SessionOpened {
                invited,
                phase: Phase::Invited,
                ..
            } => invited,
            _ => return Err(Refusal::WrongState),
        };
        let [(id, epoch)] = targets.as_slice() else {
            return Err(Refusal::WrongScope);
        };
        if prior.submitted
            || prior.acceptance.is_some()
            || !matches!(request.action, MembershipAction::Accept)
            || request.expected != Some(opening.revision)
            || request.deadline != invited.deadline()
            || !prior.roster.presence(id).is_some_and(|p| {
                p.epoch == *epoch
                    && p.state == PresenceState::Invited
                    && p.identity == request.actor.identity
            })
        {
            return Err(Refusal::WrongScope);
        }
        let mut scratch = Session::with_model(session.model(), 1);
        scratch.at(session.owner_tick());
        if !scratch.claim_membership(opening.conversation.as_str(), opening.revision) {
            return Err(Refusal::WrongScope);
        }
        // Reuse the ordinary typed admission and proposal code, without
        // materializing any physical routes or copying live attachments.
        let mut next = Self::new(
            prior.roster.conversation.clone(),
            prior.roster.session.clone(),
            prior.roster.limits,
        );
        std::mem::swap(&mut next.live, &mut prior.roster);
        next.live.routes = Arc::downgrade(&scratch.route_view());
        let result = next.stage(invited.slot(), &scratch, request, None);
        prior.roster = next.live;
        let stage = result?;
        let MembershipStage::Write { intent, .. } = &stage else {
            return Err(Refusal::Conflict);
        };
        if !matches!(&intent.fact, Fact::InvitationAccepted { participant, epoch: accepted, source, .. }
            if participant == id && accepted == epoch && source.original == invited.original().id
            && source.issuer == *invited.issuer() && source.revision == opening.revision)
        {
            return Err(Refusal::WrongScope);
        }
        prior.acceptance = Some(Box::new(next.pending.ok_or(Refusal::Unavailable)?));
        Ok(stage)
    }

    fn exact(&mut self, stamp: &MembershipStamp) -> Result<&mut Proposal, Refusal> {
        self.pending
            .as_mut()
            .filter(|p| Arc::ptr_eq(&p.stamp.0, &stamp.0))
            .ok_or(Refusal::Unavailable)
    }

    /// Retire only this ticket, under the same owner turn that established
    /// non-application. No later reservation or stale receipt can reuse it.
    fn discard(&mut self, stamp: &MembershipStamp, evidence: Disposal) -> Result<(), Refusal> {
        let proposal = self.exact(stamp)?;
        proposal.refuse_update(stamp, evidence)?;
        // A skipped group check cannot grant an already released proposal.
        let _ = stamp.gate().set(Err(Refusal::Forbidden));
        self.pending = None;
        Ok(())
    }

    pub(crate) fn reserve_commit(
        &mut self,
        session: &Session,
        stamp: &MembershipStamp,
    ) -> Result<(), Refusal> {
        let proposal = self.exact(stamp)?;
        if proposal.submitted
            || proposal.retryable
            || (proposal.end_fence.is_some() && !proposal.end_confirmed)
        {
            return Err(Refusal::Conflict);
        }
        let checked = if proposal.revoked {
            Err(Refusal::Forbidden)
        } else if session.owner_tick() >= stamp.deadline() {
            Err(Refusal::Unavailable)
        } else {
            proposal.check_base(session)
        };
        if checked.is_err() {
            if proposal.end_confirmed {
                proposal.retryable = true;
            } else {
                self.discard(stamp, Disposal::NeverSubmitted)?;
            }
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
        // A dropped queue item that never reserved the owner could not
        // commit. After reservation, a failed cleanup must stay fenced.
        if result == MembershipWrite::RolledBack
            || (result == MembershipWrite::Unknown && !pending.submitted)
        {
            if !pending.end_confirmed && stamp.end_issue().is_none() {
                let evidence = if pending.submitted {
                    Disposal::Writer(result)
                } else {
                    Disposal::NeverSubmitted
                };
                self.discard(stamp, evidence)?;
                return Ok(None);
            }
            let _ = stamp.gate().set(Err(Refusal::Forbidden));
            if !pending.end_confirmed {
                // The writer crossed its final guard. Only recovery may
                // release an incarnation with an unresolved physical end.
                session.hold_interrupted_end();
                self.reload = true;
                return Ok(None);
            }
            pending.submitted = false;
            pending.retryable = true;
            return Ok(None);
        }
        if !pending.submitted {
            return Err(Refusal::WrongState);
        }
        if !matches!(stamp.gate().get(), Some(Ok(()))) {
            if result == MembershipWrite::Unknown {
                self.reload = true;
                return Err(Refusal::Unavailable);
            }
            return Err(Refusal::WrongState);
        }
        if result == MembershipWrite::Unknown {
            return Ok(None);
        }
        // An acknowledgement can legitimately arrive after the deadline.
        // A confirmed durable change may never be retried as a fresh write.
        let mut proposal = self.pending.take().ok_or(Refusal::Unavailable)?;
        let acceptance = proposal.acceptance.take();
        proposal
            .publish(session, &mut self.live)
            .and_then(|decision| {
                let original = MembershipOriginal::capture(&self.live, stamp, decision.revision)?;
                if let Some(accepted) = acceptance {
                    let second = accepted.stamp.clone();
                    let answer = accepted.publish(session, &mut self.live)?;
                    let saved = MembershipOriginal::capture(&self.live, &second, answer.revision)?;
                    second
                        .0
                        .confirmed
                        .set((saved, Some(Box::new(answer))))
                        .map_err(|_| Refusal::Conflict)?;
                }
                stamp
                    .0
                    .confirmed
                    .set((original, None))
                    .map_err(|_| Refusal::Conflict)?;
                Ok(Some(decision))
            })
            .inspect_err(|_| self.reload = true)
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
        // The record of a finished handoff can't be vetoed. The fence below
        // still holds, and the removal gets the revision after that record.
        if let Some(proposal) = self.pending.as_ref().filter(|p| !p.confirms_handoff) {
            if proposal
                .stamp
                .audience()
                .iter()
                .any(|member| &member.participant == id && member.epoch <= revocation.epoch)
            {
                // A committed result still needs its exact receipt. Physical
                // use is fenced below regardless of which side won.
                let _ = proposal.stamp.0.approval.set(Err(Refusal::Forbidden));
            }
        }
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
                self.live.lost_last(session, true);
            }
            Ok(effects)
        } else {
            Ok(Vec::new())
        }
    }

    /// The same people may do this as may end the Session or leave it.
    /// It lasts for everybody until the end, for one person until their
    /// departure is recorded. Only an invitation after that lets them return.
    pub(crate) fn hush(
        &mut self,
        session: &mut Session,
        actor: &Actor,
        target: Option<&ParticipantId>,
    ) -> Result<Vec<Effect>, Refusal> {
        let live = &self.live;
        let own = live.actor(actor);
        let allowed = live.is_manager(actor)
            || match target {
                None => own.is_some_and(|id| live.state_of(id) == Some(PresenceState::Accepted)),
                Some(id) => own == Some(id),
            };
        if !allowed {
            return Err(Refusal::Forbidden);
        }
        let people: Vec<ParticipantId> = match target {
            None => session.permits().map(|(id, _)| id.clone()).collect(),
            Some(id) => vec![id.clone()],
        };
        let until = match target {
            None => u64::MAX,
            Some(id) => live.presence(id).ok_or(Refusal::WrongScope)?.epoch,
        };
        let mut effects = Vec::new();
        for id in &people {
            effects.extend(session.permit(id, None));
        }
        session.hushed.insert(target.cloned(), until);
        Ok(effects)
    }

    pub(crate) fn forget_quiet_grace(&mut self) {
        if !self.live.started {
            self.live.grace = None;
        }
    }

    pub(crate) fn revoke(
        &mut self,
        session: &mut Session,
        revocation: &Revocation,
        may_end: bool,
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
        let decision = if may_end {
            self.live.revoke(session, revocation)?
        } else {
            self.live.revoke_current(session, revocation, false)?
        };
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
                if proposal.revoked {
                    let _ = proposal.stamp.0.approval.set(Err(Refusal::Forbidden));
                }
                proposal.roster.closed.insert(id.clone(), revocation.epoch);
            }
        }
        Ok(decision)
    }
}

#[cfg(test)]
mod tests;
