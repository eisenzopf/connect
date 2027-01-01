//! Typed Session roster operations share the route owner's generation,
//! shard, monotonic clock and deadline queue. The writer runs between turns.
use super::*;
use crate::membership::{
    ConversationId, Decision, MembershipOriginal, MembershipRequest, MembershipStage,
    MembershipStamp, MembershipWrite, Owner, Refusal, Revocation, SessionLimits, SessionMembership,
};

impl Runtime {
    /// Reserve before requesting grants so a priority revocation cannot miss
    /// the Session. Only the first reservation chooses the limits.
    pub fn reserve_membership(
        &self,
        slot: SlotRef,
        conversation: ConversationId,
        limits: SessionLimits,
    ) -> Result<(), Refusal> {
        let mut shard = self.lock(slot.shard).map_err(|_| Refusal::Unavailable)?;
        let id = shard
            .keys
            .get(&slot.index)
            .ok_or(Refusal::Unavailable)?
            .session
            .clone();
        let session = shard
            .slab
            .get_mut(slot.index, slot.generation)
            .ok_or(Refusal::Unavailable)?;
        if let Some(owner) = &session.roster {
            return if owner.current()?.conversation() == &conversation {
                Ok(())
            } else {
                Err(Refusal::WrongScope)
            };
        }
        if !session.can_claim_membership(conversation.as_str(), 0) {
            return Err(Refusal::WrongScope);
        }
        session.roster = Some(Box::new(Owner::new(conversation, id, limits)));
        Ok(())
    }

    /// Bind the provisioned tenant, conversation and Session keys for the
    /// entire lifetime of this slot. Never let a later alias split its log.
    pub fn bind_membership_address(
        &self,
        slot: SlotRef,
        address: [i64; 3],
        authority: &std::sync::Arc<Mutex<crate::membership::Conversation>>,
    ) -> Result<(), Refusal> {
        if address.iter().any(|k| *k <= 0) {
            return Err(Refusal::WrongScope);
        }
        let mut shard = self.lock(slot.shard).map_err(|_| Refusal::Unavailable)?;
        let owner = shard
            .slab
            .get_mut(slot.index, slot.generation)
            .and_then(|s| s.roster.as_mut())
            .ok_or(Refusal::Unavailable)?;
        let (bound, issuer) = owner
            .address
            .get_or_insert_with(|| (address, authority.clone()));
        if *bound != address || !std::sync::Arc::ptr_eq(issuer, authority) {
            return Err(Refusal::WrongScope);
        }
        Ok(())
    }

    /// A withdrawal must come from the same conversation owner that granted the slot.
    pub fn membership_address(
        &self,
        slot: SlotRef,
        authority: &std::sync::Arc<Mutex<crate::membership::Conversation>>,
    ) -> Result<[i64; 3], Refusal> {
        self.read(slot, |s| {
            s.roster
                .as_ref()
                .and_then(|owner| owner.address.as_ref())
                .filter(|(_, issuer)| std::sync::Arc::ptr_eq(issuer, authority))
                .map(|(address, _)| *address)
        })
        .map_err(|_| Refusal::Unavailable)?
        .ok_or(Refusal::WrongScope)
    }

    /// Rehydrate only membership turns in a private directory. Publication
    /// moves the complete Session and its route view together. Neither an
    /// error mid-page nor an open racing recovery can replace a live slot.
    pub fn restore_membership(
        &self,
        key: SessionKey,
        replay: impl FnOnce(&Runtime) -> Result<(), Refusal>,
        publish: impl FnOnce(&mut dyn FnMut() -> Result<SlotRef, Refusal>) -> Result<SlotRef, Refusal>,
    ) -> Result<SlotRef, Refusal> {
        self.restore_membership_with_end(key, replay, publish, false)
    }

    /// Install an interrupted physical end behind a fence in the very first
    /// visible turn. No release, effect, receipt or new right is reconstructed.
    pub fn restore_membership_with_end(
        &self,
        key: SessionKey,
        replay: impl FnOnce(&Runtime) -> Result<(), Refusal>,
        publish: impl FnOnce(&mut dyn FnMut() -> Result<SlotRef, Refusal>) -> Result<SlotRef, Refusal>,
        unresolved: bool,
    ) -> Result<SlotRef, Refusal> {
        let scratch = Runtime::with_model(self.model, 1, self.receipt_capacity);
        replay(&scratch)?;
        let slot = scratch.resolve(&key).map_err(|_| Refusal::Unavailable)?;
        let mut shard = scratch.lock(slot.shard).map_err(|_| Refusal::Unavailable)?;
        let mut session = shard
            .slab
            .remove(slot.index, slot.generation)
            .ok_or(Refusal::Unavailable)?;
        let owner = session.roster.as_ref().ok_or(Refusal::Unavailable)?;
        owner.verify_recovered(&session)?;
        if shard.deadlines.next().is_some()
            || session.terminal_commit.is_some()
            || session.closing_epochs.is_some()
        {
            return Err(Refusal::Unavailable);
        }
        if unresolved {
            if session.fenced_for_end() {
                return Err(Refusal::Conflict);
            }
            session.hold_interrupted_end();
        }
        drop(shard);
        let mut pending = Some((key, session));
        publish(&mut || {
            let (key, session) = pending.take().ok_or(Refusal::Unavailable)?;
            self.install(key, session).map_err(|_| Refusal::Unavailable)
        })
    }

    pub fn read_membership<T>(
        &self,
        slot: SlotRef,
        read: impl FnOnce(&SessionMembership) -> T,
    ) -> Result<T, Refusal> {
        self.read_membership_with_session(slot, |membership, _| read(membership))
    }

    /// Read the current roster and its physical appearance in the same
    /// owner turn. A last detach cannot separate a flow from its grace timer.
    pub fn read_membership_with_session<T>(
        &self,
        slot: SlotRef,
        read: impl FnOnce(&SessionMembership, &Session) -> T,
    ) -> Result<T, Refusal> {
        self.read(slot, |session| {
            if session.closing_epochs.is_some() {
                return Err(Refusal::Unavailable);
            }
            let owner = session.roster.as_ref().ok_or(Refusal::Unavailable)?;
            Ok(read(owner.current()?, session))
        })
        .map_err(|_| Refusal::Unavailable)?
    }

    fn membership_turn<T>(
        &self,
        slot: SlotRef,
        now: u64,
        f: impl FnOnce(&mut Owner, &mut Session) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        self.turn(slot, now, |session| {
            let mut owner = session.roster.take().ok_or(Refusal::Unavailable)?;
            let result = f(&mut owner, session);
            session.roster = Some(owner);
            result
        })
        .map_err(|_| Refusal::Unavailable)?
    }

    /// Return only a durable proposal or the existing revision. Callers
    /// must authorize ingress even on replay.
    pub fn stage_membership(
        &self,
        slot: SlotRef,
        now: u64,
        request: MembershipRequest,
    ) -> Result<MembershipStage, Refusal> {
        self.stage_membership_with_original(slot, now, request, None)
    }

    /// A retained receipt can resolve a miss after eviction. It never
    /// permits another append or substitutes for the caller's admission.
    pub fn stage_membership_with_original(
        &self,
        slot: SlotRef,
        now: u64,
        request: MembershipRequest,
        retained: Option<&MembershipOriginal>,
    ) -> Result<MembershipStage, Refusal> {
        self.membership_turn(slot, now, |owner, session| {
            // Core already made a confirmed handoff. Someone who is being
            // removed meanwhile stays fenced and their removal follows it.
            if session.closing_epochs.is_some() && !request.confirms_handoff() {
                return Err(Refusal::Unavailable);
            }
            owner.stage(slot, session, request, retained)
        })
    }

    /// Capture the invited participant's independent consent for a single
    /// configured consultation journal group. The original invitation owns
    /// reserve, rollback, uncertainty and completion for both commands.
    pub fn stage_consultation_accept(
        &self,
        invited: &MembershipStamp,
        now: u64,
        request: MembershipRequest,
    ) -> Result<MembershipStage, Refusal> {
        self.membership_turn(invited.slot(), now, |owner, session| {
            if session.closing_epochs.is_some() {
                return Err(Refusal::Unavailable);
            }
            owner.consultation_accept(session, invited, request)
        })
    }

    /// Pin the exact proposal under its shard before a grouped writer checks
    /// authority. The single-use check samples the current tick and authority
    /// after the last job without waiting on any shard. Every outcome, even a
    /// skipped check on group rollback, still needs finish_membership.
    pub fn reserve_membership_commit(
        &self,
        stamp: &MembershipStamp,
        now: u64,
    ) -> Result<impl Fn(u64, bool) -> Result<(), Refusal> + Send + 'static, Refusal> {
        self.membership_turn(stamp.slot(), now, |owner, session| {
            owner.reserve_commit(session, stamp)
        })?;
        let ticket = stamp.clone();
        Ok(move |now, authorized| ticket.approve(now, authorized))
    }

    /// Immediate check for owner turns with no intervening grouped work.
    pub fn precommit_membership(
        &self,
        stamp: &MembershipStamp,
        now: u64,
        authorized: bool,
    ) -> Result<(), Refusal> {
        let check = self.reserve_membership_commit(stamp, now)?;
        check(now, authorized).inspect_err(|_| {
            let _ = self.finish_membership(stamp, now, MembershipWrite::RolledBack);
        })
    }

    /// Only confirmed commit yields postcommit effects. Unknown retains
    /// exclusive custody until the same stamp resolves to commit or rollback.
    pub fn finish_membership(
        &self,
        stamp: &MembershipStamp,
        now: u64,
        result: MembershipWrite,
    ) -> Result<Option<Decision>, Refusal> {
        self.membership_turn(stamp.slot(), now, |owner, session| {
            let mut done = owner.finish(session, stamp, result)?;
            if let Some(decision) = &mut done {
                decision.effects.extend(session.consultations_changed());
            }
            Ok(done)
        })
    }

    /// Urgent media fence, independent of journal and admission ordering.
    /// Do not advance the revision until the earlier writer has settled.
    pub fn fence_membership(
        &self,
        slot: SlotRef,
        now: u64,
        revocation: &Revocation,
    ) -> Result<Vec<Effect>, Refusal> {
        self.membership_turn(slot, now, |owner, session| {
            let mut effects = owner.fence_now(session, revocation)?;
            // This may be somebody a private consultation can't go on without.
            effects.extend(session.consultations_changed());
            Ok(effects)
        })
    }

    /// An admitted end or leave must wait for the record of a change that Core
    /// already made. Its sound stops now: everybody's for an end (`None`), one
    /// person's for a leave. A record that fails never gives it back.
    pub fn hush_membership(
        &self,
        slot: SlotRef,
        now: u64,
        actor: &crate::membership::Actor,
        target: Option<&crate::ParticipantId>,
    ) -> Result<Vec<Effect>, Refusal> {
        self.membership_turn(slot, now, |owner, session| {
            owner.hush(session, actor, target)
        })
    }

    /// Apply a previously committed withdrawal during recovery, or a
    /// confirmed grant closure for which no journal receipt is outstanding.
    pub fn revoke_membership(
        &self,
        slot: SlotRef,
        now: u64,
        revocation: &Revocation,
    ) -> Result<Decision, Refusal> {
        self.replay_withdrawal(slot, now, revocation, true)
    }

    /// The same as the journal holds it. `may_end` is false for one that was
    /// recorded without the end of the Session.
    pub fn replay_withdrawal(
        &self,
        slot: SlotRef,
        now: u64,
        revocation: &Revocation,
        may_end: bool,
    ) -> Result<Decision, Refusal> {
        self.membership_turn(slot, now, |owner, session| {
            if session.closing_epochs.is_some() {
                return Err(Refusal::Unavailable);
            }
            let mut decision = owner.revoke(session, revocation, may_end)?;
            decision.effects.extend(session.consultations_changed());
            Ok(decision)
        })
    }

    /// Only for the replay of a journal: the next recorded command was
    /// decided while the deadline of a call without sound did not hold it.
    pub fn replay_past_quiet_grace(&self, slot: SlotRef, now: u64) -> Result<(), Refusal> {
        self.membership_turn(slot, now, |owner, _| {
            owner.forget_quiet_grace();
            Ok(())
        })
    }

    /// A live withdrawal has already fenced media. Retain the read fence
    /// while its revision is being written. Dropping the ticket keeps this
    /// slot unavailable until it can be recovered from the journal.
    pub fn stage_withdrawal(
        &self,
        slot: SlotRef,
        now: u64,
        revocation: &Revocation,
    ) -> Result<(Decision, WithdrawalStamp), Refusal> {
        self.membership_turn(slot, now, |owner, session| {
            if owner.awaiting_write()
                || session
                    .closing_epochs
                    .as_ref()
                    .and_then(|epochs| epochs.get(&revocation.participant))
                    != Some(&revocation.epoch)
            {
                return Err(Refusal::Unavailable);
            }
            let decision = owner.revoke(session, revocation, true)?;
            let stamp = WithdrawalStamp {
                slot,
                participant: revocation.participant.clone(),
                epoch: revocation.epoch,
                revision: decision.revision,
                routes: std::sync::Arc::downgrade(&session.route_view()),
            };
            Ok((decision, stamp))
        })
    }

    /// The journal worker has committed this exact withdrawal. Release
    /// only its own appearance. Other closures may still be outstanding.
    pub fn confirm_withdrawal(&self, stamp: WithdrawalStamp, now: u64) -> Result<(), Refusal> {
        self.membership_turn(stamp.slot, now, |owner, session| {
            let live = owner.current()?;
            if !stamp
                .routes
                .ptr_eq(&std::sync::Arc::downgrade(&session.route_view()))
                || live.revision() != stamp.revision
                || live.closed_epoch(&stamp.participant) < stamp.epoch
            {
                return Err(Refusal::Unavailable);
            }
            let blocked = session
                .closing_epochs
                .as_mut()
                .ok_or(Refusal::Unavailable)?;
            if blocked.get(&stamp.participant) != Some(&stamp.epoch) {
                return Err(Refusal::StaleEpoch);
            }
            blocked.remove(&stamp.participant);
            if blocked.is_empty() {
                session.closing_epochs = None;
            }
            Ok(())
        })
    }
}

/// A single use acknowledgement bound to the live slot and its route owner.
#[derive(Debug)]
pub struct WithdrawalStamp {
    slot: SlotRef,
    participant: crate::ParticipantId,
    epoch: u64,
    revision: u64,
    routes: std::sync::Weak<crate::RouteView>,
}
