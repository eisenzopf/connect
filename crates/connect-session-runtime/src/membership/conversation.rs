//! The conversation owner: members, membership epochs, roles, pending
//! invitations, and the Sessions that depend on each open epoch.
pub mod close;
use super::originals::Originals;
use super::{
    Actor, Answer, ConversationId, Decision, Departure, Fact, Grant, IdentityId, Intent,
    InvitationId, InvitationOutcome, Original, PriorityCommand, Refusal, Release, Revocation,
    RevocationCause, Role, Snapshot,
};
use crate::ids::OriginalId;
use crate::ids::{ParticipantId, SessionId};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConversationLimits {
    /// Active members.
    pub members: usize,
    /// Pending invitations, expired ones included until replaced or used.
    pub pending_invitations: usize,
    /// Member records loaded, departed ones included (their epoch history).
    pub member_records: usize,
    /// Hot replay retention.
    pub originals: usize,
}

impl Default for ConversationLimits {
    fn default() -> Self {
        Self {
            members: 256,
            pending_invitations: 256,
            member_records: 1024,
            originals: 1024,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    pub identity: IdentityId,
    pub role: Role,
    /// The current epoch if `active`, otherwise the last closed one.
    pub epoch: u64,
    pub active: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Invitation {
    pub identity: IdentityId,
    pub role: Role,
    pub inviter: IdentityId,
    /// In caller ticks; the invitation is usable while `now < expires_at`.
    pub expires_at: u64,
}

pub struct Conversation {
    id: ConversationId,
    owner: IdentityId,
    revision: u64,
    members: HashMap<ParticipantId, Member>,
    by_identity: HashMap<IdentityId, ParticipantId>,
    active: usize,
    /// Pending invitations only; a closed invitation lives in the journal.
    invitations: HashMap<InvitationId, Invitation>,
    pending_for: HashMap<IdentityId, InvitationId>,
    /// Sessions holding grants of the participant's current epoch, with the
    /// number of grants not yet released. Counting keeps a late release of
    /// an earlier grant from dropping a later one for the same Session.
    dependents: HashMap<ParticipantId, BTreeMap<SessionId, u32>>,
    originals: Originals,
    limits: ConversationLimits,
    /// Revisions of intents sent to the writer and not yet confirmed.
    unconfirmed: BTreeSet<u64>,
    /// The writer refused an intent: commands are refused until reconcile.
    fenced: bool,
    close: Option<Box<close::Pending>>,
    /// Revisions whose intents the writer refused.
    refused: BTreeSet<u64>,
    /// Live Session owners holding this conversation loaded.
    sessions: usize,
}

impl Conversation {
    /// A new conversation whose owner is admitted as its first member at
    /// epoch 1.
    pub fn new(
        id: ConversationId,
        owner: IdentityId,
        owner_participant: ParticipantId,
        owner_role: Role,
        limits: ConversationLimits,
    ) -> Self {
        let mut c = Self::restore(id, owner.clone(), 0, limits);
        c.by_identity
            .insert(owner.clone(), owner_participant.clone());
        c.members.insert(
            owner_participant,
            Member {
                identity: owner,
                role: owner_role,
                epoch: 1,
                active: true,
            },
        );
        c.active = 1;
        c
    }

    /// An empty owner at `revision`, to be filled from durable facts by
    /// recovery with [`Self::restore_member`] and
    /// [`Self::restore_invitation`].
    pub fn restore(
        id: ConversationId,
        owner: IdentityId,
        revision: u64,
        limits: ConversationLimits,
    ) -> Self {
        Self {
            id,
            owner,
            revision,
            members: HashMap::new(),
            by_identity: HashMap::new(),
            active: 0,
            invitations: HashMap::new(),
            pending_for: HashMap::new(),
            dependents: HashMap::new(),
            originals: Originals::new(limits.originals),
            limits,
            unconfirmed: BTreeSet::new(),
            fenced: false,
            close: None,
            refused: BTreeSet::new(),
            sessions: 0,
        }
    }

    /// The load path: an owner built from one durable snapshot, refused over
    /// any limit. See `load` for the whole contract.
    pub fn load(snapshot: Snapshot, limits: ConversationLimits) -> Result<Self, Refusal> {
        let mut c = Self::restore(
            snapshot.conversation,
            snapshot.owner,
            snapshot.revision,
            limits,
        );
        for (participant, member) in snapshot.members {
            c.restore_member(participant, member)?;
        }
        for (id, invitation) in snapshot.invitations {
            c.restore_invitation(id, invitation)?;
        }
        Ok(c)
    }

    /// Add one durable member record. Refused over the member limits.
    pub fn restore_member(
        &mut self,
        participant: ParticipantId,
        member: Member,
    ) -> Result<(), Refusal> {
        let replacing = self.members.get(&participant);
        let records = self.members.len() + usize::from(replacing.is_none());
        let active = self.active - usize::from(replacing.is_some_and(|m| m.active))
            + usize::from(member.active);
        if records > self.limits.member_records || active > self.limits.members {
            return Err(Refusal::Capacity);
        }
        if member.active {
            self.active += 1;
        }
        self.by_identity
            .insert(member.identity.clone(), participant.clone());
        if let Some(old) = self.members.insert(participant, member) {
            if old.active {
                self.active -= 1;
            }
        }
        Ok(())
    }

    /// The saved member list is at `revision` now. Only what is decided from
    /// here on uses it: a close under way keeps the revision it was taken at.
    pub fn members_changed(&mut self, revision: u64) {
        if self.close.is_none() {
            self.revision = revision;
        }
    }

    /// Add one durable pending invitation. Refused over the limit.
    pub fn restore_invitation(
        &mut self,
        id: InvitationId,
        invitation: Invitation,
    ) -> Result<(), Refusal> {
        if !self.invitations.contains_key(&id)
            && self.invitations.len() >= self.limits.pending_invitations
        {
            return Err(Refusal::Capacity);
        }
        self.pending_for
            .insert(invitation.identity.clone(), id.clone());
        self.invitations.insert(id, invitation);
        Ok(())
    }

    // ---- load lifetime ----------------------------------------------------

    /// A Session owner for this conversation was reserved: keep it loaded.
    pub fn session_opened(&mut self) {
        self.sessions += 1;
    }

    /// A Session owner for this conversation was removed.
    pub fn session_closed(&mut self) {
        self.sessions = self.sessions.saturating_sub(1);
    }

    /// The writer committed the intent of `revision`.
    pub fn confirm(&mut self, revision: u64) {
        self.unconfirmed.remove(&revision);
    }

    /// Intents sent and not yet confirmed.
    pub fn unconfirmed(&self) -> usize {
        self.unconfirmed.len()
    }

    /// No live Session holds the owner and the writer confirmed everything.
    pub fn can_unload(&self) -> bool {
        self.sessions == 0
            && self.unconfirmed.is_empty()
            && self.close.as_ref().is_none_or(|c| c.closed())
    }

    pub fn is_fenced(&self) -> bool {
        self.fenced || self.close.is_some()
    }

    /// The writer refused the intent of `revision` (its base was stale).
    /// The owner stops deciding until [`Self::reconcile`] installs the
    /// durable state.
    pub fn write_refused(&mut self, revision: u64) {
        self.unconfirmed.remove(&revision);
        self.refused.insert(revision);
        self.fenced = true;
    }

    /// Adopt a fresh durable snapshot after a refused write. Every epoch the
    /// owner held open that the durable records no longer hold open is
    /// closed: its dependent Sessions get a revocation under `original` (the
    /// reload's identifier). Dependencies on epochs still open are kept.
    pub fn reconcile(
        &mut self,
        original: &OriginalId,
        snapshot: Snapshot,
    ) -> Result<Vec<Revocation>, Refusal> {
        if snapshot.conversation != self.id {
            return Err(Refusal::WrongScope);
        }
        // Only the close journal can release an outstanding close fence.
        if self.close.is_some() {
            return Err(Refusal::Unavailable);
        }
        let fresh = Self::load(snapshot, self.limits)?;
        let mut revocations = Vec::new();
        let mut participants: Vec<ParticipantId> = self.dependents.keys().cloned().collect();
        participants.sort();
        for p in participants {
            let old = &self.members[&p];
            let still = fresh
                .members
                .get(&p)
                .is_some_and(|m| m.active && m.epoch == old.epoch);
            if still {
                continue;
            }
            let sessions: Vec<SessionId> = self
                .dependents
                .remove(&p)
                .map(|s| s.into_keys().collect())
                .unwrap_or_default();
            revocations.push(Revocation {
                original: original.clone(),
                conversation: self.id.clone(),
                participant: p.clone(),
                epoch: old.epoch,
                sessions,
            });
        }
        self.owner = fresh.owner;
        self.revision = fresh.revision;
        self.members = fresh.members;
        self.by_identity = fresh.by_identity;
        self.active = fresh.active;
        self.invitations = fresh.invitations;
        self.pending_for = fresh.pending_for;
        // Every intent after a refused one was decided on the stale state;
        // the ordered writer refuses those too. Forget all their originals.
        let mut invalid = std::mem::take(&mut self.refused);
        invalid.append(&mut self.unconfirmed);
        self.originals.forget_revisions(&invalid);
        self.fenced = false;
        Ok(revocations)
    }

    // ---- reads ----------------------------------------------------------

    pub fn id(&self) -> &ConversationId {
        &self.id
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn member(&self, participant: &ParticipantId) -> Option<&Member> {
        self.members.get(participant)
    }

    pub fn participant_of(&self, identity: &IdentityId) -> Option<&ParticipantId> {
        self.by_identity.get(identity)
    }

    pub fn invitation(&self, id: &InvitationId) -> Option<&Invitation> {
        self.invitations.get(id)
    }

    pub fn active_members(&self) -> usize {
        self.active
    }

    /// Sessions that hold a grant of the participant's current epoch.
    pub fn dependents(&self, participant: &ParticipantId) -> impl Iterator<Item = &SessionId> {
        self.dependents
            .get(participant)
            .into_iter()
            .flat_map(|m| m.keys())
    }

    /// Unreleased grants of the participant's current epoch for `session`.
    pub fn grants_held(&self, participant: &ParticipantId, session: &SessionId) -> u32 {
        self.dependents
            .get(participant)
            .and_then(|m| m.get(session))
            .copied()
            .unwrap_or(0)
    }

    /// Who may add, invite and change roles (Jonathan's decision,
    /// 2026-12-23): the owner, administrators and members with the manager
    /// role.
    fn is_manager(&self, actor: &Actor) -> bool {
        actor.admin
            || actor.identity == self.owner
            || self
                .active_participant(&actor.identity)
                .and_then(|p| self.members.get(p))
                .is_some_and(|m| m.role.is_manager())
    }

    /// The removal rule (Jonathan's decision, 2026-12-13): anyone may leave
    /// (removing yourself is leaving); removing someone else needs the
    /// manager role (the owner and administrators hold it); only an
    /// administrator can remove the conversation's owner.
    fn may_remove(&self, actor: &Actor, target: &ParticipantId) -> bool {
        let Some(member) = self.members.get(target) else {
            return false;
        };
        if member.identity == actor.identity {
            return true;
        }
        if member.identity == self.owner {
            return actor.admin;
        }
        self.is_manager(actor)
    }

    fn active_participant(&self, identity: &IdentityId) -> Option<&ParticipantId> {
        self.by_identity
            .get(identity)
            .filter(|p| self.members.get(*p).is_some_and(|m| m.active))
    }

    fn audience(&self, extra: Option<&IdentityId>) -> Vec<IdentityId> {
        let mut out: BTreeSet<IdentityId> = self
            .members
            .values()
            .filter(|m| m.active)
            .map(|m| m.identity.clone())
            .collect();
        if let Some(extra) = extra {
            out.insert(extra.clone());
        }
        out.into_iter().collect()
    }

    // ---- command frame ---------------------------------------------------

    /// Replay, digest and revision checks shared by every command.
    fn begin(&self, original: &Original, expected: u64) -> Result<Option<u64>, Refusal> {
        if let Some(revision) = self.originals.check(&original.id, &original.digest)? {
            return Ok(Some(revision));
        }
        if self.is_fenced() {
            return Err(Refusal::Unavailable);
        }
        if expected != self.revision {
            return Err(Refusal::StaleRevision);
        }
        Ok(None)
    }

    fn commit(
        &mut self,
        original: &Original,
        audience: Vec<IdentityId>,
        fact: Fact,
        revocations: Vec<Revocation>,
    ) -> Answer {
        let base_revision = self.revision;
        self.revision += 1;
        self.originals
            .record(&original.id, &original.digest, self.revision);
        self.unconfirmed.insert(self.revision);
        Answer::from(Decision {
            revision: self.revision,
            intent: Some(Intent {
                original: original.id.clone(),
                conversation: self.id.clone(),
                session: None,
                base_revision,
                revision: self.revision,
                audience,
                fact,
            }),
            effects: Vec::new(),
            revocations,
            releases: Vec::new(),
        })
    }

    /// Admit `identity` (new or returning) under a fresh epoch. Its pending
    /// invitation, if any, is consumed.
    fn admit(
        &mut self,
        identity: &IdentityId,
        proposed: &ParticipantId,
        role: Role,
    ) -> Result<(ParticipantId, u64, Option<InvitationId>), Refusal> {
        if self.active_participant(identity).is_some() {
            return Err(Refusal::WrongState);
        }
        if self.active >= self.limits.members {
            return Err(Refusal::Capacity);
        }
        let participant = match self.by_identity.get(identity) {
            Some(existing) => existing.clone(),
            None => {
                if self.members.contains_key(proposed) {
                    return Err(Refusal::InvalidRequest);
                }
                proposed.clone()
            }
        };
        let epoch = self.members.get(&participant).map_or(1, |m| m.epoch + 1);
        self.by_identity
            .insert(identity.clone(), participant.clone());
        self.members.insert(
            participant.clone(),
            Member {
                identity: identity.clone(),
                role,
                epoch,
                active: true,
            },
        );
        self.active += 1;
        let consumed = self.pending_for.remove(identity);
        if let Some(id) = &consumed {
            self.invitations.remove(id);
        }
        Ok((participant, epoch, consumed))
    }

    // ---- commands -------------------------------------------------------

    /// A manager admits `identity` directly. `proposed` is the participant
    /// ID ingress minted for an identity that was never a member.
    pub fn add(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
        identity: IdentityId,
        proposed: ParticipantId,
        role: Role,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected)? {
            return Ok(Answer::Replay { revision });
        }
        if !self.is_manager(actor) {
            return Err(Refusal::Forbidden);
        }
        let (participant, epoch, invitation) = self.admit(&identity, &proposed, role.clone())?;
        let audience = self.audience(None);
        Ok(self.commit(
            original,
            audience,
            Fact::MemberAdmitted {
                participant,
                identity,
                role,
                epoch,
                invitation,
            },
            Vec::new(),
        ))
    }

    /// A manager invites `identity`. One pending invitation per identity; an
    /// expired one is replaced.
    #[allow(clippy::too_many_arguments)]
    pub fn invite(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
        invitation: InvitationId,
        identity: IdentityId,
        role: Role,
        expires_at: u64,
        now: u64,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected)? {
            return Ok(Answer::Replay { revision });
        }
        if !self.is_manager(actor) {
            return Err(Refusal::Forbidden);
        }
        if expires_at <= now || self.invitations.contains_key(&invitation) {
            return Err(Refusal::InvalidRequest);
        }
        if self.active_participant(&identity).is_some() {
            return Err(Refusal::WrongState);
        }
        let replaced = match self.pending_for.get(&identity) {
            Some(old) if self.invitations[old].expires_at > now => return Err(Refusal::WrongState),
            Some(old) => Some(old.clone()),
            None => None,
        };
        if replaced.is_none() && self.invitations.len() >= self.limits.pending_invitations {
            return Err(Refusal::Capacity);
        }
        if let Some(old) = &replaced {
            self.invitations.remove(old);
        }
        self.pending_for
            .insert(identity.clone(), invitation.clone());
        self.invitations.insert(
            invitation.clone(),
            Invitation {
                identity: identity.clone(),
                role: role.clone(),
                inviter: actor.identity.clone(),
                expires_at,
            },
        );
        let audience = self.audience(Some(&identity));
        Ok(self.commit(
            original,
            audience,
            Fact::InvitationIssued {
                invitation,
                identity,
                role,
                expires_at,
                replaced,
            },
            Vec::new(),
        ))
    }

    /// The invitee joins with a pending, unexpired invitation.
    pub fn join(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
        invitation: &InvitationId,
        proposed: ParticipantId,
        now: u64,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected)? {
            return Ok(Answer::Replay { revision });
        }
        let invite = self
            .invitations
            .get(invitation)
            .ok_or(Refusal::UnknownInvitation)?;
        if invite.identity != actor.identity {
            return Err(Refusal::Forbidden);
        }
        if invite.expires_at <= now {
            return Err(Refusal::InvitationExpired);
        }
        let role = invite.role.clone();
        let (participant, epoch, consumed) =
            self.admit(&actor.identity, &proposed, role.clone())?;
        debug_assert_eq!(consumed.as_ref(), Some(invitation));
        let audience = self.audience(None);
        Ok(self.commit(
            original,
            audience,
            Fact::MemberAdmitted {
                participant,
                identity: actor.identity.clone(),
                role,
                epoch,
                invitation: consumed,
            },
            Vec::new(),
        ))
    }

    /// The invitee declines.
    pub fn decline(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
        invitation: &InvitationId,
    ) -> Result<Answer, Refusal> {
        self.close_invitation(
            original,
            actor,
            expected,
            invitation,
            InvitationOutcome::Declined,
        )
    }

    /// A manager or the inviter withdraws the invitation.
    pub fn cancel_invitation(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
        invitation: &InvitationId,
    ) -> Result<Answer, Refusal> {
        self.close_invitation(
            original,
            actor,
            expected,
            invitation,
            InvitationOutcome::Cancelled,
        )
    }

    fn close_invitation(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
        invitation: &InvitationId,
        outcome: InvitationOutcome,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected)? {
            return Ok(Answer::Replay { revision });
        }
        let invite = self
            .invitations
            .get(invitation)
            .ok_or(Refusal::UnknownInvitation)?;
        let allowed = match outcome {
            InvitationOutcome::Declined => invite.identity == actor.identity,
            InvitationOutcome::Cancelled => {
                self.is_manager(actor) || invite.inviter == actor.identity
            }
        };
        if !allowed {
            return Err(Refusal::Forbidden);
        }
        let invite = self.invitations.remove(invitation).expect("present");
        self.pending_for.remove(&invite.identity);
        let audience = self.audience(Some(&invite.identity));
        Ok(self.commit(
            original,
            audience,
            Fact::InvitationClosed {
                invitation: invitation.clone(),
                outcome,
            },
            Vec::new(),
        ))
    }

    /// The actor leaves the conversation; their epoch closes.
    pub fn leave(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected)? {
            return Ok(Answer::Replay { revision });
        }
        let participant = self
            .active_participant(&actor.identity)
            .cloned()
            .ok_or(Refusal::UnknownParticipant)?;
        Ok(self.depart(original, participant, Departure::Left))
    }

    /// Remove `participant` under the removal rule (`may_remove`); their
    /// epoch closes.
    pub fn remove(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
        participant: &ParticipantId,
        reason: Option<String>,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected)? {
            return Ok(Answer::Replay { revision });
        }
        if !self.members.get(participant).is_some_and(|m| m.active) {
            return Err(Refusal::UnknownParticipant);
        }
        if !self.may_remove(actor, participant) {
            return Err(Refusal::Forbidden);
        }
        if reason
            .as_ref()
            .is_some_and(|r| r.len() > 512 || r.chars().any(char::is_control))
        {
            return Err(Refusal::InvalidRequest);
        }
        let own = self
            .members
            .get(participant)
            .is_some_and(|m| m.identity == actor.identity);
        if own {
            return Ok(self.depart(original, participant.clone(), Departure::Left));
        }
        Ok(self.depart(
            original,
            participant.clone(),
            Departure::Removed {
                reason: reason.map(String::into_boxed_str),
            },
        ))
    }

    fn depart(
        &mut self,
        original: &Original,
        participant: ParticipantId,
        departure: Departure,
    ) -> Answer {
        let member = self.members.get_mut(&participant).expect("active member");
        member.active = false;
        let epoch = member.epoch;
        let identity = member.identity.clone();
        self.active -= 1;
        // Invitations the departed member issued stop being usable now.
        let mut cancelled: Vec<InvitationId> = self
            .invitations
            .iter()
            .filter(|(_, i)| i.inviter == identity)
            .map(|(id, _)| id.clone())
            .collect();
        cancelled.sort();
        for id in &cancelled {
            if let Some(i) = self.invitations.remove(id) {
                self.pending_for.remove(&i.identity);
            }
        }
        let sessions: Vec<SessionId> = self
            .dependents
            .remove(&participant)
            .map(|s| s.into_keys().collect())
            .unwrap_or_default();
        let revocations = if sessions.is_empty() {
            Vec::new()
        } else {
            vec![Revocation {
                original: original.id.clone(),
                conversation: self.id.clone(),
                participant: participant.clone(),
                epoch,
                sessions,
            }]
        };
        let audience = self.audience(Some(&identity));
        self.commit(
            original,
            audience,
            Fact::MemberDeparted {
                participant,
                epoch,
                departure,
                cancelled_invitations: cancelled,
            },
            revocations,
        )
    }

    /// A manager changes a member's conversation role. Admitted Session
    /// roles keep their own assignment, as the Store path does today.
    pub fn update_role(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: u64,
        participant: &ParticipantId,
        role: Role,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected)? {
            return Ok(Answer::Replay { revision });
        }
        if !self.is_manager(actor) {
            return Err(Refusal::Forbidden);
        }
        let member = self
            .members
            .get_mut(participant)
            .filter(|m| m.active)
            .ok_or(Refusal::UnknownParticipant)?;
        if member.role == role {
            return Err(Refusal::WrongState);
        }
        member.role = role.clone();
        let epoch = member.epoch;
        let audience = self.audience(None);
        Ok(self.commit(
            original,
            audience,
            Fact::RoleChanged {
                participant: participant.clone(),
                epoch,
                role,
            },
            Vec::new(),
        ))
    }

    // ---- priority lane ------------------------------------------------------

    /// Run one command from the urgent queue.
    pub fn apply_priority(&mut self, command: PriorityCommand) -> Result<Answer, Refusal> {
        match command {
            PriorityCommand::Remove {
                original,
                actor,
                expected,
                participant,
                reason,
            } => self.remove(&original, &actor, expected, &participant, reason),
            PriorityCommand::RevokeIdentity {
                original,
                identity,
                cause,
            } => Ok(self.revoke_identity(&original, &identity, cause)),
        }
    }

    /// The binding index (R5) revoked `identity` or its credential. The seam
    /// for credential and identity revocation: no expected revision and no
    /// permission check (the index is the authority), never refused. The
    /// member's epoch closes and its dependent Sessions get a revocation in
    /// this turn. While the owner is fenced the epoch still closes and the
    /// revocations still go out, but no intent is written: the binding
    /// index's own record is the durable fact, and the reload excludes
    /// revoked identities. An identity that is not an active member changes
    /// nothing.
    pub fn revoke_identity(
        &mut self,
        original: &Original,
        identity: &IdentityId,
        cause: RevocationCause,
    ) -> Answer {
        if let Ok(Some(revision)) = self.originals.check(&original.id, &original.digest) {
            return Answer::Replay { revision };
        }
        let Some(participant) = self.active_participant(identity).cloned() else {
            return Answer::Replay {
                revision: self.revision,
            };
        };
        if !self.is_fenced() {
            return self.depart(original, participant, Departure::Revoked { cause });
        }
        let member = self.members.get_mut(&participant).expect("active member");
        member.active = false;
        let epoch = member.epoch;
        self.active -= 1;
        let sessions: Vec<SessionId> = self
            .dependents
            .remove(&participant)
            .map(|s| s.into_keys().collect())
            .unwrap_or_default();
        Answer::from(Decision {
            revision: self.revision,
            intent: None,
            effects: Vec::new(),
            revocations: vec![Revocation {
                original: original.id.clone(),
                conversation: self.id.clone(),
                participant,
                epoch,
                sessions,
            }],
            releases: Vec::new(),
        })
    }

    // ---- grants ---------------------------------------------------------

    /// Grant `participant` presence in `session` under its current epoch and
    /// register the dependency in this turn. No durable write: the Session's
    /// own command records what it does with the grant. A host whose Session
    /// command then refuses releases the grant.
    pub fn grant(
        &mut self,
        session: &SessionId,
        participant: &ParticipantId,
    ) -> Result<Grant, Refusal> {
        if self.is_fenced() {
            return Err(Refusal::Unavailable);
        }
        let member = self
            .members
            .get(participant)
            .filter(|m| m.active)
            .ok_or(Refusal::UnknownParticipant)?;
        let grant = Grant {
            conversation: self.id.clone(),
            session: session.clone(),
            participant: participant.clone(),
            identity: member.identity.clone(),
            epoch: member.epoch,
            role: member.role.clone(),
        };
        *self
            .dependents
            .entry(participant.clone())
            .or_default()
            .entry(session.clone())
            .or_default() += 1;
        Ok(grant)
    }

    /// Grant the actor's own participant.
    pub fn grant_actor(&mut self, session: &SessionId, actor: &Actor) -> Result<Grant, Refusal> {
        let participant = self
            .active_participant(&actor.identity)
            .cloned()
            .ok_or(Refusal::Forbidden)?;
        self.grant(session, &participant)
    }

    /// A Session no longer depends on the epoch. A release for a closed or
    /// superseded epoch changes nothing.
    pub fn release(&mut self, release: &Release) {
        let current = self
            .members
            .get(&release.participant)
            .is_some_and(|m| m.active && m.epoch == release.epoch);
        if !current {
            return;
        }
        if let Some(set) = self.dependents.get_mut(&release.participant) {
            if let Some(count) = set.get_mut(&release.session) {
                *count -= 1;
                if *count == 0 {
                    set.remove(&release.session);
                }
            }
            if set.is_empty() {
                self.dependents.remove(&release.participant);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::tests::{a, admin, cid, ident, inv, orig, p, sid as s};

    fn conv() -> Conversation {
        Conversation::new(
            cid("c1"),
            ident("owner"),
            p("p-owner"),
            Role::new("owner").unwrap(),
            ConversationLimits::default(),
        )
    }

    fn applied(answer: Result<Answer, Refusal>) -> Decision {
        match answer {
            Ok(Answer::Applied(d)) => *d,
            other => panic!("expected applied, got {other:?}"),
        }
    }

    /// The owner, a manager and two plain members (revision 3).
    fn staffed() -> Conversation {
        let mut c = conv();
        let owner = a("owner");
        for (i, (who, role)) in [
            ("mgr", Role::manager()),
            ("bob", Role::participant()),
            ("carol", Role::participant()),
        ]
        .into_iter()
        .enumerate()
        {
            applied(c.add(
                &orig(&format!("add-{who}")),
                &owner,
                i as u64,
                ident(who),
                p(&format!("p-{who}")),
                role,
            ));
        }
        c
    }

    #[test]
    fn removal_rule_leave_self_manager_others_admin_owner() {
        // A plain member cannot remove another member.
        let mut c = staffed();
        let r = c.remove(&orig("x1"), &a("bob"), 3, &p("p-carol"), None);
        assert_eq!(r.unwrap_err(), Refusal::Forbidden);
        assert!(c.member(&p("p-carol")).unwrap().active);
        // Anyone may leave: removing yourself is leaving.
        let d = applied(c.remove(&orig("x2"), &a("bob"), 3, &p("p-bob"), None));
        assert!(matches!(
            d.intent.as_ref().map(|i| &i.fact),
            Some(Fact::MemberDeparted {
                departure: Departure::Left,
                ..
            })
        ));
        // A manager removes another member.
        let d = applied(c.remove(&orig("x3"), &a("mgr"), 4, &p("p-carol"), None));
        assert!(matches!(
            d.intent.as_ref().map(|i| &i.fact),
            Some(Fact::MemberDeparted {
                departure: Departure::Removed { .. },
                ..
            })
        ));
        // Not even a manager removes the owner; an administrator does.
        let r = c.remove(&orig("x4"), &a("mgr"), 5, &p("p-owner"), None);
        assert_eq!(r.unwrap_err(), Refusal::Forbidden);
        assert!(c.member(&p("p-owner")).unwrap().active);
        applied(c.remove(&orig("x5"), &admin("root"), 5, &p("p-owner"), None));
        assert!(!c.member(&p("p-owner")).unwrap().active);
    }

    #[test]
    fn the_owner_removes_others_and_a_demoted_manager_cannot() {
        let mut c = staffed();
        applied(c.remove(&orig("x1"), &a("owner"), 3, &p("p-bob"), None));
        // The manager role is read at the command: once demoted, refused.
        applied(c.update_role(
            &orig("r1"),
            &a("owner"),
            4,
            &p("p-mgr"),
            Role::participant(),
        ));
        let r = c.remove(&orig("x2"), &a("mgr"), 5, &p("p-carol"), None);
        assert_eq!(r.unwrap_err(), Refusal::Forbidden);
        // A manager who left holds no role any more.
        let mut c = staffed();
        applied(c.leave(&orig("l1"), &a("mgr"), 3));
        let r = c.remove(&orig("x3"), &a("mgr"), 4, &p("p-carol"), None);
        assert_eq!(r.unwrap_err(), Refusal::Forbidden);
        // The priority lane applies the same rule.
        let r = c.apply_priority(PriorityCommand::Remove {
            original: orig("x4"),
            actor: a("bob"),
            expected: 4,
            participant: p("p-carol"),
            reason: None,
        });
        assert_eq!(r.unwrap_err(), Refusal::Forbidden);
    }

    #[test]
    fn invite_join_leave_rejoin_advances_the_epoch() {
        let mut c = conv();
        let owner = admin("owner");
        applied(c.invite(
            &orig("i1"),
            &owner,
            0,
            inv("inv1"),
            ident("bob"),
            Role::participant(),
            100,
            10,
        ));
        let d = applied(c.join(&orig("j1"), &a("bob"), 1, &inv("inv1"), p("p-bob"), 20));
        assert_eq!(d.revision, 2);
        let Some(Intent {
            fact: Fact::MemberAdmitted {
                epoch, invitation, ..
            },
            ..
        }) = d.intent
        else {
            panic!("admission fact")
        };
        assert_eq!((epoch, invitation), (1, Some(inv("inv1"))));
        assert!(c.invitation(&inv("inv1")).is_none(), "consumed");

        c.grant(&s("s1"), &p("p-bob")).unwrap();
        let d = applied(c.leave(&orig("l1"), &a("bob"), 2));
        assert_eq!(
            d.revocations,
            vec![Revocation {
                original: orig("l1").id,
                conversation: cid("c1"),
                participant: p("p-bob"),
                epoch: 1,
                sessions: vec![s("s1")],
            }]
        );
        assert_eq!(c.dependents(&p("p-bob")).count(), 0);
        assert_eq!(
            c.grant(&s("s1"), &p("p-bob")),
            Err(Refusal::UnknownParticipant)
        );

        applied(c.add(
            &orig("a1"),
            &owner,
            3,
            ident("bob"),
            p("ignored"),
            Role::participant(),
        ));
        let m = c.member(&p("p-bob")).unwrap();
        assert_eq!(
            (m.epoch, m.active),
            (2, true),
            "same participant, new epoch"
        );
    }

    #[test]
    fn refusals_change_nothing_and_replays_write_nothing() {
        let mut c = conv();
        let owner = admin("owner");
        assert_eq!(
            c.add(
                &orig("x"),
                &a("mallory"),
                0,
                ident("m"),
                p("p-m"),
                Role::participant()
            ),
            Err(Refusal::Forbidden)
        );
        assert_eq!(
            c.add(
                &orig("x"),
                &owner,
                7,
                ident("m"),
                p("p-m"),
                Role::participant()
            ),
            Err(Refusal::StaleRevision)
        );
        assert_eq!(c.revision(), 0);
        applied(c.add(
            &orig("x"),
            &owner,
            0,
            ident("m"),
            p("p-m"),
            Role::participant(),
        ));
        // Retried with the old expected revision: replay, not a conflict.
        assert_eq!(
            c.add(
                &orig("x"),
                &owner,
                0,
                ident("m"),
                p("p-m"),
                Role::participant()
            ),
            Ok(Answer::Replay { revision: 1 })
        );
        assert_eq!(
            c.add(
                &Original {
                    id: orig("x").id,
                    digest: "other".into()
                },
                &owner,
                1,
                ident("m"),
                p("p-m"),
                Role::participant()
            ),
            Err(Refusal::Conflict)
        );
        assert_eq!(c.revision(), 1);
    }

    #[test]
    fn expired_invitation_cannot_be_used_and_is_replaceable() {
        let mut c = conv();
        let owner = admin("owner");
        applied(c.invite(
            &orig("i1"),
            &owner,
            0,
            inv("a"),
            ident("bob"),
            Role::participant(),
            50,
            0,
        ));
        assert_eq!(
            c.invite(
                &orig("i2"),
                &owner,
                1,
                inv("b"),
                ident("bob"),
                Role::participant(),
                90,
                10
            ),
            Err(Refusal::WrongState),
            "one live invitation per identity"
        );
        assert_eq!(
            c.join(&orig("j"), &a("bob"), 1, &inv("a"), p("p-bob"), 50),
            Err(Refusal::InvitationExpired)
        );
        let d = applied(c.invite(
            &orig("i3"),
            &owner,
            1,
            inv("b"),
            ident("bob"),
            Role::participant(),
            90,
            60,
        ));
        assert!(matches!(
            d.intent.unwrap().fact,
            Fact::InvitationIssued { replaced: Some(ref r), .. } if *r == inv("a")
        ));
        assert_eq!(
            c.join(&orig("j2"), &a("eve"), 2, &inv("b"), p("p-eve"), 61),
            Err(Refusal::Forbidden),
            "only the invitee joins"
        );
    }

    #[test]
    fn departure_cancels_invitations_the_member_issued() {
        let mut c = conv();
        let mut owner = admin("owner");
        owner.identity = ident("owner");
        applied(c.add(
            &orig("a"),
            &owner,
            0,
            ident("mod"),
            p("p-mod"),
            Role::participant(),
        ));
        // An admin acting as `mod` invites; `mod` is the inviter of record.
        let modr = Actor {
            identity: ident("mod"),
            admin: true,
            manage_sessions: false,
            place: None,
        };
        applied(c.invite(
            &orig("i"),
            &modr,
            1,
            inv("x"),
            ident("bob"),
            Role::participant(),
            99,
            0,
        ));
        let d = applied(c.remove(&orig("r"), &owner, 2, &p("p-mod"), Some("spam".into())));
        let Some(Intent {
            fact:
                Fact::MemberDeparted {
                    cancelled_invitations,
                    ..
                },
            ..
        }) = d.intent
        else {
            panic!()
        };
        assert_eq!(cancelled_invitations, vec![inv("x")]);
        assert_eq!(
            c.join(&orig("j"), &a("bob"), 3, &inv("x"), p("p-bob"), 1),
            Err(Refusal::UnknownInvitation)
        );
    }

    #[test]
    fn release_of_a_closed_epoch_does_not_touch_the_new_one() {
        let mut c = conv();
        let owner = admin("owner");
        applied(c.add(
            &orig("a"),
            &owner,
            0,
            ident("bob"),
            p("p-bob"),
            Role::participant(),
        ));
        c.grant(&s("s1"), &p("p-bob")).unwrap();
        applied(c.remove(&orig("r"), &owner, 1, &p("p-bob"), None));
        applied(c.add(
            &orig("a2"),
            &owner,
            2,
            ident("bob"),
            p("p-bob"),
            Role::participant(),
        ));
        c.grant(&s("s1"), &p("p-bob")).unwrap();
        c.release(&Release {
            session: s("s1"),
            participant: p("p-bob"),
            epoch: 1,
        });
        assert_eq!(
            c.dependents(&p("p-bob")).count(),
            1,
            "stale release ignored"
        );
        c.release(&Release {
            session: s("s1"),
            participant: p("p-bob"),
            epoch: 2,
        });
        assert_eq!(c.dependents(&p("p-bob")).count(), 0);
    }

    #[test]
    fn a_revocation_names_only_the_sessions_that_depend_on_the_epoch() {
        let mut c = Conversation::new(
            cid("c1"),
            ident("owner"),
            p("p-owner"),
            Role::new("owner").unwrap(),
            ConversationLimits {
                members: 2_000,
                ..Default::default()
            },
        );
        let owner = admin("owner");
        for i in 0..1_000u64 {
            applied(c.add(
                &orig(&format!("a{i}")),
                &owner,
                i,
                ident(&format!("m{i}")),
                p(&format!("p{i}")),
                Role::participant(),
            ));
            c.grant(&s(&format!("s{i}")), &p(&format!("p{i}"))).unwrap();
        }
        c.grant(&s("s7-extra"), &p("p7")).unwrap();
        let d = applied(c.remove(&orig("r"), &owner, 1_000, &p("p7"), None));
        assert_eq!(d.revocations.len(), 1);
        assert_eq!(d.revocations[0].sessions, vec![s("s7"), s("s7-extra")]);
    }
}
