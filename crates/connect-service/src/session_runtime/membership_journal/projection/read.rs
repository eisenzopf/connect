//! Reads select one immutable receipt or project the current confirmed view.
//! A stored identity and epoch can only narrow a new admission.
use super::*;
use std::sync::atomic::Ordering;

impl Appearance {
    /// `ahead`: the directory is newer than what this Session recorded, so
    /// somebody it no longer lists has been removed.
    fn snapshot(&self, directory: &Directory, ahead: bool) -> Result<RuntimeRosterMember, Refusal> {
        let member = match directory.active_member(&self.member.identity) {
            Ok(current)
                if self.state != "removed"
                    && current.participant_id == self.member.participant
                    && current.identity_id == self.member.identity
                    && current.membership_epoch == self.member.epoch =>
            {
                current
            }
            Err(Refusal::Unavailable) => return Err(Refusal::Unavailable),
            _ if ahead || matches!(self.state, "left" | "removed") => MemberView {
                participant_id: self.member.participant.clone(),
                identity_id: self.member.identity.clone(),
                conversation_id: directory.conversation.as_str().into(),
                kind: self.member.kind.clone(),
                role: self.member.role.clone(),
                membership_epoch: self.member.epoch,
                active: false,
                removal_reason: None,
            },
            _ => return Err(Refusal::StaleEpoch),
        };
        let state = match self.state {
            "left" => "left",
            _ if !member.active => "removed",
            state => state,
        };
        Ok(RuntimeRosterMember {
            invitation: self.invitation.clone(),
            member,
            state: state.into(),
            role: self.role.clone(),
            accepted: self.accepted.clone(),
        })
    }
}

impl Views {
    /// A physical replacement advances both public revisions. Its receipt
    /// belongs to the movement subject. Never manufacture a membership
    /// command or move the membership subject's sequence watermark.
    pub(in crate::session_runtime::membership_journal) fn replace_attachment(
        &self,
        directory: &Directory,
        session_k: i64,
        sid: &str,
        initiator: &str,
        issuer: &Member,
        base: u64,
        updated_at: i64,
    ) -> Result<(), Refusal> {
        let mut state = self.state.write().map_err(|_| Refusal::Unavailable)?;
        let live = state
            .sessions
            .get_mut(&(directory.tenant_k, session_k))
            .ok_or(Refusal::WrongScope)?;
        if live.session.id != sid
            || live.session.conversation_id != directory.conversation.as_str()
            || live.conversation_k != directory.conversation_k
            || live.initiator != initiator
        {
            return Err(Refusal::WrongScope);
        }
        if live.session.topology_revision != base {
            return Err(Refusal::StaleRevision);
        }
        if terminal(&live.session.state) {
            return Err(Refusal::Ended);
        }
        if !live
            .participants
            .get(&issuer.participant)
            .is_some_and(|row| row.state == "present" && row.member.same_appearance(issuer))
        {
            return Err(Refusal::StaleEpoch);
        }
        let revision = live
            .session
            .revision
            .checked_add(1)
            .ok_or(Refusal::Capacity)?;
        live.session.topology_revision = base.checked_add(1).ok_or(Refusal::Capacity)?;
        live.session.revision = revision;
        live.session.updated_at = updated_at;
        Ok(())
    }

    /// A held cut may advance the topology after a Conversation removal
    /// fenced an original appearance but before its Session withdrawal.
    /// Only that exact closing epoch can defer the intermediate roster.
    pub(in crate::session_runtime::membership_journal) fn pending_cut_withdrawal(
        &self,
        directory: &Directory,
        session_k: i64,
        sid: &str,
        revision: u64,
    ) -> Result<bool, Refusal> {
        if directory.withdrawing.load(Ordering::Acquire) == 0
            || directory.propagation_failed.load(Ordering::Acquire)
        {
            return Ok(false);
        }
        let state = self.state.read().map_err(|_| Refusal::Unavailable)?;
        let live = state
            .sessions
            .get(&(directory.tenant_k, session_k))
            .ok_or(Refusal::WrongScope)?;
        if live.session.id != sid
            || live.session.conversation_id != directory.conversation.as_str()
            || live.conversation_k != directory.conversation_k
            || live.session.topology_revision != revision
        {
            return Err(Refusal::WrongScope);
        }
        let revoked = directory.revoked.read().map_err(|_| Refusal::Unavailable)?;
        let mut pending = false;
        for appearance in live
            .participants
            .values()
            .filter(|a| !matches!(a.state, "left" | "removed"))
        {
            let member = &appearance.member;
            let prior = directory.member(&member.identity)?;
            if !prior.same_appearance(member) {
                return Err(Refusal::StaleEpoch);
            }
            pending |= revoked.contains(&member.identity);
        }
        Ok(pending)
    }

    /// Metadata lookup for admission only. The caller must check current
    /// credential scope and obtain the protected result before replying.
    pub(crate) fn operation(&self, identity: &str, operation: &str) -> Option<OperationRecord> {
        self.state
            .read()
            .ok()?
            .receipt(identity, operation)
            .map(|saved| saved.record.clone())
    }

    /// The revision an end or a leave was applied to, if a switch came
    /// between its caller's revision and its own record.
    pub(crate) fn followed(&self, identity: &str, operation: &str) -> Option<u64> {
        self.state
            .read()
            .ok()?
            .receipt(identity, operation)?
            .followed
    }

    fn authorized(
        &self,
        directory: &Directory,
        actor: &Actor,
        operation: &str,
    ) -> Result<(Arc<Receipt>, MemberView), Refusal> {
        if directory.withdrawing.load(Ordering::Acquire) != 0
            || directory.propagation_failed.load(Ordering::Acquire)
        {
            return Err(Refusal::Unavailable);
        }
        let identity = actor.identity.as_str();
        let current = directory.active_member(identity)?;
        let (receipt, initiator) = {
            let state = self.state.read().map_err(|_| Refusal::Unavailable)?;
            let receipt = state
                .receipt(identity, operation)
                .ok_or(Refusal::Forbidden)?;
            let live = state
                .sessions
                .get(&receipt.key)
                .ok_or(Refusal::Unavailable)?;
            if live.conversation_k != directory.conversation_k
                || live.session.conversation_id != directory.conversation.as_str()
                || live.session.id
                    != receipt
                        .record
                        .session_id
                        .as_deref()
                        .ok_or(Refusal::WrongScope)?
            {
                return Err(Refusal::WrongScope);
            }
            (receipt.clone(), live.initiator.clone())
        };
        if current.identity_id != identity
            || !current.active
            || receipt.actor != identity
            || receipt.key.0 != directory.tenant_k
            || receipt.participant != current.participant_id
            || receipt.epoch != current.membership_epoch
            || (receipt.manager && !actor.admin && !actor.manage_sessions && identity != initiator)
        {
            return Err(Refusal::Forbidden);
        }
        if let Some((issuer, subject)) = &receipt.source {
            let source = directory.active_member(issuer)?;
            if !source.active
                || source.identity_id != *issuer
                || subject.as_ref().is_some_and(|(participant, epoch)| {
                    source.participant_id != *participant || source.membership_epoch != *epoch
                })
            {
                return Err(Refusal::Forbidden);
            }
        }
        Ok((receipt, current))
    }

    pub(crate) fn authorized_operation(
        &self,
        directory: &Directory,
        actor: &Actor,
        operation_id: &str,
    ) -> Result<OperationRecord, Refusal> {
        self.authorized(directory, actor, operation_id)
            .map(|(receipt, _)| receipt.record.clone())
    }

    /// Reuse the same disclosure checks as operation.get before giving
    /// the owner an original. This lookup never returns a command result.
    pub(in crate::session_runtime::membership_journal) fn retained_original(
        &self,
        admission: &Admission,
        operation: &str,
    ) -> Result<Option<Arc<MembershipOriginal>>, Refusal> {
        let actor = &admission.actor;
        if self
            .state
            .read()
            .map_err(|_| Refusal::Unavailable)?
            .receipt(actor.identity.as_str(), operation)
            .is_none()
        {
            return Ok(None);
        }
        let (saved, _) = self.authorized(&admission.directory, actor, operation)?;
        if saved.key != (admission.directory.tenant_k, admission.session_k) {
            return Err(Refusal::WrongScope);
        }
        Ok(Some(saved.original.clone()))
    }

    pub(crate) fn result(
        &self,
        directory: &Directory,
        session_k: i64,
        actor: &Actor,
        operation_id: &str,
    ) -> Result<(OperationRecord, PeerSessionProjection), Refusal> {
        let (receipt, member) = self.authorized(directory, actor, operation_id)?;
        let key = (directory.tenant_k, session_k);
        if receipt.key != key {
            return Err(Refusal::WrongScope);
        }
        let state = self.state.read().map_err(|_| Refusal::Unavailable)?;
        let live = state.sessions.get(&key).ok_or(Refusal::Unavailable)?;
        let present = live
            .participants
            .get(&member.participant_id)
            .is_some_and(|row| {
                row.member.epoch == member.membership_epoch
                    && row.member.identity == member.identity_id
                    && row.state == "present"
            });
        Ok((
            receipt.record.clone(),
            PeerSessionProjection {
                session: self.current(key, live)?,
                initiator_identity: live.initiator.clone(),
                conversation_k: directory.conversation_k,
                conversation_revision: directory.revision(),
                actor: member,
                present,
            },
        ))
    }

    /// A current Conversation member can still leave a Session or lose a
    /// role. Fence an admitted decision to the observed Session generation
    /// without depending on which historical codec policy is being read.
    pub(crate) fn codec_member_fence(
        self: &Arc<Self>,
        directory: Arc<Directory>,
        session_k: i64,
        actor: &MemberView,
        topology: u64,
    ) -> impl Fn() -> bool + Send + Sync + 'static {
        let views = self.clone();
        let key = (directory.tenant_k, session_k);
        let identity = actor.identity_id.clone();
        let participant = actor.participant_id.clone();
        let epoch = actor.membership_epoch;
        move || {
            directory.withdrawing.load(Ordering::Acquire) == 0
                && !directory.propagation_failed.load(Ordering::Acquire)
                && views.state.try_read().is_ok_and(|state| {
                    state.sessions.get(&key).is_some_and(|live| {
                        live.session.topology_revision == topology
                            && !terminal(&live.session.state)
                            && live.participants.get(&participant).is_some_and(|row| {
                                row.state == "present"
                                    && row.member.epoch == epoch
                                    && row.member.identity == identity
                            })
                    })
                })
        }
    }

    fn current(&self, key: Key, live: &Live) -> Result<SessionView, Refusal> {
        let mut session = live.session.clone();
        session.is_main = self
            .mains
            .read()
            .map_err(|_| Refusal::Unavailable)?
            .current(key, live.conversation_k);
        Ok(session)
    }

    /// The runtime consumer needs the entire original audience, including
    /// departures. A missing former member must stay inactive on restart.
    pub(crate) fn snapshot(
        &self,
        directory: &Directory,
        session_k: i64,
    ) -> Result<RuntimeRoster, Refusal> {
        self.snapshot_in(directory, session_k, false)
    }

    /// The same under a directory that this Session has yet to follow.
    pub(in crate::session_runtime::membership_journal) fn snapshot_ahead(
        &self,
        directory: &Directory,
        session_k: i64,
    ) -> Result<RuntimeRoster, Refusal> {
        self.snapshot_in(directory, session_k, true)
    }

    fn snapshot_in(
        &self,
        directory: &Directory,
        session_k: i64,
        ahead: bool,
    ) -> Result<RuntimeRoster, Refusal> {
        let key = (directory.tenant_k, session_k);
        let state = self.state.read().map_err(|_| Refusal::Unavailable)?;
        let live = state.sessions.get(&key).ok_or(Refusal::Unavailable)?;
        if directory.conversation.as_str() != live.session.conversation_id
            || directory.conversation_k != live.conversation_k
        {
            return Err(Refusal::WrongScope);
        }
        self.roster(directory, key, live, ahead)
    }

    /// The roster these staged commands will publish, in their order. A
    /// first opening has none before it, and nobody to lose.
    pub(in crate::session_runtime::membership_journal) fn foresee(
        &self,
        directory: &Directory,
        staged: &[&Proposal],
    ) -> Option<RuntimeRoster> {
        let key = staged.first()?.key;
        let mut live = self.state.read().ok()?.sessions.get(&key)?.clone();
        for proposal in staged {
            live.session = proposal.session.clone();
            for row in &proposal.changes {
                live.participants
                    .insert(row.member.participant.clone(), row.clone());
            }
            if terminal(&live.session.state) {
                live.retire();
            }
        }
        self.roster(directory, key, &live, false).ok()
    }

    /// The same for a confirmed cut. A handoff of the conversation role also
    /// changes the two defaults, which the directory learns only later.
    pub(in crate::session_runtime::membership_journal) fn foresee_topology(
        &self,
        directory: &Directory,
        session_k: i64,
        effect: &connect_store::ConfirmedTopology,
        at: i64,
    ) -> Option<RuntimeRoster> {
        let key = (directory.tenant_k, session_k);
        let mut live = self.state.read().ok()?.sessions.get(&key)?.clone();
        live.moved(effect, at).ok()?;
        let mut roster = self.roster(directory, key, &live, false).ok()?;
        if let Some(h) = effect
            .handoff
            .as_ref()
            .filter(|h| h.conversation_revision.is_some())
        {
            for row in &mut roster.members {
                if row.member.participant_id == h.incoming {
                    row.member.role = h.role.clone();
                } else if row.member.participant_id == h.outgoing {
                    row.member.role = "observer".into();
                }
            }
        }
        Some(roster)
    }

    fn roster(
        &self,
        directory: &Directory,
        key: Key,
        live: &Live,
        ahead: bool,
    ) -> Result<RuntimeRoster, Refusal> {
        let mut members = live
            .participants
            .values()
            .map(|entry| entry.snapshot(directory, ahead))
            .collect::<Result<Vec<_>, _>>()?;
        members.sort_unstable_by(|a, b| a.member.participant_id.cmp(&b.member.participant_id));
        if directory.closed && !terminal(&live.session.state) {
            return Err(Refusal::WrongState);
        }
        Ok(RuntimeRoster {
            closed: directory.closed,
            codec_policy: live.codec_policy.clone(),
            record_retention: live.retention.clone(),
            terminal_reason_code: live.reason_code,
            record_connections: Vec::new(),
            counterpart_identity: live.counterpart.clone(),
            reconnect_deadline: None,
            session: self.current(key, live)?,
            initiator_identity: live.initiator.clone(),
            conversation_k: directory.conversation_k,
            conversation_revision: directory.revision(),
            tenant: directory.tenant_name(),
            members,
        })
    }

    pub(crate) fn session(&self, sid: &str) -> Option<SessionView> {
        let state = self.state.read().ok()?;
        let key = (*state.names.get(sid)?)?;
        self.current(key, state.sessions.get(&key)?).ok()
    }

    /// Called by the lifecycle publisher after an observed state transition
    /// commits. Only a terminal change advances the topology counter.
    pub(crate) fn project_lifecycle(
        &self,
        sid: &str,
        expected_topology: u64,
        state: &str,
        at_ms: i64,
        reason: Option<&str>,
    ) -> Result<SessionView, Refusal> {
        if !matches!(state, "accepted" | "ready" | "active" | "ended" | "failed") || at_ms <= 0 {
            return Err(Refusal::InvalidRequest);
        }
        let mut index = self.state.write().map_err(|_| Refusal::Unavailable)?;
        let key = index
            .names
            .get(sid)
            .copied()
            .flatten()
            .ok_or(Refusal::WrongScope)?;
        let live = index.sessions.get_mut(&key).ok_or(Refusal::Unavailable)?;
        if expected_topology != live.session.topology_revision {
            return Err(Refusal::StaleRevision);
        }
        if live.session.state == state {
            return self.current(key, live);
        }
        if terminal(&live.session.state) {
            return Err(Refusal::Ended);
        }
        let revision = live
            .session
            .revision
            .checked_add(1)
            .ok_or(Refusal::Capacity)?;
        let before = live.promised();
        if terminal(state) {
            live.session.topology_revision = live
                .session
                .topology_revision
                .checked_add(1)
                .ok_or(Refusal::Capacity)?;
            live.session.ended_reason = reason.map(str::to_owned);
            live.retire();
            // A terminal state returned above: this Session was open.
            self.ended();
            if !self.restoring {
                self.mains
                    .write()
                    .map_err(|_| Refusal::Unavailable)?
                    .observe(key, live.conversation_k, false, true);
            }
        }
        live.session.state = state.into();
        live.session.updated_at = at_ms / 1000;
        live.session.revision = revision;
        self.settle(before, live.promised());
        let current = self.current(key, live);
        #[cfg(any(test, feature = "test-support"))]
        self.recount(&index);
        current
    }
}
