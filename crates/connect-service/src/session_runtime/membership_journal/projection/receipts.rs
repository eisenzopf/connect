//! Preserve the original normalized command's result and the complete list
//! of principals that its credential needed to reach. A request for status
//! still needs a currently admitted actor with the same conversation epoch.
use super::*;
use connect_protocol::{session_control::Target, session_decisions::DecisionOutcome, Error};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

/// A length-delimited namespace avoids collisions between issuers, tenants
/// and command IDs containing separators. Keep this independent of a retry's
/// receipt delivery time and of the order subjects load after restart.
pub(crate) fn record_id(tenant: &str, issuer: &str, operation: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"connect/session/operation/v1");
    for value in [tenant, issuer, operation] {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value.as_bytes());
    }
    format!("opr_{}", hex::encode(hash.finalize()))
}

pub(crate) fn control(record: &OperationRecord) -> connect_protocol::Result<ControlOutcome> {
    if record.state != OperationState::Completed {
        return Err(Error::forbidden());
    }
    let value = record.result.as_ref().ok_or_else(Error::storage)?;
    let Outcome::SessionControl(body) =
        serde_json::from_value(value.clone()).map_err(|_| Error::storage())?
    else {
        return Err(Error::forbidden());
    };
    if body.operation_id != record.operation_id
        || record.session_id.as_deref() != Some(body.session.id.as_str())
        || record.conversation_id.as_deref() != Some(body.session.conversation_id.as_str())
    {
        return Err(Error::storage());
    }
    Ok(body)
}

impl Proposal {
    pub(super) fn receipt(
        &self,
        seq: i64,
        original: Arc<MembershipOriginal>,
    ) -> Result<Receipt, Refusal> {
        let r = &self.request;
        let outcome = match &r.action {
            Action::Cancel {
                reason_code,
                reason,
            }
            | Action::Reject {
                reason_code,
                reason,
            } => Outcome::SessionDecision(DecisionOutcome {
                operation_id: r.operation_id.clone(),
                conversation_id: r.conversation_id.clone(),
                session_id: r.session_id.clone(),
                state: if matches!(&r.action, Action::Reject { .. }) {
                    "rejected"
                } else {
                    "cancelled"
                }
                .into(),
                revision: self.session.topology_revision,
                reason_code: *reason_code,
                reason: reason.clone(),
            }),
            _ => Outcome::SessionControl(ControlOutcome {
                operation_id: r.operation_id.clone(),
                action: r.action.name().into(),
                session: self.session.clone(),
                codec_reconciliation: self.codec.clone(),
            }),
        };
        let manager = match &r.action {
            Action::Invite { .. } => !self.initial,
            Action::Role { .. } | Action::Cancel { .. } | Action::Renegotiate { .. } => true,
            Action::Leave { participant_id } => participant_id != &self.issuer.participant,
            Action::End { .. } | Action::Upgrade { .. } => self.not_present,
            _ => false,
        };
        let record = OperationRecord {
            operation_id: r.operation_id.clone(),
            record_id: record_id(&self.tenant, &self.issuer.identity, &r.operation_id),
            command_type: r.action.required_scope().into(),
            conversation_id: Some(r.conversation_id.clone()),
            session_id: Some(r.session_id.clone()),
            connection_id: None,
            expected_revision: self.asked_revision,
            subscription_record_id: None,
            state: OperationState::Completed,
            // A local command completes in its first durable outcome.
            // The Session topology revision lives in the typed result.
            revision: 0,
            expires_at: None,
            created_at: self.session.updated_at,
            updated_at: self.session.updated_at,
            cancel_requested: false,
            result: Some(serde_json::to_value(outcome).map_err(|_| Refusal::Unavailable)?),
            problem: None,
            effects: Vec::new(),
            causal_event_ids: Vec::new(),
            custody: None,
            events_omitted: 0,
        };
        Ok(Receipt {
            original,
            decision_session: matches!(&r.action, Action::Reject { .. } | Action::Cancel { .. })
                .then(|| Box::new(self.session.clone())),
            key: self.key,
            actor: self.issuer.identity.clone(),
            participant: self.issuer.participant.clone(),
            epoch: self.issuer.epoch,
            source: self.source.clone(),
            recipients: self.recipients.clone(),
            manager,
            seq,
            record,
            followed: r
                .expected_revision
                .filter(|applied| Some(*applied) != self.asked_revision),
        })
    }
}

impl Live {
    /// A new End needs a manager, or a participant who is present now. Nobody
    /// is present once the Session has ended, so only a manager reaches the
    /// owner's answer that it has. Everyone else gets the answer that an
    /// unknown Session gives.
    fn may_end(&self, member: &Member, issuer: &connect_store::Actor) -> bool {
        self.initiator == member.identity
            || issuer.permits("session.manage")
            || issuer.permits("admin")
            || (!terminal(&self.session.state)
                && self
                    .participants
                    .get(&member.participant)
                    .is_some_and(|row| {
                        row.state == "present"
                            && row.member.epoch == member.epoch
                            && row.member.identity == member.identity
                    }))
    }
}

impl Receipt {
    pub(super) fn permits(&self, issuer: &connect_store::Actor) -> bool {
        self.actor == issuer.identity_id
            && issuer.permits(&self.record.command_type)
            && self
                .recipients
                .iter()
                .all(|identity| issuer.permits_recipient(identity))
    }
}

/// Include the invitation's original issuer even when a second manager
/// issued the invitation. Later commands cannot rewrite this list.
pub(super) fn resources(
    dir: &Directory,
    actor: &Member,
    request: &Request,
    live: Option<&Live>,
) -> Result<Vec<String>, Refusal> {
    let mut ids = BTreeSet::from([actor.identity.clone()]);
    if let Some(live) = live {
        if live.conversation_k != dir.conversation_k
            || live.session.id != request.session_id
            || live.session.conversation_id != request.conversation_id
        {
            return Err(Refusal::WrongScope);
        }
        ids.insert(live.initiator.clone());
    }
    match &request.action {
        Action::Invite { participants, .. } => {
            for alias in participants {
                let Target::Member(name) =
                    Target::parse(alias).map_err(|_| Refusal::InvalidRequest)?
                else {
                    return Err(Refusal::WrongScope);
                };
                let target = dir.member(&name)?;
                if target.identity == actor.identity {
                    return Err(Refusal::Forbidden);
                }
                ids.insert(target.identity.clone());
            }
        }
        Action::Accept { .. } | Action::Reject { .. } => {
            let target = live
                .and_then(|s| s.participants.get(&actor.participant))
                .filter(|p| {
                    p.member.epoch == actor.epoch
                        && p.member.identity == actor.identity
                        // A person whose invitation was cancelled still reaches
                        // the owner, at whatever revision the late decision
                        // names, and the owner answers "conflict" and saves
                        // nothing. Somebody who was never invited carries no
                        // such mark and stays forbidden. Keep the original
                        // issuer, epoch and recipient checks below, which
                        // every decision passes.
                        && (p.state == "invited" || p.cancelled_pending)
                })
                .ok_or(Refusal::WrongState)?;
            let source = target.invitation.as_ref().ok_or(Refusal::Forbidden)?;
            let (id, pid, epoch) = (&source.issuer, &source.participant, &source.epoch);
            let sender = dir.active_member(id)?;
            if sender.identity_id != *id
                || sender.participant_id != *pid
                || sender.membership_epoch != *epoch
            {
                return Err(Refusal::StaleEpoch);
            }
            ids.insert(id.clone());
        }
        Action::Leave { participant_id } | Action::Role { participant_id, .. } => {
            let member = dir.member(participant_id)?;
            if &member.participant != participant_id {
                return Err(Refusal::WrongScope);
            }
            ids.insert(member.identity.clone());
        }
        Action::End { .. }
        | Action::Cancel { .. }
        | Action::Upgrade { .. }
        | Action::Renegotiate { .. } => {
            let session = live.ok_or(Refusal::WrongScope)?;
            for row in session
                .participants
                .values()
                .filter(|row| matches!(row.state, "present" | "invited"))
            {
                ids.insert(row.member.identity.clone());
            }
        }
    }
    Ok(ids.into_iter().collect())
}

impl Views {
    /// Check a fresh credential against the frozen scope for a retry and
    /// the exact affected set for a new command. No SQL or receiver scan
    /// for changes scoped to a single participant.
    pub(crate) fn allows(
        &self,
        directory: &Directory,
        session_k: i64,
        issuer: &connect_store::Actor,
        request: &Request,
    ) -> bool {
        if directory.closed
            || !issuer.permits(request.action.required_scope())
            || directory.conversation.as_str() != request.conversation_id
        {
            return false;
        }
        let Ok(actor) = directory.member(&issuer.identity_id) else {
            return false;
        };
        if actor.identity != issuer.identity_id
            || directory.active_member(&issuer.identity_id).is_err()
        {
            return false;
        }
        let key = (directory.tenant_k, session_k);
        let Ok(state) = self.state.read() else {
            return false;
        };
        if let Some(saved) = state.receipt(&issuer.identity_id, &request.operation_id) {
            return saved.key == key
                && saved.participant == actor.participant
                && saved.epoch == actor.epoch
                && saved.permits(issuer);
        }
        let live = state.sessions.get(&key);
        if matches!(request.action, Action::End { .. })
            && !live.is_some_and(|live| live.may_end(actor, issuer))
        {
            return false;
        }
        resources(directory, actor, request, live)
            .is_ok_and(|ids| ids.iter().all(|id| issuer.permits_recipient(id)))
    }

    pub(crate) fn allows_read(
        &self,
        identity: &str,
        operation: &str,
        issuer: &connect_store::Actor,
    ) -> bool {
        identity == issuer.identity_id
            && self.state.read().is_ok_and(|state| {
                state
                    .receipt(identity, operation)
                    .is_some_and(|saved| saved.permits(issuer))
            })
    }
}

impl Views {
    /// Only a matching committed command can supply a public historical
    /// snapshot. Never substitute the latest Session for a missing receipt.
    pub(in crate::session_runtime::membership_journal) fn journal_snapshot(
        &self,
        body: &super::super::Body,
        seq: i64,
        actor: &connect_store::Actor,
        participant: &str,
        epoch: u64,
    ) -> connect_protocol::Result<Option<(SessionView, Option<String>)>> {
        let request = &body.request;
        let saved = self
            .state
            .read()
            .map_err(|_| Error::storage())?
            .receipt(&body.issuer.identity, &request.operation_id)
            .cloned()
            .ok_or_else(|| Error::new("unavailable", "Session receipt has not been published"))?;
        if saved.seq != seq
            || saved.actor != body.issuer.identity
            || saved.epoch != body.issuer.epoch
            || saved.participant != body.issuer.participant
            || saved.record.command_type != request.action.required_scope()
            || saved.record.record_id
                != record_id(&body.tenant, &saved.actor, &request.operation_id)
        {
            return Err(Error::storage());
        }
        if !saved
            .recipients
            .iter()
            .all(|identity| actor.permits_recipient(identity))
        {
            return Ok(None);
        }
        let session = match &saved.decision_session {
            Some(snapshot) => snapshot.as_ref().clone(),
            None => control(&saved.record)?.session,
        };
        if session.id != request.session_id
            || session.conversation_id != request.conversation_id
            || session.topology_revision != body.revision
        {
            return Err(Error::storage());
        }
        let original = (saved.actor == actor.identity_id
            && saved.participant == participant
            && saved.epoch == epoch
            && saved.permits(actor))
        .then(|| saved.record.operation_id.clone());
        Ok(Some((session, original)))
    }
}
