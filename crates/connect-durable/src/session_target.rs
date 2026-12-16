//! Addressed invitation lookup through the live directory. A participant
//! can only receive its own target and decision.
use crate::{
    check,
    session_invitations::{Action, Member, Offer, Origin, Reason},
    Command, ConversationKey, Error, Reads, Result, SessionKey,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetKey {
    pub conversation: ConversationKey,
    pub session: SessionKey,
    pub invitation_id: String,
    pub member: Member,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetRecord {
    pub target: TargetKey,
    pub source: Origin,
    pub offer: Offer,
    /// None is the current pending invitation. Resolved records never
    /// authorize a fresh acceptance or withdrawal.
    pub decision: Option<Decision>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decision {
    pub command: Command,
    pub operation_id: Vec<u8>,
    pub actor: Member,
    pub revision: u64,
    pub reason: Reason,
}

impl Reads<'_> {
    /// One indexed read under the exact, current target and issuer epochs.
    /// The service must still check its recipient credential and action
    /// ceiling, and keep issuer/decision operation IDs private.
    pub fn session_invitation_target(&self, key: &TargetKey) -> Result<Option<TargetRecord>> {
        check::id(&key.invitation_id, "invitation ID")?;
        check::id(&key.member.participant, "target participant")?;
        if key.member.epoch == 0 || key.member.epoch > 9_007_199_254_740_991 {
            return Err(Error::Invalid("target epoch"));
        }
        let ledger = self.moves.ok_or(Error::Storage)?;
        let book = &ledger.invitations;
        let Some(&issue) = book.issued.get(&key.invitation_id) else {
            return Ok(None);
        };
        let original = book.records.get(&issue).ok_or(Error::Storage)?;
        let Action::Issue { offer, targets, .. } = &original.action else {
            return Err(Error::Storage);
        };
        if original.operation.session != Some(key.session)
            || original.operation.journal != Some(key.conversation.get())
            || !targets.contains(&key.member)
            || [&original.actor, &key.member].iter().any(|m| {
                !ledger
                    .directory
                    .active(key.conversation, key.session, m.principal, m.epoch)
            })
        {
            return Ok(None);
        }
        let source = Origin {
            invitation_id: key.invitation_id.clone(),
            issuer: original.actor.clone(),
            operation_id: original.operation.operation_id.clone(),
            revision: original.revision,
        };
        let decision = book
            .decisions
            .get(&(issue, key.member.principal))
            .map(|op| {
                let record = book.records.get(op).ok_or(Error::Storage)?;
                let reason = match &record.action {
                    Action::Decline { reason, .. } | Action::Cancel { reason, .. } => {
                        reason.clone()
                    }
                    _ => return Err(Error::Storage),
                };
                Ok(Decision {
                    command: record.operation.command,
                    operation_id: record.operation.operation_id.clone(),
                    actor: record.actor.clone(),
                    revision: record.revision,
                    reason,
                })
            })
            .transpose()?;
        Ok(Some(TargetRecord {
            target: key.clone(),
            source,
            offer: offer.clone(),
            decision,
        }))
    }
}
