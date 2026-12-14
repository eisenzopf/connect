//! Private cold outcomes hold only scalar command data and numeric references.
//! Public member names, epochs and target correlations have one normalized owner.
use crate::{
    membership::SessionRoster,
    session_invitations::{Action, Offer, Original, Reason, Record, Request},
    session_invitees::{lookup, Slots},
    Command, Error, OperationRecord, Reads, Result, Status, MAX_MEMBERS,
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Details {
    Issue(Offer),
    Decision(Reason),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Receipt {
    version: u8,
    revision: u64,
    ended: bool,
    members: Vec<(i64, i64)>,
    details: Details,
}

impl Receipt {
    fn decode(raw: &[u8]) -> Result<Self> {
        let receipt: Self = serde_json::from_slice(raw).map_err(|_| Error::Storage)?;
        if receipt.version != 1
            || receipt.members.is_empty()
            || receipt.members.len() > MAX_MEMBERS
            || !receipt.members.windows(2).all(|pair| pair[0].0 < pair[1].0)
        {
            return Err(Error::Storage);
        }
        Ok(receipt)
    }

    pub(crate) fn offer(raw: &[u8], revision: u64, target: (i64, i64)) -> Result<Offer> {
        let receipt = Self::decode(raw)?;
        if receipt.ended
            || receipt.revision != revision
            || receipt.members.binary_search(&target).is_err()
        {
            return Err(Error::Storage);
        }
        let Details::Issue(offer) = receipt.details else {
            return Err(Error::Storage);
        };
        offer.validate().map_err(|_| Error::Storage)?;
        Ok(offer)
    }

    pub(crate) fn decision(
        raw: &[u8],
        ended: bool,
        actor: (i64, i64),
        target: (i64, i64),
    ) -> Result<(u64, Reason)> {
        let receipt = Self::decode(raw)?;
        if receipt.ended != ended
            || receipt.members.binary_search(&actor).is_err()
            || receipt.members.binary_search(&target).is_err()
        {
            return Err(Error::Storage);
        }
        let Details::Decision(reason) = receipt.details else {
            return Err(Error::Storage);
        };
        reason.validate().map_err(|_| Error::Storage)?;
        Ok((receipt.revision, reason))
    }

    pub(crate) fn same_offer(initial: &[u8], offer: &Offer) -> Result<()> {
        let saved = Self::decode(initial)?;
        let Details::Issue(original) = saved.details else {
            return Err(Error::Storage);
        };
        if saved.revision != 0 || saved.ended {
            return Err(Error::Storage);
        }
        if original.medium != offer.medium
            || original.intent != offer.intent
            || original.capabilities != offer.capabilities
        {
            return Err(Error::Conflict("changed Session invitation offer"));
        }
        Ok(())
    }
    pub(crate) fn encode(
        request: &Request,
        revision: u64,
        ended: bool,
        slots: &Slots,
    ) -> Result<Vec<u8>> {
        let details = match &request.action {
            Action::Issue { offer, .. } => Details::Issue(offer.clone()),
            Action::Decline { reason, .. } | Action::Cancel { reason, .. } => {
                Details::Decision(reason.clone())
            }
        };
        let members = slots
            .iter()
            .map(|(key, slot)| (key.get(), slot.issue))
            .collect();
        serde_json::to_vec(&Self {
            version: 1,
            revision,
            ended,
            members,
            details,
        })
        .map_err(|_| Error::Storage)
    }

    pub(crate) fn restore(
        reads: &Reads<'_>,
        original: &Original,
        roster: &SessionRoster,
        operation: OperationRecord,
    ) -> Result<Record> {
        if operation.owner != original.actor.principal
            || operation.operation_id != original.operation_id
            || operation.digest != original.digest
            || operation.session != Some(original.session)
            || operation.journal != Some(original.conversation.get())
            || operation.source.is_some()
            || operation.status()? != Status::Succeeded
            || !matches!(
                operation.command,
                Command::SessionInvite | Command::SessionReject | Command::SessionCancel
            )
        {
            return Err(Error::Conflict("not this Session invitation operation"));
        }
        let key = operation.op.get();
        let raw = operation.outcome.as_deref().ok_or(Error::Storage)?;
        let receipt = Self::decode(raw)?;
        if receipt.ended != (roster.terminal == Some(key))
            || roster.session_revision.is_none_or(|r| r < receipt.revision)
        {
            return Err(Error::Storage);
        }
        let slots = lookup(reads, original, &receipt.members, false)?;
        if slots.len() != receipt.members.len()
            || slots
                .values()
                .any(|s| s.issue > key || s.source.revision > receipt.revision)
        {
            return Err(Error::Storage);
        }
        let actor = &original.actor;
        if slots.get(&actor.principal).map(|s| &s.member) != Some(actor)
            || slots
                .values()
                .any(|s| roster.members.get(&s.member.principal) != Some(&s.member.epoch))
        {
            return Err(Error::Forbidden("invitation audience epoch changed"));
        }
        let mut action = match (operation.command, receipt.details) {
            (Command::SessionInvite, Details::Issue(offer)) if !receipt.ended => {
                let issued: Vec<_> = slots
                    .values()
                    .filter(|s| s.issue == key && !s.creator)
                    .collect();
                let source = &issued.first().ok_or(Error::Storage)?.source;
                if source.issuer != *actor
                    || source.operation_id != operation.operation_id
                    || source.revision != receipt.revision
                    || issued.iter().any(|s| s.source != *source)
                {
                    return Err(Error::Storage);
                }
                Action::Issue {
                    invitation_id: source.invitation_id.clone(),
                    offer,
                    targets: issued.into_iter().map(|s| s.member.clone()).collect(),
                }
            }
            (Command::SessionReject, Details::Decision(reason)) => {
                let target = slots.get(&actor.principal).ok_or(Error::Storage)?;
                if target.creator || target.resolved != Some(key) {
                    return Err(Error::Storage);
                }
                Action::Decline {
                    source: target.source.clone(),
                    reason,
                }
            }
            (Command::SessionCancel, Details::Decision(reason)) if receipt.ended => {
                let mut pending = Vec::new();
                for slot in slots.values().filter(|s| !s.creator) {
                    match slot.resolved {
                        Some(op) if op == key => pending.push(slot.target()),
                        Some(op) if op < key => (),
                        _ => return Err(Error::Storage),
                    }
                }
                Action::Cancel { pending, reason }
            }
            _ => return Err(Error::Storage),
        };
        action.validate().map_err(|_| Error::Storage)?;
        Ok(Record {
            operation,
            actor: actor.clone(),
            revision: receipt.revision,
            ended: receipt.ended,
            audience: slots.into_values().map(|s| s.member).collect(),
            action,
        })
    }
}
