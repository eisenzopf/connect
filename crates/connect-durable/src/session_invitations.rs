//! R2 ordinary participant invitations. A caller supplies an authenticated
//! membership turn. Gateway references and physical delivery are outside this
//! interface. The binding must check the recipient ceiling again at delivery.
pub use crate::session_target::{Decision, TargetKey, TargetRecord};
use crate::{
    check,
    session_invitees::{Slot, Slots},
    Command, ConversationKey, Error, OperationRecord, PrincipalKey, Result, SessionKey,
    MAX_MEMBERS,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub principal: PrincipalKey,
    pub participant: String,
    pub epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Origin {
    pub invitation_id: String,
    pub issuer: Member,
    pub operation_id: Vec<u8>,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub member: Member,
    pub source: Origin,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    pub medium: String,
    pub intent: String,
    pub capabilities: serde_json::Value,
    /// Original issue time in Unix seconds.
    pub created_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reason {
    pub code: u16,
    pub text: String,
    /// Decision time in Unix seconds.
    pub at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    Issue {
        invitation_id: String,
        offer: Offer,
        targets: Vec<Member>,
    },
    Decline {
        source: Origin,
        reason: Reason,
    },
    Cancel {
        pending: Vec<Target>,
        reason: Reason,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Original {
    pub conversation: ConversationKey,
    pub session: SessionKey,
    pub actor: Member,
    pub operation_id: Vec<u8>,
    /// Digest of the client request, retained verbatim for same-ID checks.
    pub digest: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub original: Original,
    pub conversation_revision: u64,
    /// None only for the initial issuance, whose resulting revision is zero.
    pub base_revision: Option<u64>,
    /// Journal ceiling, including a prior decline while its epoch remains current.
    /// Only the exact pending targets receive cancellation notifications.
    pub audience: Vec<Member>,
    pub action: Action,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub operation: OperationRecord,
    /// The directory revision the original command used, never the current value.
    pub conversation_revision: u64,
    pub actor: Member,
    pub audience: Vec<Member>,
    pub revision: u64,
    pub ended: bool,
    pub action: Action,
}

impl Offer {
    pub(crate) fn validate(&self) -> Result<()> {
        check::id(&self.intent, "invitation intent")?;
        if !matches!(
            self.medium.as_str(),
            "voice" | "video" | "voice+video" | "screen-share" | "text-chat" | "mixed"
        ) || self.intent.len() > 128
            || self.created_at <= 0
            || !self.capabilities.is_object()
            || serde_json::to_vec(&self.capabilities)
                .map_err(|_| Error::Invalid("capabilities"))?
                .len()
                > 16384
        {
            return Err(Error::Invalid("invitation offer"));
        }
        Ok(())
    }
}

impl Reason {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.at <= 0 || self.text.len() > 256 || self.text.chars().any(char::is_control) {
            return Err(Error::Invalid("invitation decision"));
        }
        Ok(())
    }
}

impl Action {
    pub(crate) fn command(&self) -> Command {
        match self {
            Self::Issue { .. } => Command::SessionInvite,
            Self::Decline { .. } => Command::SessionReject,
            Self::Cancel { .. } => Command::SessionCancel,
        }
    }
    pub(crate) fn validate(&mut self) -> Result<()> {
        match self {
            Self::Issue {
                invitation_id,
                offer,
                targets,
            } => {
                check::id(invitation_id, "invitation ID")?;
                offer.validate()?;
                if targets.is_empty() || targets.len() >= MAX_MEMBERS {
                    return Err(Error::Invalid("invitation offer"));
                }
                targets.sort_unstable();
            }
            Self::Decline { reason, .. } | Self::Cancel { reason, .. } => {
                reason.validate()?;
                if let Self::Cancel { pending, .. } = self {
                    if pending.is_empty() || pending.len() > MAX_MEMBERS {
                        return Err(Error::Invalid("pending invitation count"));
                    }
                    pending.sort_unstable_by(|a, b| a.member.cmp(&b.member));
                }
            }
        }
        Ok(())
    }
}

impl Request {
    pub(crate) fn validate_targets(
        &self,
        slots: &mut Slots,
        op: i64,
        revision: u64,
    ) -> Result<bool> {
        let actor = &self.original.actor;
        if revision > 0 && slots.get(&actor.principal).map(|s| &s.member) != Some(actor) {
            return Err(Error::Forbidden("not an original Session participant"));
        }
        match &self.action {
            Action::Issue {
                invitation_id,
                targets,
                ..
            } => {
                if targets
                    .iter()
                    .any(|member| member.principal == actor.principal)
                {
                    return Err(Error::Invalid("issuer cannot invite itself"));
                }
                let source = Origin {
                    issuer: actor.clone(),
                    operation_id: self.original.operation_id.clone(),
                    revision,
                    invitation_id: invitation_id.clone(),
                };
                let creator = (revision == 0).then_some(actor);
                for member in creator.into_iter().chain(targets) {
                    check::id(&member.participant, "invitation participant")?;
                    if member.epoch == 0 || member.epoch > 9_007_199_254_740_991 {
                        return Err(Error::Invalid("invitation epoch"));
                    }
                    if let Some(previous) = slots.get(&member.principal) {
                        if previous.creator || previous.pending() || previous.member != *member {
                            return Err(Error::Conflict(
                                "already invited or different participant",
                            ));
                        }
                    }
                    slots.insert(
                        member.principal,
                        Slot {
                            member: member.clone(),
                            source: source.clone(),
                            issue: op,
                            creator: member == actor,
                            resolved: None,
                        },
                    );
                }
                Ok(false)
            }
            Action::Decline { source, .. } => {
                if !slots
                    .get(&actor.principal)
                    .is_some_and(|s| s.pending() && s.source == *source)
                {
                    return Err(Error::Conflict("not the current invitation"));
                }
                Ok(slots.values().filter(|s| s.pending()).count() == 1)
            }
            Action::Cancel { pending, .. } => {
                if !slots
                    .values()
                    .filter(|s| s.pending())
                    .map(|slot| (&slot.member, &slot.source))
                    .eq(pending
                        .iter()
                        .map(|target| (&target.member, &target.source)))
                {
                    return Err(Error::Conflict("pending invitation set changed"));
                }
                Ok(true)
            }
        }
    }
}
