//! R2 ordinary participant invitations. A caller supplies an authenticated
//! membership turn. Gateway references and physical delivery are outside this
//! interface. The binding must check the recipient ceiling again at delivery.
pub use crate::session_target::{Decision, TargetKey, TargetRecord};
use crate::{
    check,
    session_invitees::{Slot, Slots},
    session_journal::{expiry_key, Fact, Phase, SUBJECT_INVITATION},
    Command, ConversationKey, Error, OpKey, OperationRecord, PrincipalKey, Result, SessionKey,
    MAX_MEMBERS,
};
use connect_orchestration::{
    typed::{
        connection_selection::{self as session, SessionEngagement as Engagement},
        invitation::{self, Decision as Proposal},
        participant_appearance::{self as appearance, Event, ParticipantAppearance as Appearance},
        Refusal,
    },
    Effect,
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
                // The generated reservation step distinguishes an initial
                // solo intent from an empty additional invitation.
                if targets.len() >= MAX_MEMBERS {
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
    pub(crate) fn validate_targets(&self, slots: &mut Slots, op: i64, revision: u64) -> Result<()> {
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
                Ok(())
            }
            Action::Decline { .. } | Action::Cancel { .. } => Ok(()),
        }
    }

    // The writer supplies the signed fact staged in this transaction.
    // Recovery first reconstructs and verifies that same fact byte for byte.
    pub(crate) fn apply_decision(
        &self,
        slots: &mut Slots,
        engagement: Engagement,
        current_actor: bool,
        fact: &Fact,
        decisions: &mut Vec<(OpKey, PrincipalKey)>,
    ) -> Result<Engagement> {
        let o = &self.original;
        let correlated = fact.tenant_k == o.actor.principal.tenant().get()
            && fact.conversation_k == Some(o.conversation.get())
            && fact.session_k == Some(o.session.get())
            && fact.actor_k == o.actor.principal.get()
            && fact.revision
                == self
                    .base_revision
                    .and_then(|r| r.checked_add(1))
                    .map(|r| r as i64);
        let applied = fact.subject_kind == SUBJECT_INVITATION
            && fact.subject_k > 0
            && fact.phase
                == (Phase::Immediate {
                    mutation_id: expiry_key(&o.operation_id)?,
                    digest: o.digest,
                });
        let mut resolve =
            |slot: &mut Slot, target: &Member, source: &Origin, event| -> Result<()> {
                if !slot.pending() {
                    return Err(Error::Conflict("not the current invitation"));
                }
                let inputs = appearance::GuardValues {
                    fact_current_authority: current_actor,
                    event_invite_matches_fact_invite: slot.member == *target
                        && slot.source == *source,
                    event_custody_matches_fact_custody: correlated,
                    event_applied_witness: applied,
                    ..Default::default()
                };
                let decision = invitation::propose(Appearance::Invited, event, &inputs)
                    .map_err(|_| Error::Conflict("not the current invitation"))?;
                let (committed, expected) = match decision {
                    Proposal::Reject => (Event::InviteRejectCommitted, Appearance::Rejected),
                    Proposal::Cancel => (Event::InviteCancelCommitted, Appearance::Cancelled),
                    Proposal::Accept => return Err(Error::Storage),
                };
                let (next, row) = appearance::step(
                    appearance::State {
                        participant_appearance: Appearance::Invited,
                    },
                    committed,
                    &inputs,
                )
                .map_err(|_| Error::Storage)?;
                if next.participant_appearance != expected || !row.effects.is_empty() {
                    return Err(Error::Storage);
                }
                decisions.push((OpKey(slot.issue), slot.member.principal));
                slot.resolved = Some(fact.subject_k);
                Ok(())
            };
        let event = match &self.action {
            Action::Decline { source, .. } => {
                let slot = slots
                    .get_mut(&o.actor.principal)
                    .ok_or(Error::Conflict("not the current invitation"))?;
                resolve(slot, &o.actor, source, Event::SessionReject)?;
                session::Event::SessionAllRejected
            }
            Action::Cancel { pending, .. } => {
                let mut targets = pending.iter();
                for slot in slots.values_mut().filter(|s| s.pending()) {
                    let target = targets
                        .next()
                        .ok_or(Error::Conflict("pending invitation set changed"))?;
                    resolve(slot, &target.member, &target.source, Event::SessionCancel)?;
                }
                if targets.next().is_some() {
                    return Err(Error::Conflict("pending invitation set changed"));
                }
                session::Event::SessionCancelCommitted
            }
            Action::Issue { .. } => return Err(Error::Storage),
        };
        let inputs = session::GuardValues {
            event_custody_matches_fact_custody: correlated,
            event_applied_witness: applied,
            fact_no_eligible_or_pending: !slots.values().any(Slot::pending),
            ..Default::default()
        };
        let state = session::State {
            session_engagement: engagement,
            ..Default::default()
        };
        match session::step(state, event, &inputs) {
            Ok((next, row))
                if next.session_engagement == Engagement::Ending
                    && row.effects
                        == [Effect::AuthorityFenceSession, Effect::ExecutorJoinSession] =>
            {
                Ok(next.session_engagement)
            }
            // A rejection resolves its own target even when no Session
            // ending row applies. Cancellation requires the ending row.
            Err(Refusal::OutOfState | Refusal::GuardRejected("remainingSessionEmpty"))
                if event == session::Event::SessionAllRejected =>
            {
                Ok(engagement)
            }
            Err(Refusal::OutOfState) => Err(Error::Conflict("Session invitation state")),
            _ => Err(Error::Storage),
        }
    }
}
