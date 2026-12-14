//! The current Session generation and the frozen offer audience serve
//! different purposes. A later join cannot extend either party's rights.
use super::*;

impl Index {
    pub(crate) fn offer(
        &self,
        actor: &Actor,
        offer: &crate::RuntimeOffer,
        subjects: &[String],
    ) -> Result<Generation> {
        self.resolve(&offer.session, |session| {
            actor.identity_id == offer.owner
                && session.view.session.conversation_id == offer.conversation
                && session.tenant == offer.tenant
                && session
                    .source
                    .as_deref()
                    .is_some_and(|id| actor.permits_recipient(id))
                && session
                    .original
                    .get(&offer.participant)
                    .is_some_and(|member| {
                        member.active
                            && member.identity == offer.owner
                            && member.epoch == offer.epoch
                    })
                && subjects
                    .iter()
                    .all(|id| session.identities.contains(id) && actor.permits_recipient(id))
        })?
        .ok_or_else(Error::forbidden)
    }
}

use connect_protocol::{connection_control::OfferIntent, membership::MemberView};

pub(crate) struct NativeMember {
    pub session: crate::PeerSessionProjection,
    pub presence_role: String,
    pub accepted: Arc<serde_json::Value>,
    pub subjects: Vec<String>,
    pub generation: Generation,
    pub reconnect_deadline: Option<i64>,
}

impl Index {
    /// Freeze the current, active original recipients for a new public offer.
    /// History lookup above deliberately retains the original, wider set.
    pub(crate) fn prepare_offer(
        &self,
        actor: &Actor,
        tenant: &str,
        intent: &OfferIntent,
        participant: &str,
        epoch: u64,
    ) -> Result<NativeMember> {
        actor.require("connection.offer")?;
        self.inspect(&intent.session_id, |session| {
            let member = session
                .original
                .get(participant)
                .ok_or_else(Error::forbidden)?;
            if session.tenant != tenant
                || session.view.session.conversation_id != intent.conversation_id
                || !session
                    .source
                    .as_deref()
                    .is_some_and(|id| actor.permits_recipient(id))
                || !member.active
                || member.epoch != epoch
                || member.identity != actor.identity_id
                || intent
                    .by_participant
                    .as_deref()
                    .is_some_and(|id| id != participant)
            {
                return Err(Error::forbidden());
            }
            let presence_role = member.present_role.clone().ok_or_else(Error::forbidden)?;
            let accepted = member.accepted.clone().ok_or_else(Error::forbidden)?;
            let view = session.view.as_ref().clone().open()?;
            if !matches!(view.session.state.as_str(), "accepted" | "ready" | "active") {
                return Err(Error::new(
                    "not-ready",
                    "Session has not accepted its media intent",
                ));
            }
            let mut subjects: Vec<_> = session
                .original
                .values()
                .filter(|m| m.active)
                .map(|m| m.identity.clone())
                .collect();
            subjects.sort_unstable();
            subjects.dedup();
            if subjects.is_empty() || subjects.len() > 256 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Session audience exceeds Connection bound",
                ));
            }
            if !subjects.iter().all(|id| actor.permits_recipient(id)) {
                return Err(Error::forbidden());
            }
            let actor = MemberView {
                participant_id: participant.into(),
                conversation_id: intent.conversation_id.clone(),
                identity_id: member.identity.clone(),
                kind: member.kind.clone(),
                role: member.role.clone(),
                membership_epoch: epoch,
                active: true,
                removal_reason: None,
            };
            Ok(NativeMember {
                session: crate::PeerSessionProjection {
                    session: view.session,
                    conversation_k: view.conversation_k,
                    initiator_identity: view.initiator_identity,
                    actor,
                    conversation_revision: view.conversation_revision,
                    present: true,
                },
                presence_role,
                accepted,
                subjects,
                generation: session.generation.clone(),
                reconnect_deadline: session.reconnect_deadline,
            })
        })?
        .ok_or_else(Error::forbidden)
    }
}
