//! The old and new origins can be selected together only under reciprocal,
//! epoch-exact visibility. A replacement is never a new offer event and has
//! no generation-one offer worker that a control may implicitly borrow.
use super::*;
use crate::peer_authority::connection_projection::ControlAudience;
use connect_protocol::membership::MemberView;

#[derive(Clone)]
pub(super) enum Audience {
    Offer(Arc<crate::OfferAudience>),
    Successor {
        conversation: String,
        keys: (i64, i64),
        subjects: Arc<[String]>,
        epochs: Arc<[(String, u64)]>,
    },
}
impl Audience {
    pub(super) fn offer(&self) -> Option<&crate::OfferAudience> {
        match self {
            Self::Offer(a) => Some(a),
            Self::Successor { .. } => None,
        }
    }

    pub(super) fn addressed_to(&self, member: &MemberView) -> bool {
        match self {
            Self::Offer(a) => a.addressed_to(member),
            Self::Successor {
                conversation,
                subjects,
                epochs,
                ..
            } => {
                member.active
                    && member.conversation_id == *conversation
                    && subjects
                        .binary_search(&member.identity_id)
                        .ok()
                        .and_then(|i| epochs.get(i))
                        .is_some_and(|(id, epoch)| {
                            id == &member.participant_id && *epoch == member.membership_epoch
                        })
            }
        }
    }
}

impl Active {
    pub(super) fn control_audience(&self) -> Result<ControlAudience<'_>> {
        match &self.audience {
            Audience::Offer(offer) => offer.control_audience(),
            Audience::Successor {
                keys,
                subjects,
                epochs,
                ..
            } => Ok(ControlAudience {
                owner: &self.actor.identity_id,
                keys: *keys,
                recipients: subjects,
                epochs,
            }),
        }
    }
}
