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
                && session.conversation == offer.conversation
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
