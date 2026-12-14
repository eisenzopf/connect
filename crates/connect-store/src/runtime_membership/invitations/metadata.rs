//! Pending delivery and decisions share the original issuer, target and
//! offer from one committed Session turn. The signal identifies the exact
//! recipient generation. It cannot grant any authority on its own.
use super::*;
use crate::session_invitations::{
    ActiveInvitation, SessionInvitationMetadata, SessionInvitationSource,
};

impl Index {
    pub(crate) fn pending_invitation(
        &self,
        source: &SessionInvitationSource,
        signal: &Arc<Signal>,
        actor: &Actor,
    ) -> Result<ActiveInvitation> {
        let (origin, owner, projection) = self
            .inspect(&signal.session, |session| {
                let target = session
                    .original
                    .get(source.target_participant_id())
                    .ok_or_else(Error::forbidden)?;
                let pending = target.pending.as_ref().ok_or_else(Error::forbidden)?;
                let origin = pending.origin.get().ok_or_else(Error::forbidden)?;
                let owner = session.source.as_ref().ok_or_else(Error::forbidden)?;
                let issuer = session
                    .original
                    .get(&origin.offer.from_participant_id)
                    .ok_or_else(Error::forbidden)?;
                if !session.view.is_open()
                    || session.id.as_ref() != origin.offer.session_id
                    || session.view.session.conversation_id != origin.offer.conversation_id
                    || !target.active
                    || target.identity != source.target_identity_id()
                    || target.identity != actor.identity_id
                    || target.epoch != source.target_membership_epoch()
                    || !issuer.active
                    || issuer.identity != origin.actor
                    || issuer.epoch != origin.epoch
                    || !actor.permits_recipient(owner)
                    || !actor.permits_recipient(&issuer.identity)
                    || pending.source != source.invitation_id()
                    || pending
                        .resolved
                        .get()
                        .is_none_or(|held| !Arc::ptr_eq(held, signal))
                    || !signal.generation.current()
                {
                    return Err(Error::forbidden());
                }
                Ok((origin.clone(), owner.clone(), session.view.clone()))
            })?
            .ok_or_else(Error::forbidden)?;
        let offer = &origin.offer;
        Ok(ActiveInvitation {
            owner,
            projection,
            metadata: SessionInvitationMetadata {
                invitation_id: source.invitation_id().into(),
                conversation_id: offer.conversation_id.clone(),
                session_id: offer.session_id.clone(),
                from_identity_id: origin.actor.clone(),
                from_participant_id: offer.from_participant_id.clone(),
                from_membership_epoch: origin.epoch,
                target_participant_id: source.target_participant_id().into(),
                target_membership_epoch: source.target_membership_epoch(),
                medium: offer.medium.clone(),
                intent: offer.intent.clone(),
                capabilities_offer: offer.capabilities_offer.clone(),
                created_at: origin.created_at,
            },
        })
    }
}
