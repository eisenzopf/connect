//! A fresh ordinary reply belongs to one currently invited participant.
//! Cold receipts and unconverted invitation sources retain their own paths.
use super::*;
use connect_protocol::session_control::{Action, Request};

pub(crate) struct ReplyScope {
    pub(crate) targets: Vec<String>,
    pub(crate) participant: String,
    pub(crate) epoch: u64,
    pub(crate) invitation: String,
    pub(crate) view: Arc<crate::session_control::SessionProjection>,
    pub(crate) generation: Generation,
}

impl Store {
    pub(crate) fn live_invitation_reply(
        &self,
        actor: &Actor,
        request: &Request,
    ) -> Result<Option<ReplyScope>> {
        if !matches!(
            request.action,
            Action::Accept { .. } | Action::Reject { .. }
        ) {
            return Ok(None);
        }
        let Some(owner) = self.runtime_ownership.permit(&self.path)? else {
            return Ok(None);
        };
        if !owner.memberships.installed() {
            return Ok(None);
        }
        actor.require(request.action.required_scope())?;
        if actor.expires_at <= crate::now() {
            return Err(Error::forbidden());
        }
        owner
            .memberships
            .inspect(&request.session_id, |session| {
                if !session.view.is_open()
                    || session.view.session.conversation_id != request.conversation_id
                {
                    return Err(Error::forbidden());
                }
                let original = session.source.as_ref().ok_or_else(Error::forbidden)?;
                if !actor.permits_recipient(original) {
                    return Err(Error::forbidden());
                }
                let mut members = session
                    .original
                    .iter()
                    .filter(|(_, m)| m.active && m.identity == actor.identity_id);
                let (pid, member) = members.next().ok_or_else(Error::forbidden)?;
                if members.next().is_some()
                    || request.by_participant.as_ref().is_some_and(|by| by != pid)
                {
                    return Err(Error::forbidden());
                }
                let Some(pending) = &member.pending else {
                    return Ok(None);
                };
                let issuer = session
                    .original
                    .get(&pending.issuer_participant)
                    .ok_or_else(Error::forbidden)?;
                if !issuer.active
                    || issuer.identity != pending.issuer
                    || issuer.epoch != pending.issuer_epoch
                    || !actor.permits_recipient(&issuer.identity)
                {
                    return Err(Error::forbidden());
                }
                let mut targets = vec![
                    original.clone(),
                    issuer.identity.clone(),
                    actor.identity_id.clone(),
                ];
                targets.sort_unstable();
                targets.dedup();
                Ok(Some(ReplyScope {
                    targets,
                    participant: pid.clone(),
                    epoch: member.epoch,
                    invitation: pending.source.clone(),
                    view: session.view.clone(),
                    generation: session.generation.clone(),
                }))
            })
            .map(Option::flatten)
    }
}
