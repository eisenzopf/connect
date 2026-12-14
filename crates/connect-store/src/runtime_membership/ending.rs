//! Admission of a fresh Session end. The original source, affected
//! recipients and issuer belong to the same installed Session generation.
//! Terminal receipt replay uses its original audience, never this live set.
use super::*;
use connect_protocol::{
    membership::MemberView,
    session_control::{Action, Request},
};

pub(crate) struct EndScope {
    pub(crate) generation: Generation,
    pub(crate) enrolled: bool,
    pub(crate) reconnecting: bool,
    pub(crate) issuer: MemberView,
    pub(crate) targets: Vec<String>,
    pub(crate) view: Arc<crate::session_control::SessionProjection>,
}

impl Store {
    /// An offline Store, an unopened owner and an already terminal Session
    /// have no live scope. A denial or a suspended generation never falls
    /// back to the database as an alternate source of authority.
    pub(crate) fn live_session_end(
        &self,
        actor: &Actor,
        request: &Request,
    ) -> Result<Option<EndScope>> {
        if !matches!(request.action, Action::End { .. }) {
            return Ok(None);
        }
        let Some(owner) = self.runtime_ownership.permit(&self.path)? else {
            return Ok(None);
        };
        if !owner.memberships.installed() {
            return Ok(None);
        }
        owner.memberships.session_end(actor, request)
    }
}

impl Index {
    pub(crate) fn session_end(&self, actor: &Actor, request: &Request) -> Result<Option<EndScope>> {
        actor.require("session.end")?;
        if actor.expires_at <= crate::now() || !matches!(request.action, Action::End { .. }) {
            return Err(Error::forbidden());
        }
        self.inspect(&request.session_id, |session| {
            if !session.view.is_open()
                || session.view.session.conversation_id != request.conversation_id
            {
                return Err(Error::forbidden());
            }
            let source = session.source.as_deref().ok_or_else(Error::forbidden)?;
            let mut targets = BTreeSet::from([source.to_owned(), actor.identity_id.clone()]);
            let mut issuer = None;
            for (id, member) in session.original.iter().filter(|(_, m)| m.active) {
                // Pending and joining appearances are affected even before
                // they have an endpoint or an ordinary invitation source.
                if member.affected_by_end {
                    targets.insert(member.identity.clone());
                }
                if member.identity != actor.identity_id {
                    continue;
                }
                if issuer.is_some()
                    || member.epoch == 0
                    || request.by_participant.as_ref().is_some_and(|by| by != id)
                    || (member.present_role.is_none()
                        && source != actor.identity_id
                        && !actor.permits("session.manage")
                        && !actor.permits("admin"))
                {
                    return Err(Error::forbidden());
                }
                issuer = Some(MemberView {
                    participant_id: id.clone(),
                    conversation_id: request.conversation_id.clone(),
                    identity_id: member.identity.clone(),
                    membership_epoch: member.epoch,
                    active: true,
                    removal_reason: None,
                    role: member.role.clone(),
                    kind: member.kind.clone(),
                });
            }
            if targets.iter().any(|id| !actor.permits_recipient(id)) {
                return Err(Error::forbidden());
            }
            Ok(EndScope {
                generation: session.generation.clone(),
                enrolled: session.original.values().any(|m| m.enrolled != 0),
                reconnecting: session.reconnect_deadline.is_some(),
                issuer: issuer.ok_or_else(Error::forbidden)?,
                targets: targets.into_iter().collect(),
                view: session.view.clone(),
            })
        })
    }
}
