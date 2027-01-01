//! A person whose call moved to a telephone, as the one who waits during a
//! private consultation. The Store has no row for such a line. It asks the
//! live Session for the line itself, each time, and proves the account behind
//! it, its endpoint and its member afresh. Nothing about it is kept here.
use super::*;
use crate::InstalledTelephoneOrigin;
use std::sync::Arc;

pub(crate) struct WaitingTelephone(Arc<InstalledTelephoneOrigin>);

impl WaitingTelephone {
    pub(crate) fn facts(&self) -> &crate::InstalledTelephone {
        self.0.facts()
    }
    pub(crate) fn endpoint(&self) -> &str {
        &self.0.move_endpoint().id
    }
    pub(crate) fn route_scope(&self) -> Result<crate::AuthorityScope> {
        crate::AuthorityScope::identity(
            &self.0.move_endpoint().route_owner,
            crate::AuthorityMode::Read,
        )
    }
}

/// `None` unless this request is a consultation and `id` is the connection it
/// asks to wait. A telephone that was moved to is never one of the two people
/// who talk in private, and no other command finds it here.
pub(crate) fn find(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    request: &TransitionRequest,
    id: &str,
) -> Result<Option<WaitingTelephone>> {
    if !matches!(request.intent, TransitionIntent::Consult { .. })
        || request.intent.retained() != id
    {
        return Ok(None);
    }
    live(
        store,
        &authority::tenant(c, actor)?,
        actor,
        &request.conversation_id,
        &request.session_id,
        id,
    )
}

/// The caller has established that `id` is the connection that waits.
pub(crate) fn live(
    store: &Store,
    tenant: &str,
    actor: &Actor,
    conversation: &str,
    session: &str,
    id: &str,
) -> Result<Option<WaitingTelephone>> {
    let owner = store.require_runtime_owner()?;
    let Some(sessions) = owner.consultation_owner.get() else {
        return Ok(None);
    };
    let Some(line) = sessions.moved_telephone(session, id)? else {
        return Ok(None);
    };
    let f = line.facts();
    if f.connection_id != id || f.session_id != session || f.conversation_id != conversation {
        return Err(Error::forbidden());
    }
    line.waits_for(store, tenant, &actor.identity_id)?;
    Ok(Some(WaitingTelephone(line)))
}
