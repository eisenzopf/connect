//! A person whose call moved to a telephone, as the one who asks for a private
//! consultation, the one who waits during it, or somebody else on the call. The
//! Store has no row for such a line. It asks the live Session for the line
//! itself, each time, and proves the account behind it, its endpoint and its
//! member afresh. Nothing about it is kept here.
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
/// asks to wait, or the one it comes from. Nobody but the line's own person
/// can ask from it. No other command finds it here.
pub(crate) fn find(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    request: &TransitionRequest,
    id: &str,
) -> Result<Option<WaitingTelephone>> {
    let asks = request.connection_id.as_deref() == Some(id);
    if !matches!(request.intent, TransitionIntent::Consult { .. })
        || !asks && request.intent.retained() != id
    {
        return Ok(None);
    }
    let found = live(
        store,
        &authority::tenant(c, actor)?,
        actor,
        &request.conversation_id,
        &request.session_id,
        id,
    )?;
    if asks
        && found
            .as_ref()
            .is_some_and(|line| line.facts().identity_id != actor.identity_id)
    {
        return Err(Error::forbidden());
    }
    Ok(found)
}

/// The caller has established that `id` is the connection that waits or asks.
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
    line.consults_for(store, tenant, &actor.identity_id)?;
    Ok(Some(WaitingTelephone(line)))
}

fn sessions(c: &Connection) -> Result<Option<Arc<dyn crate::ConsultationOwner>>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(owner.consultation_owner.get().cloned())
}

/// The line that the live Session has under this name now. This says only
/// that it is there. Its rights are read where they are needed.
pub(crate) fn on_call(
    c: &Connection,
    session: &str,
    id: &str,
) -> Result<Option<Arc<InstalledTelephoneOrigin>>> {
    let Some(sessions) = sessions(c)? else {
        return Ok(None);
    };
    let line = sessions.moved_telephone(session, id)?;
    if line
        .as_ref()
        .is_some_and(|line| line.facts().connection_id != id || line.facts().session_id != session)
    {
        return Err(Error::forbidden());
    }
    Ok(line)
}

/// The physical calls of every line on this Session. A selection that leaves
/// one of them out would leave that telephone in the sound unseen.
pub(crate) fn roster(
    c: &Connection,
    conversation: &str,
    session: &str,
) -> Result<std::collections::BTreeSet<String>> {
    let Some(sessions) = sessions(c)? else {
        return Ok(Default::default());
    };
    let mut calls = std::collections::BTreeSet::new();
    for line in sessions.moved_telephones(session)? {
        let f = line.facts();
        if f.session_id != session
            || f.conversation_id != conversation
            || !calls.insert(f.runtime_connection_id.clone())
        {
            return Err(Error::forbidden());
        }
    }
    Ok(calls)
}
