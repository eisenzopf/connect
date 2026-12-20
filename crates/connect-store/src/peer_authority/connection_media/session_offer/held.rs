//! One live public connection as the Session owner holds it. Commands that
//! select a connection by name read it here; the database has no row for it.
use super::*;

pub(crate) struct HeldConnection(Arc<NativeMediaOrigin>);

impl HeldConnection {
    pub(crate) fn origin(&self) -> &NativeMediaOrigin {
        &self.0
    }
    fn active(&self) -> Result<&Arc<Active>> {
        self.0.session_active().ok_or_else(Error::forbidden)
    }
    pub(crate) fn identity(&self) -> Result<&str> {
        Ok(&self.active()?.actor.identity_id)
    }
    pub(crate) fn endpoint(&self) -> &str {
        &self.0.endpoint_id
    }
}

/// `None` means that the owner does not hold this connection, so it may still
/// be one the Store issued itself. Anything held that is not published, is no
/// longer live, or belongs to another runtime refuses.
pub(crate) fn held_connection(
    c: &Connection,
    session: &str,
    id: &str,
) -> Result<Option<HeldConnection>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    let Some(origin) = owner.session_offers.lookup(session, id)? else {
        return Ok(None);
    };
    check_original_runtime(&origin, &owner)?;
    let active = origin.session_active().ok_or_else(Error::forbidden)?;
    if !origin.credential_matches() || !active.data_ready() {
        return Err(Error::forbidden());
    }
    Ok(Some(HeldConnection(origin)))
}
