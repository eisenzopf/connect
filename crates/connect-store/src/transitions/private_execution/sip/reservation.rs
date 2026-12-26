//! Exact private SIP reservation from the issued link and its optional
//! child. Metadata survives discard, but can never renew a retired slot.
use super::*;

pub(crate) struct Issued {
    pub record: String,
    pub digest: String,
    pub session: String,
    pub runtime: String,
    pub leg: links::Candidate,
    pub linked: bool,
    pub discarded: bool,
    preparing: bool,
    observed: bool,
}

impl Issued {
    pub(crate) fn usable(&self, admitted: bool) -> bool {
        self.preparing || (admitted && self.observed)
    }
}

pub(crate) enum Slot {
    Imported,
    Vacant,
    Native,
    Issued(Box<Issued>),
}

/// A signed parent without a link is a real miss. Never search another
/// original, or allow a native reservation to become a telephone leg.
pub(crate) fn slot(c: &Connection, record: &str) -> Result<Slot> {
    let Some(parent) = native_control::parent(c, record)? else {
        return Ok(Slot::Imported);
    };
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let state = index.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    if !owner.current() || parent.progress.command != "session.consult" {
        return Err(Error::forbidden());
    }
    let Some((origin, runtime, leg)) = state.links.binding(record) else {
        return Ok(Slot::Vacant);
    };
    // Link verification on issue and restore binds both private members
    // (identity, Participant, epoch), including the target, to the parent.
    if *origin != control::origin(&parent)
        || origin.id != record
        || runtime != parent.admission.runtime
        || parent.admission.connection.as_ref() != Some(&leg.primary)
    {
        return Err(Error::forbidden());
    }
    if leg.sip_policy.is_none() {
        return Ok(Slot::Native);
    }
    let child = state.sip.children.get(record);
    if leg.offer.is_some()
        || leg.tenant.as_ref() != Some(&parent.admission.tenant)
        || state
            .links
            .phones
            .session_by_connection
            .get(&leg.connection)
            .and_then(Option::as_ref)
            != Some(&origin.session)
        || state
            .links
            .phones
            .by_session
            .get(&origin.session)
            .and_then(|m| m.get(&leg.connection))
            .map(String::as_str)
            != Some(record)
        || state
            .sip
            .public_slots
            .session_by_connection
            .contains_key(&leg.connection)
        || child.is_some_and(|p| {
            p.start.public.is_some()
                || p.start.source.parent.record_id() != record
                || p.start.source.session_id != origin.session
                || p.name != leg.connection
                || p.runtime != runtime
        })
    {
        return Err(Error::forbidden());
    }
    let discarded = state.sip.discarded.contains(record);
    let available = !discarded && child.is_none_or(|p| !p.gone());
    Ok(Slot::Issued(Box::new(Issued {
        record: origin.id.clone(),
        digest: origin.hash.clone(),
        session: origin.session.clone(),
        runtime: runtime.to_owned(),
        leg: leg.clone(),
        linked: child.is_some(),
        discarded,
        preparing: available
            && child.is_none_or(|p| p.ready.is_none() && p.state != OperationState::Unknown),
        observed: available && child.is_some_and(|p| p.ready.is_some() && p.connected.is_some()),
    })))
}

pub(crate) fn by_connection(c: &Connection, connection: &str) -> Result<Option<Box<Issued>>> {
    if crate::operations::application::history::installed(c)?
        .is_none_or(|names| names.prior_connection(connection))
    {
        return Ok(None);
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let record = {
        let state = index.0.read().map_err(err)?;
        let (origin, _) = state
            .links
            .issued_candidate(connection)
            .ok_or_else(Error::forbidden)?;
        origin.id.clone()
    };
    match slot(c, &record)? {
        Slot::Issued(value) if value.leg.connection == connection => Ok(Some(value)),
        _ => Err(Error::forbidden()),
    }
}

/// The reservation itself occupies capacity before the first call. Its
/// child does not consume another slot. Unknown still occupies the slot.
pub(crate) fn occupied(c: &Connection) -> Result<usize> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let state = index.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    state
        .links
        .phones
        .session_by_connection
        .len()
        .checked_add(state.sip.public_slots.session_by_connection.len())
        .and_then(|n| n.checked_sub(state.sip.discarded.len()))
        .and_then(|n| n.checked_sub(state.sip.retired))
        .ok_or_else(Error::storage)
}

pub(crate) fn unclaimed(c: &Connection, record: &str) -> Result<bool> {
    super::unclaimed(c, record)?.ok_or_else(Error::forbidden)
}

/// A retired or released telephone returns capacity, never its issued public name.
pub(crate) fn name_taken(owner: &InstallationOwnership, id: &str) -> Result<bool> {
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let state = index.0.read().map_err(err)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(state.links.phones.session_by_connection.contains_key(id)
        || state
            .sip
            .public_slots
            .session_by_connection
            .contains_key(id))
}
