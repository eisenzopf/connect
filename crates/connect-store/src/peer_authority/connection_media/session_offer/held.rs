//! One live public connection as the Session owner holds it. Commands that
//! select a connection by name read it here; the database has no row for it.
use super::*;
use std::collections::BTreeSet;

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
    pub(crate) fn credential(&self) -> Result<&str> {
        Ok(&self.active()?.actor.credential_id)
    }
    /// The physical connection a plan captured, under the same key. Only an
    /// applied rotation, which raises the epoch, may have moved its credential.
    pub(crate) fn is_incarnation(
        &self,
        conversation: &str,
        runtime_connection: &str,
        (participant, epoch): (&str, u64),
        generation: u64,
        (endpoint, device, key): (&str, &str, &str),
        credential: &str,
    ) -> bool {
        let now = &self.0;
        now.conversation_id() == conversation
            && now.runtime_connection_id() == runtime_connection
            && now.participant_id() == participant
            && now.membership_epoch() == epoch
            && now.generation() == generation
            && now.endpoint_id == endpoint
            && now.binding.device.id == device
            && now.binding.key_id == key
            && (now.credential_epoch() > 0
                || now.binding.credentials.last().map(String::as_str) == Some(credential))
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

/// Who uses a connection of this Session, whichever of the two keeps it.
pub(crate) fn connection_participant(c: &Connection, session: &str, id: &str) -> Result<String> {
    if let Some(live) = held_connection(c, session, id)? {
        return Ok(live.origin().participant_id().to_owned());
    }
    crate::authority_facts::row(
        c,
        "SELECT participant_id FROM current_native_connections WHERE id=?1 AND session_id=?2",
        params![id, session],
        |r| r.get(0),
    )?
    .ok_or_else(Error::forbidden)
}

/// The receiver revision the engine last confirmed for this connection.
pub(in crate::peer_authority::connection_media) fn receiver_revision(
    c: &Connection,
    origin: &NativeMediaOrigin,
) -> Result<u64> {
    if let Some(active) = origin.session_active() {
        return active.revision();
    }
    crate::authority_facts::one(c, "SELECT connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision')) FROM current_native_connections WHERE id=?1 AND generation=?2", params![origin.connection_id(),origin.generation()], |r| r.get(0))
}

/// Every installed native connection of the Session: the owner's public ones
/// and those the Store issued itself.
pub(in crate::peer_authority::connection_media) fn installed_roster(
    store: &Store,
    c: &Connection,
    session: &str,
) -> Result<BTreeSet<String>> {
    let mut statement = c
        .prepare_cached(crate::runtime_sql_indexes::INSTALLED_CONNECTIONS)
        .map_err(|_| Error::storage())?;
    let mut ids = statement
        .query_map(params![session, store.runtime_epoch()], |r| {
            r.get::<_, String>(0)
        })
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<BTreeSet<_>>>()
        .map_err(|_| Error::storage())?;
    if let Some(owner) = crate::authority_facts::active_owner(c) {
        crate::authority_facts::used_process_state();
        ids.extend(owner.session_offers.installed(session)?);
    }
    Ok(ids)
}

/// The owner keeps no row for an ended public connection. This runtime issued
/// the captured port, so its end is certain once the Store has no row of its
/// own and the owner no longer holds that same physical connection.
pub(crate) fn held_port_ended(
    c: &Connection,
    session: &str,
    id: &str,
    runtime_connection: &str,
) -> Result<bool> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(false);
    };
    crate::authority_facts::used_process_state();
    let issued: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM current_native_connections WHERE id=?1)",
            [id],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if issued || !owner.current() {
        return Ok(false);
    }
    Ok(owner
        .session_offers
        .lookup(session, id)?
        .is_none_or(|now| now.runtime_connection_id() != runtime_connection))
}

/// Whether the owner still has the exact port that a plan captured in use.
/// `None` means that the Store issued the connection and keeps its record.
pub(crate) fn held_port_live(
    c: &Connection,
    session: &str,
    id: &str,
    runtime_connection: &str,
    generation: u64,
    (participant, epoch): (&str, u64),
) -> Result<Option<bool>> {
    if held_port_ended(c, session, id, runtime_connection)? {
        return Ok(Some(false));
    }
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    Ok(owner.session_offers.lookup(session, id)?.map(|now| {
        now.generation() == generation
            && now.participant_id() == participant
            && now.membership_epoch() == epoch
            && now.session_active().is_some_and(|live| live.data_ready())
    }))
}

/// The connection that now serves the slot of `id`: itself, or the last device
/// that replaced it. The owner carries a slot's connections forward.
pub(in crate::peer_authority::connection_media) fn held_occupant(
    c: &Connection,
    session: &str,
    id: &str,
) -> Result<Option<HeldConnection>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    match owner.session_offers.occupant(session, id)? {
        Some(now) => held_connection(c, session, &now),
        None => Ok(None),
    }
}

/// This connection and the ones it replaced, newest first.
pub(in crate::peer_authority::connection_media) fn held_slot(
    origin: &NativeMediaOrigin,
) -> Option<&[String]> {
    Some(&origin.session_active()?.slot)
}

impl SessionOffers {
    /// The revision a captured audience change starts from, when this exact
    /// receiver is still the published one. A late result records without it.
    pub(crate) fn receiver(
        &self,
        session: &str,
        id: &str,
        generation: u64,
        runtime_connection: &str,
    ) -> Option<u64> {
        let origin = self.lookup(session, id).ok().flatten()?;
        (origin.generation() == generation && origin.runtime_connection_id() == runtime_connection)
            .then(|| origin.session_active()?.revision().ok())?
    }

    /// An audience change that the journal accepted moves the same receiver
    /// on. A later control observation has already moved past it and wins.
    pub(crate) fn audience_applied(&self, session: &str, id: &str, from: u64, to: u64) {
        if let Some(active) = self
            .lookup(session, id)
            .ok()
            .flatten()
            .as_ref()
            .and_then(|origin| origin.session_active())
        {
            let _ = active.stream_revision.compare_exchange(
                from,
                to,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
}
