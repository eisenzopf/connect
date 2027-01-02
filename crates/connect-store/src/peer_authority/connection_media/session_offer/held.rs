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
    /// The same connection under the login that is just being staged for it, if
    /// `next` is that. Anything else leaves the published one in place.
    pub(in crate::peer_authority::connection_media) fn renewed_by(
        self,
        next: &NativeMediaOrigin,
    ) -> Self {
        let staged = next.rtp_credential_projection.is_some()
            && next.same_session_lease(&self.0)
            && next.credential_epoch() == self.0.credential_epoch() + 1
            && next.credential_matches();
        if staged {
            Self(Arc::new(next.clone()))
        } else {
            self
        }
    }
    pub(crate) fn private_parent(&self) -> Result<Option<&str>> {
        Ok(self.active()?.view.private_consultation.as_deref())
    }
    pub(crate) fn endpoint(&self) -> &str {
        &self.0.endpoint_id
    }
    /// This connection and the role its member has, read without a lock.
    pub(crate) fn lifetime(
        &self,
        grant: crate::runtime_membership::RoleGrant,
    ) -> Result<SessionLifetime> {
        Ok(SessionLifetime(
            Some(Arc::downgrade(self.active()?)),
            Some(grant),
        ))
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
    held_by(&owner, session, id)
}

/// Who may know about a signed offer that is hidden until a handoff. The live
/// owner answers after readiness; before it, and after the connection ended,
/// the mark of the admitted offer does.
pub(crate) fn hidden_preparation(
    c: &Connection,
    id: &str,
) -> Result<Option<registry::HiddenPreparation>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    let Some(origin) = owner.session_offers.observation_origin(id)? else {
        return owner.session_offers.hidden_preparation(id);
    };
    Ok(origin
        .prepared_for_handoff()?
        .then(|| registry::HiddenPreparation {
            session: origin.session_id().into(),
            participant: origin.participant_id().into(),
            epoch: origin.membership_epoch(),
            runtime: origin.runtime_connection_id().into(),
        }))
}

impl NativeMediaOrigin {
    pub(in crate::peer_authority::connection_media) fn withdraw_private(
        &self,
        parent: &str,
    ) -> Result<()> {
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        if active.view.private_consultation.as_deref() != Some(parent) {
            return Err(Error::forbidden());
        }
        if active.phase.swap(RETIRED, Ordering::AcqRel) != RETIRED {
            active.phase_changed.notify(usize::MAX);
        }
        Ok(())
    }

    /// Whether the target signed this connection as hidden until a handoff.
    fn prepared_for_handoff(&self) -> Result<bool> {
        Ok(self
            .session_active()
            .ok_or_else(Error::forbidden)?
            .view
            .handoff_preparation)
    }
}

pub(crate) fn held_by(
    owner: &Arc<InstallationOwnership>,
    session: &str,
    id: &str,
) -> Result<Option<HeldConnection>> {
    let Some(origin) = owner.session_offers.lookup(session, id)? else {
        return Ok(None);
    };
    check_original_runtime(&origin, owner)?;
    let active = origin.session_active().ok_or_else(Error::forbidden)?;
    if !origin.credential_matches() || !active.data_ready() {
        return Err(Error::forbidden());
    }
    Ok(Some(HeldConnection(origin)))
}

// The live server integration fixture needs the actual registered Arc for
// synchronous controller admission. Copies cannot prove Core pair identity.
#[cfg(feature = "test-support")]
impl Store {
    pub fn held_origin_for_test(&self, session: &str, id: &str) -> Result<Arc<NativeMediaOrigin>> {
        Ok(held_by(&self.require_runtime_owner()?, session, id)?
            .ok_or_else(Error::forbidden)?
            .0)
    }

    /// The credential that signs for a held connection now, and its stream
    /// revision. It needs no media selection, which a private member may
    /// never have made.
    pub fn held_signer_for_test(&self, origin: &NativeMediaOrigin) -> Result<(String, u64)> {
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        let (metadata, _) = origin.current_selector_signer(self)?;
        Ok((metadata.actor.credential_id, active.revision()?))
    }
}

/// Who uses a connection of this Session, whichever of the two keeps it.
pub(crate) fn connection_participant(c: &Connection, session: &str, id: &str) -> Result<String> {
    if let Some(live) = held_connection(c, session, id)? {
        return Ok(live.origin().participant_id().to_owned());
    }
    if crate::operations::application::history::installed(c)?
        .is_some_and(|names| !names.prior_connection(id))
    {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
        return crate::transitions::authority::issued_connection(c, id, owner.runtime_epoch())?
            .filter(|slot| slot.session == session)
            .map(|slot| slot.participant)
            .ok_or_else(Error::forbidden);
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
    let id = origin.connection_id();
    if let Some(names) = crate::operations::application::history::installed(c)? {
        if !names.prior_connection(id) {
            let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
            if !origin
                .owner
                .upgrade()
                .is_some_and(|o| Arc::ptr_eq(&o, &owner))
            {
                return Err(Error::forbidden());
            }
            let (media, base) = crate::transitions::native_command::receiver_base(
                c,
                origin.session_id(),
                id,
                origin.generation(),
                origin.runtime_connection_id(),
            )?
            .ok_or_else(Error::forbidden)?;
            return crate::runtime_membership::topology::attempts::media::revision(
                c,
                id,
                origin.generation(),
                media.runtime.as_deref().ok_or_else(Error::forbidden)?,
                base,
            );
        }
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
    let mut ids = if let Some(ids) =
        crate::transitions::native_command::installed_roster(c, session, store.runtime_epoch())?
    {
        ids
    } else {
        let mut statement = c
            .prepare_cached(crate::runtime_sql_indexes::INSTALLED_CONNECTIONS)
            .map_err(|_| Error::storage())?;
        let ids = statement
            .query_map(params![session, store.runtime_epoch()], |r| {
                r.get::<_, String>(0)
            })
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<BTreeSet<_>>>()
            .map_err(|_| Error::storage())?;
        ids
    };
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
    // An exact live owner rules out departure. A miss is never sufficient
    // evidence of a departure while a standalone port could still exist.
    if owner
        .session_offers
        .lookup(session, id)?
        .is_some_and(|now| now.runtime_connection_id() == runtime_connection)
    {
        return Ok(false);
    }
    // Every admitted preparation keeps its connection name, including
    // retired generations. An owner miss cannot establish its departure.
    if crate::connection_control::preparation::get(c, id)?.is_some() {
        return Ok(false);
    }
    // Mount seals all SQL connection names before publishing this index.
    // A newly issued Session port has no standalone row to consult, even
    // after the return observation discards its private lineage.
    let historical = crate::operations::application::history::installed(c)?
        .is_none_or(|names| names.prior_connection(id));
    if historical
        && c.query_row(
            "SELECT EXISTS(SELECT 1 FROM current_native_connections WHERE id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )
        .map_err(|_| Error::storage())?
    {
        return Ok(false);
    }
    if !owner.current() {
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

/// Whether a switch that already happened may name this captured port: it is
/// live, it is ending, or it ended. `None` means that the Store issued it.
///
/// Somebody who is being removed loses the port first, and it ends a moment
/// later. In this order of asking, no moment in between is missed. Nobody gets
/// a right from the answer.
pub(crate) fn held_port_took_part(
    c: &Connection,
    session: &str,
    id: &str,
    runtime_connection: &str,
    generation: u64,
    member: (&str, u64),
) -> Result<Option<bool>> {
    if held_port_was_ready(c, session, id, runtime_connection, generation, member)?
        || held_port_ended(c, session, id, runtime_connection)?
    {
        return Ok(Some(true));
    }
    held_port_live(c, session, id, runtime_connection, generation, member)
}

/// Whether the owner still lists this exact port, though its member, login or
/// device may have lost it already. One that never was ready does not count.
fn held_port_was_ready(
    c: &Connection,
    session: &str,
    id: &str,
    runtime_connection: &str,
    generation: u64,
    (participant, epoch): (&str, u64),
) -> Result<bool> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(false);
    };
    crate::authority_facts::used_process_state();
    Ok(owner
        .session_offers
        .lookup(session, id)?
        .is_some_and(|now| {
            now.runtime_connection_id() == runtime_connection
                && now.generation() == generation
                && now.participant_id() == participant
                && now.membership_epoch() == epoch
                // Set with the first readiness, for every audience.
                && now.session_active().is_some_and(|port| port.revision().is_ok())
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
    /// For an open consultation only the registered successor's exact signed
    /// target may stand for a retired port. A lost weak handle returns an error.
    pub(crate) fn private_departure(
        c: &Connection,
        session: &str,
        record: &str,
        port: &serde_json::Value,
    ) -> Result<Option<bool>> {
        let Some(owner) = crate::authority_facts::active_owner(c) else {
            return Ok(None);
        };
        crate::authority_facts::used_process_state();
        let Some(slot) = owner.session_offers.private_slot(session, record)? else {
            return Ok(None);
        };
        let target = &slot.capture["target"];
        if target["connection_id"] != port["connection_id"] {
            return Ok(None);
        }
        if target != port || slot.capture["consultation_record_id"] != record || !owner.current() {
            return Err(Error::forbidden());
        }
        Ok(Some(slot.live.is_none()))
    }

    /// Only a confirmed, still-live private successor may carry a slot.
    /// An earlier public replacement can be the original of a new pair.
    pub(crate) fn private_ancestor(
        &self,
        session: &str,
        connection: &str,
    ) -> Result<Option<(String, String)>> {
        crate::authority_facts::used_process_state();
        let Some(now) = self.lookup(session, connection)? else {
            return Ok(None);
        };
        let NativeMediaAdmission::Runtime(runtime) = &now.attempt else {
            return Ok(None);
        };
        let Some(private) = &runtime.private else {
            return Ok(None);
        };
        if now.session_active().is_none_or(|a| !a.data_ready())
            || now.runtime_successor_current() != Some(true)
            || now.connection_id() != connection
            || crate::now() >= private.expires_at()
        {
            return Err(Error::forbidden());
        }
        Ok(Some((
            private.consultation().into(),
            private.primary.clone(),
        )))
    }

    pub(crate) fn private_occupant(&self, session: &str, primary: &str) -> Result<Option<String>> {
        crate::authority_facts::used_process_state();
        let Some(id) = self.occupant(session, primary)? else {
            return Ok(None);
        };
        if id != primary
            && self
                .private_ancestor(session, &id)?
                .is_none_or(|(_, original)| original != primary)
        {
            return Err(Error::forbidden());
        }
        Ok(Some(id))
    }

    /// Resolve private metadata only. Ended or Store-issued ports can be
    /// needed during return. Media independently revalidates every member.
    pub(crate) fn private_primary(
        &self,
        session: &str,
        record: &str,
        primary: &str,
        port: &str,
        generation: u64,
        (participant, epoch): (&str, u64),
    ) -> Result<Option<serde_json::Value>> {
        crate::authority_facts::used_process_state();
        if let Some(slot) = self.private_slot(session, record)? {
            let target = &slot.capture["target"];
            if slot.capture["original_primary_connection_id"] != primary
                || slot.capture["consultation_record_id"] != record
                || target["participant_id"] != participant
                || target["membership_epoch"] != epoch
                || target["runtime_connection_id"] == port
                || target["generation"]
                    .as_u64()
                    .is_none_or(|g| g <= generation)
            {
                return Err(Error::forbidden());
            }
            if let Some(now) = slot.live {
                let active = now.session_active().ok_or_else(Error::forbidden)?;
                if !active.data_ready()
                    || active.topology_floor.get() != Some(&slot.revision)
                    || now.runtime_successor_current() != Some(true)
                    || slot.capture["private_expires_at"]
                        .as_i64()
                        .is_none_or(|expiry| crate::now() >= expiry)
                    || now.private_successor_capture().as_ref() != Some(slot.capture.as_ref())
                {
                    return Err(Error::forbidden());
                }
            }
            // A tombstone retains the issued incarnation for return only.
            // It never appears in lookup, installed, events or media reads.
            return Ok(Some((*slot.capture).clone()));
        }
        let Some(id) = self.private_occupant(session, primary)? else {
            return Ok(None);
        };
        let now = self.lookup(session, &id)?.ok_or_else(Error::forbidden)?;
        if now.connection_id() != id
            || now.participant_id() != participant
            || now.membership_epoch() != epoch
        {
            return Err(Error::forbidden());
        }
        if id != primary || now.runtime_connection_id() != port || now.generation() != generation {
            return Err(Error::forbidden());
        }
        Ok(None)
    }

    /// Whether a captured audience change starts from the present revision of
    /// this exact receiver. A late result records without it.
    pub(crate) fn receiver(
        &self,
        session: &str,
        id: &str,
        generation: u64,
        runtime_connection: &str,
        previous: u64,
    ) -> Option<bool> {
        let origin = self.lookup(session, id).ok().flatten()?;
        (origin.generation() == generation && origin.runtime_connection_id() == runtime_connection)
            .then(|| origin.session_active()?.reached(previous).ok())?
    }

    /// An audience change that the journal accepted moves the same receiver
    /// on. A later control observation has already moved past it and wins.
    pub(crate) fn audience_applied(
        &self,
        session: &str,
        id: &str,
        from: u64,
        to: u64,
        gates: &[connect_protocol::native_audience::AudienceStreamState],
    ) {
        // A connection that is gone has no revision to follow.
        let _ = self.with_current(session, id, |origin| {
            let active = origin.session_active().ok_or_else(Error::forbidden)?;
            let step = control_slot::Step {
                before: from,
                after: to,
                gates: Some(gates.to_vec()),
            };
            if active.follow_audience(step)? {
                active.revision_changed.notify(usize::MAX);
            }
            Ok(())
        });
    }
}
