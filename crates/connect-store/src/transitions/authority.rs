use super::*;
use connect_protocol::{membership::ContentKind, membership::MemberView};
use std::collections::BTreeMap;
pub(crate) struct Sources {
    pub(super) members: BTreeMap<String, (String, u64)>,
    pub(super) connections: BTreeMap<String, u64>,
    pub(super) endpoints: BTreeMap<String, u64>,
    additional_readers: Vec<crate::AuthorityScope>,
    pub(super) session_incarnation: Option<String>,
    // Only a private return carries a selection. Bind the same checked
    // physical slots inside this admission transaction.
    pub(super) returning: Option<Box<super::native_returns::Target>>,
}
impl Sources {
    pub(crate) fn from_session_owner(
        members: BTreeMap<String, (String, u64)>,
        connections: BTreeMap<String, u64>,
        endpoints: BTreeMap<String, u64>,
        incarnation: &str,
    ) -> Self {
        Self {
            members,
            connections,
            endpoints,
            additional_readers: Vec::new(),
            session_incarnation: Some(incarnation.to_owned()),
            returning: None,
        }
    }
}
pub(super) fn admission_readers(
    c: &Connection,
    actor: &Actor,
    request: &TransitionRequest,
    store: &Store,
) -> Result<Vec<crate::AuthorityScope>> {
    let sources = admission_for_participant(c, actor, request, store)?;
    let mut readers = sources
        .members
        .values()
        .map(|(identity, _)| crate::AuthorityScope::identity(identity, crate::AuthorityMode::Read))
        .collect::<Result<Vec<_>>>()?;
    readers.extend(sources.additional_readers);
    crate::AuthorityScope::merged(&readers)
}
pub(crate) fn tenant(c: &Connection, actor: &Actor) -> Result<String> {
    if let Some(tenant) = crate::identity::direct::Directory::tenant(c, actor)? {
        return Ok(tenant);
    }
    crate::authority_facts::tenant(c, &actor.identity_id)?.ok_or_else(Error::forbidden)
}
fn directory(c: &Connection, cid: &str) -> Result<Option<crate::RuntimeSessionDirectory>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    if owner.session_writer.get().is_none() {
        return Ok(None);
    }
    owner.session_directories.live(cid)
}

fn member(c: &Connection, actor: &Actor, cid: &str, pid: &str) -> Result<MemberView> {
    if let Some(room) = directory(c, cid)? {
        let value = &room.resolve(pid)?.member;
        // The alias map also accepts identity IDs. A physical selection
        // must name the participant at this exact directory incarnation.
        if !value.active
            || value.participant_id != pid
            || !room.current()
            || !actor.permits_recipient(&value.identity_id)
        {
            return Err(Error::forbidden());
        }
        return Ok(value.clone());
    }
    let identity: Option<String> = crate::authority_facts::participant_identity(c, cid, pid)?;
    let value = crate::audience::member(c, &identity.ok_or_else(Error::forbidden)?, cid, true)?;
    if !actor.permits_recipient(&value.identity_id) {
        return Err(Error::forbidden());
    }
    Ok(value)
}
fn add_member(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    pid: &str,
    sources: &mut Sources,
) -> Result<MemberView> {
    let m = member(c, actor, cid, pid)?;
    sources.members.insert(
        m.participant_id.clone(),
        (m.identity_id.clone(), m.membership_epoch),
    );
    Ok(m)
}
fn add_endpoint(c: &Connection, id: &str, owner: &str, sources: &mut Sources) -> Result<()> {
    let (revision, _) = verified_endpoint(c, id, owner)?;
    sources.endpoints.insert(id.into(), revision);
    Ok(())
}
/// The revision and device of an identity's verified endpoint. The installed
/// owner keeps endpoints in its directory, where SQL has no row.
pub(crate) fn verified_endpoint(c: &Connection, id: &str, owner: &str) -> Result<(u64, String)> {
    if let Some(index) = crate::operations::application::installed(c) {
        let endpoint = index.resources.endpoint(id)?.ok_or_else(Error::forbidden)?;
        if endpoint.device.identity != owner || !endpoint.verified() {
            return Err(Error::forbidden());
        }
        return Ok((endpoint.revision, endpoint.device.spec.id));
    }
    let row: Option<(u64, String)> = c.query_row("SELECT e.revision,e.device_id FROM endpoints e JOIN identities i ON i.id=e.identity_id AND i.tenant_id=e.tenant_id WHERE e.id=?1 AND e.identity_id=?2 AND e.verification_state='verified' AND i.revoked=0",params![id,owner],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?;
    row.ok_or_else(Error::forbidden)
}
/// One committed physical appearance and the matching readiness proof.
/// A recognised, unready original is authoritative even after retirement.
/// Only unmounted or imported/replacement sources lack an issued entry.
pub(crate) struct IssuedConnection {
    pub session: String,
    pub participant: String,
    pub identity: String,
    pub tenant: String,
    pub epoch: u64,
    pub generation: u64,
    pub endpoint: String,
    pub state: String,
    pub runtime: Option<String>,
    pub retained: bool,
}
pub(crate) fn issued_connection(
    c: &Connection,
    id: &str,
    runtime: &str,
) -> Result<Option<IssuedConnection>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    if owner.session_writer.get().is_none() {
        return Ok(None);
    }
    let observation = match crate::connection_control::preparation::get(c, id)? {
        Some(prepared) => Some(native_command::issued_connection(c, &prepared, runtime)?),
        None => private_execution::sip::issued_connection(c, id, runtime)?,
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(observation)
}

/// A missing installed appearance is a refusal. Only an ID sealed during
/// import may use the older adapter's proof, including a retired generation.
fn adapter_owns_connection(c: &Connection, id: &str) -> Result<bool> {
    Ok(crate::operations::application::history::installed(c)?
        .is_none_or(|names| names.prior_connection(id)))
}

type AdapterSlot = (String, String, u64, String, u64, String, Option<String>);

fn adapter_slot(c: &Connection, session: &str, id: &str) -> Result<AdapterSlot> {
    if !adapter_owns_connection(c, id)? {
        return Err(Error::forbidden());
    }
    crate::authority_facts::row(
        c,
        "SELECT participant_id,identity_id,membership_epoch,endpoint_id,generation,state,observed_runtime_id
         FROM current_native_connections WHERE id=?1 AND session_id=?2",
        params![id, session],
        |v| Ok((v.get(0)?, v.get(1)?, v.get(2)?, v.get(3)?, v.get(4)?, v.get(5)?, v.get(6)?)),
    )?
    .ok_or_else(Error::forbidden)
}

/// A current native activation or captured telephone compound move records `ready`.
/// A declared ready row alone is not a settled retained route. This recognizes
/// the original still-live local observation, without granting media authority.
pub(crate) fn retained_ready(c: &Connection, id: &str, state: &str, store: &Store) -> Result<bool> {
    if ["active", "held"].contains(&state) {
        return Ok(true);
    }
    if state != "ready" {
        return Ok(false);
    }
    if let Some(slot) = issued_connection(c, id, store.runtime_epoch())? {
        return Ok(slot.state == state && slot.retained);
    }
    if !adapter_owns_connection(c, id)? {
        return Ok(false);
    }
    // Imported telephony and replacement receipts can still be row-owned.
    crate::authority_facts::one(c, "SELECT /*completed replacements only*/ EXISTS(SELECT 1 FROM current_native_connections v JOIN current_native_lifetimes l ON l.connection_id=v.id AND l.generation=v.generation AND l.runtime_epoch=v.observed_runtime_id JOIN current_native_sources o ON o.record_id=l.operation_record_id AND o.connection_id=v.id JOIN current_native_sources n ON n.operation_record_id=o.record_id AND n.generation=v.generation AND n.attempt_runtime=l.runtime_epoch JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id WHERE v.id=?1 AND v.state='ready' AND v.observed_runtime_id=?2 AND v.readiness_json IS NOT NULL AND l.retired=0 AND o.state='completed' AND n.effect_started=1 AND e.state='confirmed') OR EXISTS(SELECT 1 FROM current_native_connections v JOIN telephone_connection_lifetimes l ON l.connection_id=v.id AND l.generation=v.generation AND l.runtime_epoch=v.observed_runtime_id AND l.retired=0 JOIN telephone_replacement_commits t ON t.operation_record_id=l.operation_record_id AND t.runtime_epoch=l.runtime_epoch JOIN native_replacements n ON n.operation_record_id=t.operation_record_id AND n.candidate_connection_id=v.id AND n.generation=v.generation JOIN current_native_offers o ON o.connection_id=v.id AND o.runtime_connection_id=n.candidate_runtime_id JOIN operations r ON r.record_id=t.operation_record_id AND r.state='completed' JOIN issued_consultation_effects e ON e.id=t.effect_id AND e.state='confirmed' WHERE v.id=?1 AND v.state='ready' AND v.observed_runtime_id=?2 AND v.readiness_json IS NOT NULL) OR EXISTS(SELECT 1 FROM current_native_connections v JOIN private_execution_operations o ON o.connection_id=v.id JOIN issued_initial_telephone_operations n ON n.operation_record_id=o.record_id JOIN issued_initial_telephone_answers a ON a.operation_record_id=n.operation_record_id JOIN issued_private_external_effects e ON e.id=n.effect_id AND e.state='confirmed' WHERE v.id=?1 AND v.state='ready' AND v.generation=1 AND v.observed_runtime_id=?2 AND v.readiness_json IS NOT NULL AND n.attempt_runtime=?2 AND n.signaling_started=1 AND a.accepted=1 AND a.connected_at IS NOT NULL AND a.retired_at IS NULL AND n.runtime_connection_id=json_extract(a.observation_json,'$.runtime_connection_id') AND n.sip_call_id=json_extract(a.observation_json,'$.call_id') AND json_extract(a.connected_json,'$.connection_id')=v.id AND json_extract(a.connected_json,'$.generation')=1 AND json_extract(a.connected_json,'$.participant_id')=v.participant_id AND json_extract(a.connected_json,'$.membership_epoch')=v.membership_epoch AND json_extract(a.connected_json,'$.endpoint_id')=v.endpoint_id)", params![id,store.runtime_epoch()], |r|r.get(0))
}
fn add_connection(
    c: &Connection,
    actor: &Actor,
    r: &TransitionRequest,
    id: &str,
    candidate: bool,
    sources: &mut Sources,
    store: &Store,
) -> Result<String> {
    // The Session owner holds ordinary public connections. For journal
    // slots resolve appearance and readiness together under one read guard.
    let held = crate::peer_authority::held_connection(c, &r.session_id, id)?;
    let issued = if held.is_none() {
        issued_connection(c, id, store.runtime_epoch())?
    } else {
        None
    };
    let waiting = if held.is_none() && issued.is_none() {
        super::waiting_telephone::find(c, store, actor, r, id)?
    } else {
        None
    };
    if let Some(phone) = &waiting {
        // A change to the account behind the phone cannot pass unseen
        // between this read and the record.
        sources.additional_readers.push(phone.route_scope()?);
    }
    let retained = match (&issued, &waiting) {
        (Some(slot), _) => Some(slot.retained),
        (None, Some(_)) => Some(true),
        (None, None) => None,
    };
    let (pid, owner, epoch, endpoint, gen, state, runtime) = match (&held, issued, &waiting) {
        (Some(live), ..) => {
            let origin = live.origin();
            (
                origin.participant_id().into(),
                live.identity()?.into(),
                origin.membership_epoch(),
                live.endpoint().into(),
                origin.generation(),
                "active".into(),
                Some(store.runtime_epoch().into()),
            )
        }
        (None, Some(slot), _) => {
            if slot.session != r.session_id {
                return Err(Error::forbidden());
            }
            (
                slot.participant,
                slot.identity,
                slot.epoch,
                slot.endpoint,
                slot.generation,
                slot.state,
                slot.runtime,
            )
        }
        (None, None, Some(phone)) => {
            let line = phone.facts();
            (
                line.participant_id.clone(),
                line.identity_id.clone(),
                line.membership_epoch,
                phone.endpoint().into(),
                line.generation,
                "active".into(),
                Some(store.runtime_epoch().into()),
            )
        }
        (None, None, None) => adapter_slot(c, &r.session_id, id)?,
    };
    let m = add_member(c, actor, &r.conversation_id, &pid, sources)?;
    let selected_candidate = held.is_none()
        && retained.is_none()
        && candidate
        && matches!(&r.intent,TransitionIntent::Replace{candidate_connid:Some(selected),..} if selected==id);
    let pending=selected_candidate && c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections v JOIN current_native_offers m ON m.connection_id=v.id JOIN private_execution_operations o ON o.connection_id=v.id AND o.command_type='connection.offer' JOIN current_native_admissions n ON n.operation_record_id=o.record_id JOIN issued_consultation_effects e ON e.id=n.effect_id JOIN credentials credential ON credential.id=n.credential_id AND credential.revoked=0 JOIN peer_signing_keys key ON key.key_id=n.key_id AND key.revoked=0 WHERE v.id=?1 AND v.state='preparing' AND v.generation=1 AND v.observed_runtime_id IS NULL AND v.readiness_json IS NULL AND n.attempt_runtime=?2 AND n.generation=v.generation AND n.effect_started=1 AND o.state='preparing' AND o.cancel_requested=0 AND o.lease_owner=n.attempt_id AND o.worker_runtime=n.attempt_runtime AND o.lease_expires_at=o.expires_at AND o.expires_at>?3 AND credential.expires_at>?3 AND key.expires_at>?3 AND m.operation_id=o.operation_id AND m.credential_id=n.credential_id AND e.operation_record_id=o.record_id AND e.provider='native-media' AND e.state='submitting' AND e.attempt=1)",params![id,store.runtime_epoch(),crate::now()],|r|r.get::<_,bool>(0)).map_err(|_|Error::storage())?;
    let claimed=selected_candidate && c.query_row("SELECT EXISTS(SELECT 1 FROM native_candidate_retired_slots q JOIN operations parent ON parent.record_id=q.operation_record_id WHERE q.candidate_connection_id=?1 AND parent.operation_id=?2 AND parent.owner_id=?3 AND parent.conversation_id=?4 AND parent.session_id=?5 AND q.credential_id=?6 AND q.runtime_epoch=?7 AND q.original_digest=parent.digest)",params![id,r.operation_id,actor.identity_id,r.conversation_id,r.session_id,actor.credential_id,store.runtime_epoch()],|r|r.get::<_,bool>(0)).map_err(|_|Error::storage())?;
    if m.identity_id != owner
        || m.membership_epoch != epoch
        || (runtime.as_deref() != Some(store.runtime_epoch()) && !pending && !claimed)
        || if candidate {
            !["preparing", "ready", "active"].contains(&state.as_str()) && !claimed
        } else if let Some(ready) = retained {
            !ready
        } else {
            !retained_ready(c, id, &state, store)?
        }
    {
        return Err(Error::forbidden());
    }
    add_endpoint(c, &endpoint, &owner, sources)?;
    sources.connections.insert(id.into(), gen);
    Ok(pid)
}
pub(super) fn admission_for_participant(
    c: &Connection,
    actor: &Actor,
    r: &TransitionRequest,
    store: &Store,
) -> Result<Sources> {
    if let Some(owner) = store.session_owner_at_admission(c, actor, r)? {
        let admit = || owner.admit_sources(actor, r);
        #[cfg(feature = "test-support")]
        return crate::native_handoff_pilot_for_test::scope("rust_owner_signed_admission", admit);
        #[cfg(not(feature = "test-support"))]
        return admit();
    }
    admission(c, actor, r, store)
}
pub(super) fn admission(
    c: &Connection,
    actor: &Actor,
    r: &TransitionRequest,
    store: &Store,
) -> Result<Sources> {
    current_admission(c, actor, r, store, None)
}

fn current_admission(
    c: &Connection,
    actor: &Actor,
    r: &TransitionRequest,
    store: &Store,
    prior: Option<&native_control::Admission>,
) -> Result<Sources> {
    crate::audience::require_original(
        c,
        actor,
        &r.conversation_id,
        ContentKind::Session,
        &r.session_id,
    )?;
    let session = crate::runtime_membership::adapters::live(c, &r.session_id)?;
    if session.session.conversation_id != r.conversation_id {
        return Err(Error::forbidden());
    }
    let (revision, state, owner) = (
        session.session.topology_revision,
        session.session.state.clone(),
        session.initiator_identity.clone(),
    );
    let room = directory(c, &r.conversation_id)?;
    let closed = match &room {
        Some(d) => d.closed || !d.current(),
        None => crate::membership::journal::room(c, &r.conversation_id)?.closed,
    };
    // Whether the caller may ask at all is decided before anything about the
    // call's state is told: a refusal for state is held back until every
    // check of membership, recipients and ownership below has passed. Both
    // transports admit through here, so neither can answer `conflict` to a
    // caller the other answers `forbidden`.
    let mut held_back = (revision != r.expected_revision
        && revision != super::consultation_source::admission_revision(c, actor, r, store)?)
    .then(conflict);
    if closed || !["active", "accepted", "ready"].contains(&state.as_str()) {
        return Err(Error::forbidden());
    }
    if matches!(r.intent, TransitionIntent::ConsultReturn { .. }) {
        let sources = return_admission(c, actor, r, store, prior)?;
        return held_back.map_or(Ok(sources), Err);
    }
    let mut sources = Sources {
        members: BTreeMap::new(),
        connections: BTreeMap::new(),
        endpoints: BTreeMap::new(),
        additional_readers: vec![],
        session_incarnation: None,
        returning: None,
    };
    for id in [&actor.identity_id, &owner] {
        let m = match &room {
            Some(d) => {
                let member = &d.resolve(id)?.member;
                if !d.current() || !member.active || &member.identity_id != id {
                    return Err(Error::forbidden());
                }
                member.clone()
            }
            None => crate::audience::member(c, id, &r.conversation_id, true)?,
        };
        if !actor.permits_recipient(&m.identity_id) {
            return Err(Error::forbidden());
        }
        sources
            .members
            .insert(m.participant_id, (m.identity_id, m.membership_epoch));
    }
    let retained = add_connection(c, actor, r, r.intent.retained(), false, &mut sources, store)?;
    let source = r
        .connection_id
        .as_deref()
        .map(|id| add_connection(c, actor, r, id, false, &mut sources, store))
        .transpose()?;
    match &r.intent {
        TransitionIntent::ConsultReturn { .. } => return Err(Error::forbidden()),
        TransitionIntent::Consult {
            private_participants,
            ..
        } => {
            let predecessor = store.consultation_predecessor(
                c,
                &r.session_id,
                r.connection_id.as_deref(),
                r.intent.retained(),
            )?;
            let consumed_floor = predecessor
                .as_ref()
                .and_then(|prior| prior.parent.as_deref());
            use super::private_execution::floor;
            let ids = || {
                [r.connection_id.as_deref(), Some(r.intent.retained())]
                    .into_iter()
                    .flatten()
            };
            let mut mounted = true;
            for id in ids() {
                mounted &= floor::mounted(c, id)?;
            }
            let conflict = if mounted {
                let mut conflict = false;
                for id in ids() {
                    conflict |= floor::conflicts(
                        c,
                        id,
                        &r.operation_id,
                        &actor.identity_id,
                        consumed_floor,
                        predecessor.as_ref().map(|p| p.released_holds.as_str()),
                        predecessor.is_some() && r.connection_id.as_deref() == Some(id),
                    )?;
                }
                conflict
            } else {
                // A current physical successor still occupies its original private
                // slot. It cannot evade consultation exclusion through a new ID.
                for id in [r.connection_id.as_deref(), Some(r.intent.retained())]
                    .into_iter()
                    .flatten()
                {
                    // The scoped primary can have both its historical candidate floor
                    // and this consultation's primary floor. Check every direct row
                    // below; unscoped or indirect claims still require a unique floor.
                    if predecessor.is_some() && Some(id) == r.connection_id.as_deref() {
                        continue;
                    }
                    if let Some(floor) =
                        crate::connection_control::private_consultation::replacement_lineage::floor(
                            c, id,
                        )?
                    {
                        let same:bool=c.query_row("SELECT operation_id=?2 AND owner_id=?3 FROM private_execution_operations WHERE record_id=?1",params![floor.record,r.operation_id,actor.identity_id],|r|r.get(0)).map_err(|_|Error::storage())?;
                        if !same && consumed_floor != Some(floor.record.as_str()) {
                            held_back.get_or_insert_with(|| {
                                Error::new(
                            "conflict",
                            "An existing private context requires an authorized return or decision",
                        )
                            });
                        }
                    }
                }
                // Completion preserves the private context after generic operation
                // reservations are released. Its explicit receivers, including the
                // held remote, cannot be borrowed by another consultation. Disjoint
                // native contexts remain independent. The floor is released only
                // by a definitive unsubmitted settlement or actual authorized return.
                let conflict: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM native_private_content_floors f
                 JOIN private_execution_operations o ON o.record_id=f.operation_record_id
                 WHERE NOT(o.operation_id=?3 AND o.owner_id=?4)
                   AND ((f.connection_id IN (?1,?2) AND f.operation_record_id IS NOT ?5)
                     OR (f.is_candidate=0 AND f.operation_record_id NOT IN (SELECT value FROM json_each(?6)) AND EXISTS(
                       SELECT 1 FROM issued_native_consultations n
                       WHERE n.operation_record_id=f.operation_record_id
                         AND json_extract(n.selection_json,'$.remote.connection_id') IN (?1,?2)))))",
                params![r.connection_id.as_deref(),r.intent.retained(),r.operation_id,actor.identity_id,consumed_floor,
                    predecessor.as_ref().map(|p| p.released_holds.as_str())],
                |row|row.get(0),
            ).map_err(|_|Error::storage())?;
                conflict
            };
            if conflict {
                held_back.get_or_insert_with(|| {
                    Error::new(
                        "conflict",
                        "An existing private context requires an authorized return or decision",
                    )
                });
            }
            // The held remote can never become a member of its own excluded
            // consultation audience. An explicit primary must be private.
            if private_participants.contains(&retained)
                || source
                    .as_ref()
                    .is_some_and(|pid| !private_participants.contains(pid))
            {
                return Err(invalid());
            }
            for id in private_participants {
                add_member(c, actor, &r.conversation_id, id, &mut sources)?;
            }
        }
        TransitionIntent::Handoff {
            source_participant,
            target_participant,
            role_scope,
            expected_conversation_revision,
            ..
        } => {
            add_member(
                c,
                actor,
                &r.conversation_id,
                source_participant,
                &mut sources,
            )?;
            add_member(
                c,
                actor,
                &r.conversation_id,
                target_participant,
                &mut sources,
            )?;
            if source.as_ref().is_some_and(|pid| pid != source_participant) {
                return Err(Error::forbidden());
            }
            let role = crate::runtime_membership::adapters::roster(c, &r.session_id)?
                .into_iter()
                .find(|m| &m.participant == source_participant)
                .ok_or_else(Error::forbidden)?
                .role;
            if *role_scope == RoleScope::Conversation {
                let revision = crate::membership::provisioned_revision(c, &r.conversation_id)?;
                if Some(revision) != *expected_conversation_revision {
                    held_back.get_or_insert_with(conflict);
                }
                crate::membership::require_handoff_roles(
                    c,
                    actor,
                    &r.conversation_id,
                    source_participant,
                    (target_participant, &role),
                )?;
            }
        }
        TransitionIntent::Replace { endpoint_id, .. } => {
            let pid = source.as_ref().ok_or_else(invalid)?;
            let m = member(c, actor, &r.conversation_id, pid)?;
            if m.identity_id != actor.identity_id {
                actor.require("connection.replace.any")?;
            }
            if let Some(ep) = endpoint_id {
                add_endpoint(c, ep, &m.identity_id, &mut sources)?;
            }
        }
    }
    if let Some(candidate) = r.intent.candidate() {
        let pid = add_connection(c, actor, r, candidate, true, &mut sources, store)?;
        match &r.intent {
            TransitionIntent::Handoff {
                target_participant, ..
            } if &pid != target_participant => return Err(Error::forbidden()),
            TransitionIntent::Replace { .. } if Some(pid) != source => {
                return Err(Error::forbidden())
            }
            _ => (),
        }
    }
    held_back.map_or(Ok(sources), Err)
}
pub(super) fn intent_birth_rows(c: &Connection, record: &str, sources: &Sources) -> Result<String> {
    let mut rows = Vec::new();
    for (pid, (identity, epoch)) in &sources.members {
        let tuple: String = c
            .query_row(
                "SELECT json_array(?1,?2,?3,?4)",
                params![record, pid, identity, epoch],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        rows.push(format!("member:{tuple}"));
    }
    for (endpoint, revision) in &sources.endpoints {
        let tuple: String = c
            .query_row(
                "SELECT json_array(?1,?2,?3)",
                params![record, endpoint, revision],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        rows.push(format!("endpoint:{tuple}"));
    }
    Ok(rows.join("\n"))
}
pub(super) fn freeze(c: &Connection, record: &str, sources: &Sources) -> Result<()> {
    for (pid, (identity, epoch)) in &sources.members {
        c.execute(
            "INSERT INTO operation_members VALUES(?1,?2,?3,?4)",
            params![record, pid, identity, epoch],
        )
        .map_err(|_| Error::storage())?;
    }
    for (id, gen) in &sources.connections {
        c.execute(
            "INSERT INTO operation_connections VALUES(?1,?2,?3)",
            params![record, id, gen],
        )
        .map_err(|_| Error::storage())?;
    }
    for (id, rev) in &sources.endpoints {
        c.execute(
            "INSERT INTO operation_endpoints VALUES(?1,?2,?3)",
            params![record, id, rev],
        )
        .map_err(|_| Error::storage())?;
    }
    Ok(())
}
pub(super) fn require_owner(c: &Connection, actor: &Actor, row: &rows::Saved) -> Result<()> {
    if actor.identity_id != row.owner || tenant(c, actor)? != row.tenant {
        return Err(Error::forbidden());
    }
    Ok(())
}
pub(super) fn read(c: &Connection, actor: &Actor, row: &rows::Saved) -> Result<()> {
    rows::read_chain(c, actor, row)
}

fn adapter_owns_operation(c: &Connection, row: &rows::Saved) -> Result<bool> {
    Ok(
        crate::operations::application::history::installed(c)?.is_none_or(|names| {
            names.record(&row.tenant, &row.owner, &row.record.operation_id)
                == Some(row.record.record_id.as_str())
        }),
    )
}

/// Mounted decisions and administrative receipts have separate owners.
/// Neither a missing decision nor a substituted record can establish the
/// right to inspect a physical receipt.
fn decision_target(c: &Connection, row: &rows::Saved) -> Result<Option<(String, String)>> {
    if let Some(target) = native_control::decision(c, &row.record.record_id)? {
        return Ok(Some(target));
    }
    if !adapter_owns_operation(c, row)? {
        let record = crate::operations::application::find(
            c,
            &row.tenant,
            &row.owner,
            &row.record.operation_id,
        )?;
        if record.as_deref() != Some(row.record.record_id.as_str()) {
            return Err(Error::forbidden());
        }
        return Ok(None);
    }
    c.query_row(
        "SELECT target_record_id,action FROM operation_decisions WHERE operation_record_id=?1",
        [&row.record.record_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
    .map_err(|_| Error::storage())
}

/// Authorize exactly one typed source. A decision must additionally authorize
/// its named target. Only the bounded row walker follows that edge.
pub(super) fn read_step(
    c: &Connection,
    actor: &Actor,
    row: &rows::Saved,
) -> Result<Option<String>> {
    require_owner(c, actor, row)?;
    if row.initial_telephone {
        return super::initial_telephone::read(c, actor, row).map(|()| None);
    }
    if row.received_dtmf {
        return super::received_dtmf::read(c, actor, row).map(|()| None);
    }
    if row.native_stream {
        return super::native_streams::read(c, actor, row).map(|()| None);
    }
    if row.native {
        return super::native_offers::read(c, actor, row).map(|()| None);
    }
    if row.control {
        let receipt = crate::operations::receipts::by_record(c, &row.record.record_id)?;
        return crate::operations::receipts::check_receipt_authority(c, actor, &receipt, None)
            .map(|()| None);
    }
    if !row.ledger {
        if let Some((id, action)) = decision_target(c, row)? {
            if row.record.command_type != format!("operation.{action}") {
                return Err(Error::forbidden());
            }
            actor.require(&row.record.command_type)?;
            return Ok(Some(id));
        }
        if row.record.command_type.starts_with("conversation.") {
            return Err(Error::forbidden());
        }
        actor.require("admin")?;
        if !row.tombstoned {
            local_result(c, actor, row)?;
        }
        return Ok(None);
    }
    actor.require(&row.record.command_type)?;
    let cid = row
        .record
        .conversation_id
        .as_deref()
        .ok_or_else(Error::storage)?;
    let own = crate::audience::member(c, &actor.identity_id, cid, true)?;
    if let Some(a) = native_control::admission(c, &row.record.record_id)? {
        if a.tenant != row.tenant
            || a.members.get(&own.participant_id)
                != Some(&(actor.identity_id.clone(), own.membership_epoch))
        {
            return Err(Error::forbidden());
        }
        crate::audience::require_original(
            c,
            actor,
            cid,
            ContentKind::Session,
            row.record
                .session_id
                .as_deref()
                .ok_or_else(Error::storage)?,
        )?;
        // A signed admission belongs to the mounted installation. Check the
        // original identities against its directory, including withdrawn
        // recipients who still own their history. The requesting actor and
        // membership epoch must be current and the grant must cover every peer.
        let owner = crate::authority_facts::active_owner(c)
            .filter(|owner| owner.current())
            .ok_or_else(Error::forbidden)?;
        let identities = owner.identities.get().ok_or_else(Error::forbidden)?;
        crate::authority_facts::used_process_state();
        for (id, _) in a.members.values() {
            if !actor.permits_recipient(id) || !identities.contains(id, Some(&row.tenant))? {
                return Err(Error::forbidden());
            }
        }
        return Ok(None);
    }
    if !adapter_owns_operation(c, row)? {
        return Err(Error::forbidden());
    }
    let original:bool=crate::authority_facts::one(c, "SELECT /*rows of operation ?1*/ EXISTS(SELECT 1 FROM operation_members WHERE operation_record_id=?1 AND participant_id=?2 AND membership_epoch=?3 AND identity_id=?4)", params![row.record.record_id,own.participant_id,own.membership_epoch,actor.identity_id], |r|r.get(0))?;
    if !original {
        return Err(Error::forbidden());
    }
    crate::audience::require_original(
        c,
        actor,
        cid,
        ContentKind::Session,
        row.record
            .session_id
            .as_deref()
            .ok_or_else(Error::storage)?,
    )?;
    for (id, t) in crate::authority_facts::all(
        c,
        "SELECT /*rows of operation ?1*/ m.identity_id,i.tenant_id FROM operation_members m JOIN identities i ON i.id=m.identity_id WHERE m.operation_record_id=?1",
        params![&row.record.record_id],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    )? {
        if t != row.tenant || !actor.permits_recipient(&id) {
            return Err(Error::forbidden());
        }
    }
    Ok(None)
}
pub(super) fn execution(
    c: &Connection,
    actor: &Actor,
    row: &rows::Saved,
    store: &Store,
) -> Result<()> {
    execution_at_revision(c, actor, row, store, None)
}

/// A configured join can resume between its two durable commands only when
/// the caller has established the exact invitation and its bounded delta.
/// No other transition can consume this provisional topology.
pub(super) fn execution_at_revision(
    c: &Connection,
    actor: &Actor,
    row: &rows::Saved,
    store: &Store,
    join: Option<u64>,
) -> Result<()> {
    read(c, actor, row)?;
    if !row.ledger || row.tombstoned {
        return Err(Error::forbidden());
    }
    if row.record.expires_at.is_none_or(|v| v <= crate::now())
        || row.record.cancel_requested
        || native_control::ending(c, &row.record.record_id)?
    {
        return Err(Error::forbidden());
    }
    if row.initial_telephone {
        return Err(Error::forbidden()); // Only the owned telephone attempt may execute.
    }
    let mut request = rows::request(row)?;
    if let Some(revision) = join {
        if !matches!(request.intent, TransitionIntent::Consult { .. })
            || row.record.state != OperationState::Accepted
            || row.native_provider
            || row.native_consultation
            || !row.record.effects.is_empty()
            || !matches!(revision.checked_sub(request.expected_revision), Some(1 | 2))
        {
            return Err(Error::forbidden());
        }
        request.expected_revision = revision;
    }
    let prior = native_control::admission(c, &row.record.record_id)?;
    let current = current_admission(c, actor, &request, store, prior.as_deref())?;
    if let Some(a) = prior {
        if a.members
            .iter()
            .any(|(k, v)| current.members.get(k) != Some(v))
            || a.connections
                .iter()
                .any(|(k, v)| current.connections.get(k) != Some(v))
            || a.endpoints
                .iter()
                .any(|(k, v)| current.endpoints.get(k) != Some(v))
        {
            return Err(Error::forbidden());
        }
        return Ok(());
    }
    for value in crate::authority_facts::all(c, "SELECT /*rows of operation ?1*/ participant_id,identity_id,membership_epoch FROM operation_members WHERE operation_record_id=?1", rusqlite::params![&row.record.record_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, u64>(2)?,
            ))
        })?
    {
        let (id, identity, epoch) = value;
        if current.members.get(&id) != Some(&(identity, epoch)) {
            return Err(Error::forbidden());
        }
    }
    let mismatch:bool=crate::authority_facts::one(c, "SELECT /*rows of operation ?1*/ EXISTS(SELECT 1 FROM operation_connections s JOIN current_native_connections v ON v.id=s.connection_id WHERE s.operation_record_id=?1 AND s.generation!=v.generation AND ?2=0 AND NOT EXISTS(SELECT 1 FROM native_candidate_retired_slots q WHERE q.operation_record_id=s.operation_record_id AND q.candidate_connection_id=s.connection_id AND json_extract(q.claim_json,'$.generation')=s.generation AND v.generation=s.generation+1)) OR EXISTS(SELECT 1 FROM operation_endpoints s JOIN endpoints e ON e.id=s.endpoint_id WHERE s.operation_record_id=?1 AND (s.revision!=e.revision OR e.verification_state!='verified'))", params![row.record.record_id,row.native_return], |r|r.get(0))?;
    if mismatch {
        return Err(Error::forbidden());
    }
    Ok(())
}
pub(super) fn control_result(
    c: &Connection,
    actor: &Actor,
    receipt: &crate::operations::receipts::Saved,
) -> Result<Option<serde_json::Value>> {
    crate::operations::receipts::check_receipt_authority(c, actor, receipt, None)?;
    crate::operations::receipts::view_result(c, actor, receipt)?
        .ok()
        .map(|v| serde_json::to_value(v).map_err(|_| Error::storage()))
        .transpose()
}
pub(super) fn local_result(
    c: &Connection,
    actor: &Actor,
    row: &rows::Saved,
) -> Result<Option<serde_json::Value>> {
    if row.received_dtmf {
        super::received_dtmf::read(c, actor, row)?;
        return Ok(row.record.result.clone());
    }
    if row.native_stream {
        super::native_streams::read(c, actor, row)?;
        return Ok(row.record.result.clone());
    }
    if row.native {
        super::native_offers::read(c, actor, row)?;
        return Ok(row.record.result.clone());
    }
    if row.control {
        let receipt = crate::operations::receipts::by_record(c, &row.record.record_id)?;
        return control_result(c, actor, &receipt);
    }
    if decision_target(c, row)?.is_some() {
        return Ok(row.record.result.clone());
    }
    let Some(result) = row.record.result.clone() else {
        return Ok(None);
    };
    crate::provisioning::ledger_result(c, actor, &row.tenant, result).map(Some)
}

/// Known departed slots are metadata, never substitute media grants.
/// Whether the caller is a party of this consultation: a current member
/// who reaches every member of the talk, and either the one who asked for it
/// or the owner of its primary connection. The same conditions the admission
/// of a return applies below, for the cases where no return can be admitted.
fn returning_party(
    c: &Connection,
    actor: &Actor,
    r: &TransitionRequest,
    record: &str,
) -> Result<bool> {
    use crate::runtime_membership::topology::attempts::control;
    let Some(parent) = control::parent(c, record)? else {
        return Ok(false);
    };
    let asked = &parent.progress;
    if asked.command != "session.consult"
        || asked.conversation != r.conversation_id
        || asked.session != r.session_id
    {
        return Ok(false);
    }
    let Some(admitted) = control::admission(c, record)? else {
        return Ok(false);
    };
    let Ok(own) = crate::audience::member(c, &actor.identity_id, &r.conversation_id, true) else {
        return Ok(false);
    };
    if admitted
        .members
        .values()
        .any(|(identity, _)| !actor.permits_recipient(identity))
        || admitted.members.get(&own.participant_id)
            != Some(&(actor.identity_id.clone(), own.membership_epoch))
    {
        return Ok(false);
    }
    if actor.identity_id == asked.issuer {
        return Ok(true);
    }
    let Some(pair) = super::private_execution::links::applied_lifetime(c, record, false)? else {
        return Ok(false);
    };
    let selected: serde_json::Value =
        serde_json::from_str(&pair.selection).map_err(|_| Error::storage())?;
    Ok(selected["private"]
        .as_array()
        .and_then(|ports| ports.iter().find(|v| v["connection_id"] == pair.primary))
        .and_then(|v| v["participant_id"].as_str())
        .and_then(|participant| admitted.members.get(participant))
        .is_some_and(|(identity, _)| identity == &actor.identity_id))
}

fn return_admission(
    c: &Connection,
    actor: &Actor,
    r: &TransitionRequest,
    store: &Store,
    prior: Option<&native_control::Admission>,
) -> Result<Sources> {
    let TransitionIntent::ConsultReturn {
        consultation_record_id,
        retained_connid,
    } = &r.intent
    else {
        return Err(Error::forbidden());
    };
    let target = match super::native_returns::target(c, store, consultation_record_id) {
        Ok(target) => target,
        // That the talk is over, or was never applied, is its state: told
        // to a party of the talk, and to nobody else who holds its record ID.
        Err(state) if matches!(state.code.as_str(), "conflict" | "reconciliation-required") => {
            return Err(if returning_party(c, actor, r, consultation_record_id)? {
                state
            } else {
                Error::forbidden()
            });
        }
        Err(refused) => return Err(refused),
    };
    if target.conversation != r.conversation_id
        || target.session != r.session_id
        || r.connection_id.as_deref() != Some(target.primary.as_str())
        || retained_connid != &target.remote
    {
        return Err(Error::forbidden());
    }
    let mut sources = Sources {
        members: BTreeMap::new(),
        connections: BTreeMap::new(),
        endpoints: BTreeMap::new(),
        additional_readers: vec![],
        session_incarnation: None,
        returning: None,
    };
    let own = crate::audience::member(c, &actor.identity_id, &r.conversation_id, true)?;
    let mut moved_primary = false;
    if let Some(admitted) = crate::runtime_membership::topology::attempts::control::admission(
        c,
        consultation_record_id,
    )? {
        if admitted.runtime != store.runtime_epoch()
            || admitted
                .members
                .values()
                .any(|(identity, _)| !actor.permits_recipient(identity))
        {
            return Err(Error::forbidden());
        }
        moved_primary = target.mounted()
            && admitted
                .connection
                .as_deref()
                .is_some_and(|original| original != target.primary);
        sources.members.clone_from(&admitted.members);
    } else {
        if target.mounted() {
            return Err(Error::forbidden());
        }
        let members = crate::authority_facts::all(
            c,
            "SELECT /*rows of operation ?1*/ participant_id,identity_id,membership_epoch FROM handoff_members WHERE operation_record_id=?1",
            rusqlite::params![consultation_record_id],
            |v| Ok((v.get::<_, String>(0)?, v.get::<_, String>(1)?, v.get::<_, u64>(2)?)),
        )?;
        for (pid, identity, epoch) in members {
            if !actor.permits_recipient(&identity) {
                return Err(Error::forbidden());
            }
            sources.members.insert(pid, (identity, epoch));
        }
    }
    if sources.members.get(&own.participant_id)
        != Some(&(actor.identity_id.clone(), own.membership_epoch))
    {
        return Err(Error::forbidden());
    }
    let original = target.selection["private"]
        .as_array()
        .ok_or_else(Error::storage)?;
    if original.len() != 2
        || !original
            .iter()
            .any(|v| v["connection_id"] == target.primary)
        || !original
            .iter()
            .any(|v| v["connection_id"] == target.candidate)
        || target.selection["remote"]["connection_id"] != target.remote
    {
        return Err(Error::forbidden());
    }
    let same_return = |a: &native_control::Admission| -> Result<()> {
        let issued = a.returning.as_ref().ok_or_else(Error::forbidden)?;
        if a.runtime != store.runtime_epoch()
            || issued.target.source != target.source
            || issued.target.context != crate::provisioning::canonical_json(&target.selection)?
            || issued.target.audience != crate::provisioning::canonical_json(&target.audience)?
        {
            return Err(Error::forbidden());
        }
        Ok(())
    };
    // Each captured slot's identity is compared with these members below.
    let primary_owner = original
        .iter()
        .find(|v| v["connection_id"] == target.primary)
        .and_then(|v| v["participant_id"].as_str())
        .and_then(|pid| sources.members.get(pid))
        .map(|(identity, _)| identity.clone())
        .ok_or_else(Error::forbidden)?;
    if actor.identity_id != primary_owner && actor.identity_id != target.owner {
        return Err(Error::forbidden());
    }
    for slot in original
        .iter()
        .chain(std::iter::once(&target.selection["remote"]))
    {
        let id = slot["connection_id"].as_str().ok_or_else(Error::storage)?;
        let generation = slot["generation"].as_u64().ok_or_else(Error::storage)?;
        let port = slot["runtime_connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        let held = if slot.get("source_kind").is_none() {
            let ended = if moved_primary && id == target.primary {
                crate::peer_authority::SessionOffers::private_departure(
                    c,
                    &r.session_id,
                    consultation_record_id,
                    slot,
                )?
                .ok_or_else(Error::forbidden)?
            } else {
                crate::peer_authority::held_port_ended(c, &r.session_id, id, port)?
            };
            if ended {
                // A Session lease can retire between admission and restore.
                // Keep the admitted endpoint fence for the exact signed
                // primary or held remote without reviving its media grant.
                if let Some(a) = prior.filter(|_| id == target.primary || id == target.remote) {
                    same_return(a)?;
                    let participant = slot["participant_id"].as_str().ok_or_else(Error::storage)?;
                    let endpoint = slot["endpoint_id"].as_str().ok_or_else(Error::storage)?;
                    let (identity, epoch) =
                        a.members.get(participant).ok_or_else(Error::forbidden)?;
                    if slot["membership_epoch"] != *epoch
                        || a.connections.get(id) != Some(&generation)
                    {
                        return Err(Error::forbidden());
                    }
                    if a.endpoints.contains_key(endpoint) {
                        add_endpoint(c, endpoint, identity, &mut sources)?;
                    }
                }
                sources.connections.insert(id.into(), generation);
                continue;
            }
            crate::peer_authority::held_connection(c, &r.session_id, id)?
        } else {
            None
        };
        if let Some(live) = held {
            let (pid, epoch) = (
                live.origin().participant_id(),
                live.origin().membership_epoch(),
            );
            let identity = live.identity()?.to_owned();
            let member = crate::audience::member(c, &identity, &r.conversation_id, true)?;
            if slot["participant_id"] != pid
                || slot["membership_epoch"] != epoch
                || sources.members.get(pid) != Some(&(identity.clone(), epoch))
                || live.origin().generation() != generation
                || live.origin().runtime_connection_id() != port
                || member.participant_id != pid
                || member.membership_epoch != epoch
            {
                return Err(Error::forbidden());
            }
            add_endpoint(c, live.endpoint(), &identity, &mut sources)?;
            sources.connections.insert(id.into(), generation);
            continue;
        }
        if slot.get("source_kind").is_none() {
            if let Some((state, prepared)) =
                native_command::captured_preparation(c, r, store.runtime_epoch(), slot)?
            {
                let v = &prepared.value;
                let identity = &prepared.owner;
                if !sources
                    .members
                    .get(&v.participant_id)
                    .is_some_and(|(owner, epoch)| owner == identity && *epoch == v.membership_epoch)
                    || slot["endpoint_id"] != v.endpoint_id
                {
                    return Err(Error::forbidden());
                }
                let checked_generation = match state {
                    native_command::CapturedPort::Live => {
                        let member =
                            crate::audience::member(c, identity, &r.conversation_id, true)?;
                        if member.participant_id != v.participant_id
                            || member.membership_epoch != v.membership_epoch
                        {
                            return Err(Error::forbidden());
                        }
                        add_endpoint(c, &v.endpoint_id, identity, &mut sources)?;
                        generation
                    }
                    native_command::CapturedPort::Retired => {
                        let terminal = generation.checked_add(1).ok_or_else(Error::forbidden)?;
                        // The return names the original physical port. A departure
                        // after admission can satisfy that same binding only with
                        // its signed N+1 tombstone and the unchanged captured pair.
                        if let Some(a) = prior.filter(|a| {
                            (id == target.primary || id == target.remote)
                                && a.connections.get(id) == Some(&generation)
                        }) {
                            same_return(a)?;
                            // Preserve the original endpoint revision check. This
                            // grants no live slot, media read or replacement.
                            if a.endpoints.contains_key(&v.endpoint_id) {
                                add_endpoint(c, &v.endpoint_id, identity, &mut sources)?;
                            }
                            generation
                        } else {
                            terminal
                        }
                    }
                };
                sources.connections.insert(id.into(), checked_generation);
                continue;
            }
        }
        use super::private_execution::sip::{captured, Captured};
        let phone = if matches!(
            slot["source_kind"].as_str(),
            Some("initial-sip" | "private-initial-sip")
        ) {
            captured(c, slot, Some(store.runtime_epoch()), Some(&r.session_id))?
        } else {
            None
        };
        let (pid, identity, epoch, endpoint, current_generation, state, runtime) = match phone {
            Some(Captured::Mismatch) => return Err(Error::forbidden()),
            Some(call) => {
                let field = |key: &str| {
                    slot[key]
                        .as_str()
                        .map(str::to_owned)
                        .ok_or_else(Error::storage)
                };
                let (number, state) = if call == Captured::Retired {
                    (2, "retired")
                } else {
                    (1, "ready")
                };
                (
                    field("participant_id")?,
                    field("identity_id")?,
                    slot["membership_epoch"]
                        .as_u64()
                        .ok_or_else(Error::storage)?,
                    field("endpoint_id")?,
                    number,
                    state.to_string(),
                    Some(store.runtime_epoch().into()),
                )
            }
            None if slot["source_kind"] == "installed-sip" => {
                // No row names this line. The live Session says whether it is
                // still on the call, and the checks below read its rights.
                let state = if Store::recorded_sip_live(c, slot, store.runtime_epoch())? {
                    "active"
                } else {
                    "retired"
                };
                let field = |key: &str| {
                    slot[key]
                        .as_str()
                        .map(str::to_owned)
                        .ok_or_else(Error::storage)
                };
                (
                    field("participant_id")?,
                    field("identity_id")?,
                    slot["membership_epoch"]
                        .as_u64()
                        .ok_or_else(Error::storage)?,
                    field("endpoint_id")?,
                    generation,
                    state.to_owned(),
                    Some(store.runtime_epoch().into()),
                )
            }
            None => adapter_slot(c, &r.session_id, id)?,
        };
        if slot["participant_id"] != pid
            || slot["membership_epoch"] != epoch
            || sources.members.get(&pid) != Some(&(identity.clone(), epoch))
        {
            return Err(Error::forbidden());
        }
        let live = matches!(state.as_str(), "ready" | "active")
            && current_generation == generation
            && runtime.as_deref() == Some(store.runtime_epoch());
        if live {
            if slot.get("source_kind").is_some() {
                // Returning this captured private candidate closes its own
                // call; it does not restore any of its media programmes.
                let purpose =
                    if id == target.candidate && slot["source_kind"] == "private-initial-sip" {
                        crate::connection_control::private_consultation::Purpose::Presence
                    } else {
                        crate::connection_control::private_consultation::Purpose::Media
                    };
                let (readers, _) = store.sip_audience_snapshot_facts_for(
                    c,
                    slot,
                    &r.conversation_id,
                    &r.session_id,
                    purpose,
                )?;
                sources.additional_readers.extend(readers);
            } else {
                let mapping:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_offers o JOIN current_native_lifetimes l ON l.connection_id=o.connection_id AND l.generation=?3 AND l.runtime_epoch=?4 AND l.retired=0 WHERE o.connection_id=?1 AND o.runtime_connection_id=?2)",params![id,slot["runtime_connection_id"].as_str().ok_or_else(Error::storage)?,generation,store.runtime_epoch()],|v|v.get(0)).map_err(|_|Error::storage())?;
                if !mapping {
                    return Err(Error::forbidden());
                }
            }
            let member = crate::audience::member(c, &identity, &r.conversation_id, true)?;
            if member.participant_id != pid || member.membership_epoch != epoch {
                return Err(Error::forbidden());
            }
            add_endpoint(c, &endpoint, &identity, &mut sources)?;
        } else {
            let ended = if slot.get("source_kind").is_some() {
                Store::recorded_sip_departure(c, slot, store.runtime_epoch())?
            } else {
                c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_lifetimes WHERE connection_id=?1 AND generation=?2 AND runtime_epoch=?3 AND retired=1)",params![id,generation,store.runtime_epoch()],|v|v.get(0)).map_err(|_|Error::storage())?
            };
            if !ended || !matches!(state.as_str(), "retired" | "failed") {
                return Err(Error::new(
                    "not-ready",
                    "Original private context requires a current native lifetime observation",
                ));
            }
        }
        sources.connections.insert(id.into(), current_generation);
    }
    sources.returning = Some(Box::new(target));
    Ok(sources)
}
