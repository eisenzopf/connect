//! The private audience of one physical connection, answered by the owner's
//! own consultation records. The Session owner's connections have no rows to
//! join, so their media admission asks here instead of a content-floor view.
use super::*;
use crate::connection_control::private_consultation::replacement_lineage::Floor;
use crate::runtime_membership::topology::attempts::control as native_control;

impl State {
    pub(super) fn attempt(&self, id: &str) -> Option<&Arc<Attempt>> {
        self.staged
            .as_ref()
            .filter(|(thread, a)| *thread == std::thread::current().id() && a.origin.id == id)
            .map(|(_, a)| a)
            .or_else(|| self.records.get(id))
    }
    /// A prepared private graph holds its caller until the confirmed return.
    /// An uncertain or interrupted one still holds it.
    pub(super) fn holding(&self, record: &str) -> Option<bool> {
        let started = self
            .attempt(record)
            .filter(|a| a.plan.is_some())?
            .submitted();
        (!self.returned(record)).then_some(started)
    }
    /// Whether the call of a prepared consultation is closed to everybody
    /// but the consulted person. `None` as for `holding`.
    pub(super) fn closed(&self, record: &str) -> Option<bool> {
        let attempt = self.attempt(record).filter(|a| a.plan.is_some())?;
        (!self.returned(record)).then(|| attempt.closed())
    }
    /// Whether the server itself restored the call of this consultation.
    pub(super) fn ended(&self, record: &str) -> bool {
        self.attempt(record).is_some_and(|a| a.ended.is_some())
    }
    /// Whether the call is restored, by someone's return or by the server.
    pub(super) fn returned(&self, record: &str) -> bool {
        self.ended(record)
            || self
                .returning
                .get(record)
                .and_then(|id| self.attempt(id))
                .is_some_and(|r| r.applied.is_some())
    }
}

/// The decided end of a consultation whose private audience never took effect.
/// An uncertain one that did start may still be private. The journal writes
/// `preparing` only for an original that was cancelled or stopped.
pub(super) fn over(state: OperationState, started: bool) -> bool {
    (state.terminal() && state != OperationState::Completed)
        || (matches!(state, OperationState::Unknown | OperationState::Preparing) && !started)
}

/// Whether the call of this consultation goes on until the media engine
/// switches: a person on a signed device is consulted, not an AI and not a
/// phone, and the caller and everybody else whom the selection names are on
/// signed devices that this Session owns. Every other consultation closes the call when it is
/// prepared, as before. Asked once, before the commit that prepares it.
pub(super) fn closes_at_the_switch(
    c: &Connection,
    record: &str,
    session: &str,
    selection: &serde_json::Value,
) -> Result<bool> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(false);
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(false);
    };
    let primary = {
        let state = index.0.read().map_err(err)?;
        let Some(leg) = state.links.candidate(record) else {
            return Ok(false);
        };
        if leg.offer.is_none()
            || leg.sip_policy.is_some()
            || state.providers.contains_key(record)
            || state.sip.calls(record)
        {
            return Ok(false);
        }
        leg.primary.clone()
    };
    if selection.get("outside_sip").is_some() {
        return Ok(false);
    }
    let named = |value: &serde_json::Value| value["connection_id"].as_str().map(str::to_owned);
    // The consulted device is known by its own admission, read above.
    let mut devices = vec![primary];
    devices.extend(named(&selection["remote"]));
    let Some(outside) = selection["outside"].as_array() else {
        return Ok(false);
    };
    for member in outside {
        let Some(id) = named(member) else {
            return Ok(false);
        };
        devices.push(id);
    }
    // Never ask the Session's registry under the private directory.
    for id in &devices {
        if !owner.session_offers.registered(session, id)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The connection of the open private consultation that `candidate` was
/// admitted for. Its audience starts with this commit.
pub(super) fn primary(c: &Connection, record: &str) -> Result<Option<String>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    let state = index.0.read().map_err(err)?;
    Ok(state.links.candidate(record).map(|c| c.primary.clone()))
}

/// Whether this connection was admitted for a private consultation whose
/// switch has not come. Nobody is in private yet, and it is in no other call.
pub(crate) fn awaits_the_switch(owner: &InstallationOwnership, id: &str) -> Result<bool> {
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let state = writer.private_executions.0.read().map_err(err)?;
    Ok(state.links.issued_candidate(id).is_some_and(|(origin, _)| {
        !state.returned(&origin.id) && state.closed(&origin.id) != Some(true)
    }))
}

/// The only connection that may exchange media with this physical slot while
/// a private consultation holds it. `slot` names the connection and the ones
/// it replaced: a device change does not leave the private conversation.
pub(crate) fn partner(
    owner: &InstallationOwnership,
    slot: &[String],
    marked: Option<(&str, &crate::NativeMediaOrigin)>,
    consumed: Option<&str>,
) -> Result<Option<String>> {
    let Some(index) = owner.private_executions.get() else {
        return if marked.is_some() {
            Err(Error::forbidden())
        } else {
            Ok(None)
        };
    };
    let held = {
        let state = index.0.read().map_err(err)?;
        if let Some((record, source)) = marked {
            let (origin, runtime, candidate) =
                state.links.binding(record).ok_or_else(Error::forbidden)?;
            if origin.restore
                || origin.id != record
                || origin.session != source.session_id()
                || runtime != owner.runtime_epoch()
                || candidate.connection != source.connection_id()
                || candidate.participant != source.participant_id()
                || candidate.epoch != source.membership_epoch()
                || candidate.offer.is_none()
                || candidate.sip_policy.is_some()
                || state.returned(record)
                || state.providers.get(record).is_some_and(|p| p.unavailable())
            {
                return Err(Error::forbidden());
            }
            if consumed != Some(record) {
                return Ok(Some(candidate.primary.clone()));
            }
        } else if let Some(primary) = slot
            .iter()
            .find_map(|id| state.links.primary_of(id, consumed))
        {
            return Ok(Some(primary.to_owned()));
        }
        slot.iter()
            .flat_map(|id| state.links.consulted_by(id))
            .filter_map(|(record, candidate)| {
                if consumed == Some(record) {
                    return None;
                }
                let started = state.holding(record)?;
                // Until the media engine switches, the caller is still in
                // the call with everybody.
                if !state.closed(record)? {
                    return None;
                }
                Some((record.to_owned(), candidate.to_owned(), started))
            })
            .collect::<Vec<_>>()
    };
    // The two ledgers are read one after the other. Their writer takes them
    // in the opposite order, and a late answer here only refuses.
    let mut partner = None;
    for (record, candidate, started) in held {
        let over = native_control::state(owner, &record)?.is_some_and(|state| over(state, started));
        if !over && partner.replace(candidate).is_some() {
            return Err(Error::forbidden());
        }
    }
    Ok(partner)
}

/// Imported names still need their standalone proofs. For all other names,
/// including misses, the installed writer owns the complete private directory.
pub(crate) fn mounted(c: &Connection, id: &str) -> Result<bool> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(false);
    };
    let Some(writer) = owner.session_writer.get() else {
        return Ok(false);
    };
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(!writer.prior_operations.prior_private(id)
        && !writer.originals.routing.physical.prior_candidate(id)?)
}

struct Claim {
    floor: Floor,
    session: String,
    started: Option<bool>,
}

fn claims(c: &Connection, id: &str) -> Result<Vec<Claim>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    claims_by(&owner, id)
}

pub(crate) fn registration_floor(owner: &InstallationOwnership, id: &str) -> Result<Option<Floor>> {
    let mut items = claims_by(owner, id)?;
    if items.len() > 1 {
        return Err(Error::forbidden());
    }
    Ok(items.pop().map(|claim| claim.floor))
}

fn claims_by(owner: &InstallationOwnership, id: &str) -> Result<Vec<Claim>> {
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let inherited = match owner.session_offers.successor_session(id)? {
        Some(session) => owner.session_offers.private_ancestor(&session, id)?,
        None => None,
    };
    let mut claims = Vec::new();
    {
        let state = writer.private_executions.0.read().map_err(err)?;
        let mut add = |origin: &Origin, leg: &links::Candidate, started: Option<bool>| {
            claims.push(Claim {
                session: origin.session.clone(),
                started,
                floor: Floor {
                    record: origin.id.clone(),
                    partner: if started.is_some() {
                        leg.connection.clone()
                    } else {
                        leg.primary.clone()
                    },
                    candidate: started.is_none(),
                    audience: leg.audience.clone(),
                },
            });
        };
        // A reservation restricts its candidate for the whole history. Only a
        // prepared, still-unreturned attempt can restrict the public primary.
        if let Some((origin, leg)) = state.links.issued_candidate(id) {
            add(origin, leg, None);
        }
        for (record, _) in state.links.consulted_by(id) {
            if let Some(started) = state.holding(record) {
                let (origin, _, leg) = state.links.binding(record).ok_or_else(Error::forbidden)?;
                add(origin, leg, Some(started));
            }
        }
        if let Some((record, primary)) = inherited {
            let (origin, _, leg) = state.links.binding(&record).ok_or_else(Error::forbidden)?;
            if leg.primary != primary || id == primary {
                return Err(Error::forbidden());
            }
            if let Some(started) = state.holding(&record) {
                add(origin, leg, Some(started));
            }
        }
    }
    // Never acquire the control or Session locks under the private directory.
    let mut open = Vec::new();
    for mut claim in claims {
        if let Some(started) = claim.started {
            let state =
                native_control::state(owner, &claim.floor.record)?.ok_or_else(Error::forbidden)?;
            if over(state, started) {
                continue;
            }
        } else if let Some(now) = owner
            .session_offers
            .private_occupant(&claim.session, &claim.floor.partner)?
        {
            if now != claim.floor.partner {
                let (record, original) = owner
                    .session_offers
                    .private_ancestor(&claim.session, &now)?
                    .ok_or_else(Error::forbidden)?;
                if record != claim.floor.record || original != claim.floor.partner {
                    return Err(Error::forbidden());
                }
                claim.floor.partner = now;
            }
        }
        open.push(claim);
    }
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(open)
}

/// A directed handoff must account for every restriction on the slot.
/// The unscoped content reader below must continue to refuse ambiguity.
pub(crate) fn restrictions(c: &Connection, id: &str) -> Result<Vec<Floor>> {
    Ok(claims(c, id)?
        .into_iter()
        .map(|claim| claim.floor)
        .collect())
}

pub(crate) fn selection(
    c: &Connection,
    record: &str,
    runtime: &str,
    applied: bool,
) -> Result<Option<serde_json::Value>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    let plan = {
        let state = writer.private_executions.0.read().map_err(err)?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        let Some(a) = state.attempt(record) else {
            return Ok(None);
        };
        if a.origin.restore || a.runtime != runtime || (applied && a.applied.is_none()) {
            return Ok(None);
        }
        a.plan.clone()
    };
    plan.map(|p| json(&p.selection)).transpose()
}

/// Whether a consultation that took over this handoff's audience with the same
/// held remote has returned. The return leaves no closed audience behind.
pub(crate) fn returned_after(c: &Connection, remote: &str, handoff: &str) -> Result<bool> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    let state = writer.private_executions.0.read().map_err(err)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    for record in state.remotes.get(remote).into_iter().flatten() {
        if state.holding(record).is_some() {
            continue;
        }
        let Some(plan) = state.attempt(record).and_then(|a| a.plan.as_ref()) else {
            continue;
        };
        if json(&plan.selection)?["predecessor_handoff_record"] == handoff {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What Core reported when the server itself restored the call of this
/// consultation. `None` while its private audience stands.
pub(crate) fn server_end(c: &Connection, record: &str) -> Result<Option<String>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    let state = writer.private_executions.0.read().map_err(err)?;
    let a = state
        .records
        .get(record)
        .filter(|a| !a.origin.restore && a.applied.is_some())
        .ok_or_else(Error::forbidden)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(a.ended.as_ref().map(|end| end.observation.clone()))
}

pub(crate) fn content(c: &Connection, id: &str) -> Result<Option<Floor>> {
    let mut items = claims(c, id)?;
    if items.len() > 1 {
        return Err(Error::forbidden());
    }
    Ok(items.pop().map(|claim| claim.floor))
}

/// The private audience this Connection is in now. A talk that a completed
/// handoff ended is over for both of its people, whoever has the call since.
/// `content` keeps answering for it, because its media must stay refused.
pub(crate) fn open(c: &Connection, id: &str) -> Result<Option<Floor>> {
    use crate::runtime_membership::topology::attempts::occupancy::{consumed, Lookup};
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let mut open = None;
    for claim in claims_by(&owner, id)? {
        match consumed(
            c,
            owner.runtime_epoch(),
            &claim.session,
            &claim.floor.record,
        )? {
            Lookup::Mounted(true) => {}
            Lookup::Historical => return content(c, id),
            Lookup::Mounted(false) => {
                if open.replace(claim.floor).is_some() {
                    return Err(Error::forbidden());
                }
            }
        }
    }
    Ok(open)
}

/// The public primary, private candidate and held remote each exclude a
/// competing consultation. Only the same issuer's original or the exact
/// predecessor consumed by a confirmed Session handoff can release a claim.
pub(crate) fn conflicts(
    c: &Connection,
    id: &str,
    operation: &str,
    issuer: &str,
    consumed: Option<&str>,
    released: Option<&str>,
    scoped: bool,
) -> Result<bool> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let same = |record: &str| -> Result<bool> {
        let parent = native_control::parent(c, record)?.ok_or_else(Error::forbidden)?;
        Ok(parent.progress.operation == operation && parent.progress.issuer == issuer)
    };
    let direct = claims(c, id)?;
    if !scoped && direct.len() > 1 {
        return Err(Error::forbidden());
    }
    for claim in direct {
        if consumed != Some(claim.floor.record.as_str()) && !same(&claim.floor.record)? {
            return Ok(true);
        }
    }
    let held = {
        let state = writer.private_executions.0.read().map_err(err)?;
        state
            .remotes
            .get(id)
            .into_iter()
            .flatten()
            .filter_map(|record| {
                state
                    .holding(record)
                    .map(|started| (record.clone(), started))
            })
            .collect::<Vec<_>>()
    };
    let released: HashSet<String> = released
        .map(serde_json::from_str)
        .transpose()
        .map_err(err)?
        .unwrap_or_default();
    for (record, started) in held {
        if !released.contains(&record)
            && !over(
                native_control::state(&owner, &record)?.ok_or_else(Error::forbidden)?,
                started,
            )
            && !same(&record)?
        {
            return Ok(true);
        }
    }
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(false)
}
