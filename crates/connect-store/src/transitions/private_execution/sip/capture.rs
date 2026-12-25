//! Historical SIP evidence for a consultation and its Return. A live
//! observation supplies no admission right. In particular a revoked reader
//! is never evidence that the adapter has ended the call.
use super::*;

impl Directory {
    /// Physical custody only. Controller and reader permissions cannot
    /// establish or terminate the original connection.
    fn ready_for(
        &self,
        phone: &crate::InitialTelephoneMediaOrigin,
        runtime: &str,
    ) -> Option<&Arc<Child>> {
        let parent = self.records.get(phone.record_id())?;
        let call = self.children.get(parent)?;
        (call.runtime == runtime
            && call.name == phone.connection_id()
            && call.start.record == phone.record_id()
            && &call.start.source == phone.source()
            && call.core.as_deref() == Some(phone.runtime_connection_id())
            && call.call.as_deref() == Some(phone.sip_call_id())
            && call.ready.is_some()
            && !call.gone()
            && call.accepted
            && call.state == OperationState::Completed)
            .then_some(call)
    }
}

/// Read only the exact signed telephone child. A missing mounted call
/// cannot borrow a prior installation's observation.
fn ready_call(
    c: &Connection,
    phone: &crate::InitialTelephoneMediaOrigin,
) -> Result<Option<Arc<Child>>> {
    let Some(names) = crate::operations::application::history::installed(c)? else {
        return Ok(None);
    };
    if names.prior_connection(phone.connection_id()) {
        return Ok(None);
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let call = read(c, |dir| {
        dir.ready_for(phone, owner.runtime_epoch()).cloned()
    })?
    .ok_or_else(Error::forbidden)?;
    Ok(Some(call))
}

pub(crate) fn ready_replay(
    c: &Connection,
    phone: &crate::InitialTelephoneMediaOrigin,
    encoded: &str,
) -> Result<Option<bool>> {
    Ok(ready_call(c, phone)?.map(|call| call.connected.as_deref() == Some(encoded)))
}

/// Capacity pressure inspects only this Store's bounded private registry,
/// under one committed call snapshot. Imported observations remain under
/// their original cleanup owner until its explicit settlement removes them.
pub(crate) fn retain_ready_origins(
    c: &Connection,
    origins: &mut std::collections::BTreeMap<String, Arc<crate::InitialTelephoneMediaOrigin>>,
) -> Result<bool> {
    let Some(names) = crate::operations::application::history::installed(c)? else {
        return Ok(false);
    };
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    read(c, |dir| {
        origins.retain(|id, phone| {
            id == phone.connection_id()
                && phone.source().is_private_candidate()
                && (names.prior_connection(id)
                    || dir.ready_for(phone, owner.runtime_epoch()).is_some())
        });
        Some(true)
    })?
    .ok_or_else(Error::forbidden)
}

/// Resolve the receiver generation that the physical planner is comparing.
/// Only the ready baseline and a change for the same runtime may contribute.
pub(crate) fn receiver_revision(
    c: &Connection,
    phone: &crate::InitialTelephoneMediaOrigin,
) -> Result<Option<u64>> {
    let Some(call) = ready_call(c, phone)? else {
        return Ok(None);
    };
    let base = json(call.connected.as_deref().ok_or_else(Error::storage)?)?["stream_revision"]
        .as_u64()
        .ok_or_else(Error::storage)?;
    media::revision(c, &call.name, 1, &call.runtime, base).map(Some)
}

/// A call can already be signalled while its connected evidence is pending.
/// Match the exact attempt without treating that state as media readiness.
pub(crate) fn submitted(
    c: &Connection,
    record: &str,
    connection: &str,
    runtime: &str,
    core: &str,
    call: &str,
) -> Result<Option<bool>> {
    let Some(names) = crate::operations::application::history::installed(c)? else {
        return Ok(None);
    };
    if names.prior_connection(connection) {
        return Ok(None);
    }
    let confirmed = read(c, |directory| {
        let child = directory.children.get(directory.records.get(record)?)?;
        Some(
            child.start.record == record
                && child.name == connection
                && child.runtime == runtime
                && child.effect.is_some()
                && child.core.as_deref() == Some(core)
                && child.call.as_deref() == Some(call),
        )
    })?;
    Ok(Some(confirmed.unwrap_or(false)))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Captured {
    Live { revision: u64 },
    Retired,
    Mismatch,
}

/// Only an imported connection or an unmounted owner may consult the adapter.
/// Resolve the original record first. Neither a stale call ID nor an absent
/// child can cause a second lookup under another identity.
pub(crate) fn captured(
    c: &Connection,
    port: &Value,
    runtime: Option<&str>,
    session: Option<&str>,
) -> Result<Option<Captured>> {
    let Some(names) = crate::operations::application::history::installed(c)? else {
        return Ok(None);
    };
    let connection = port["connection_id"].as_str().ok_or_else(Error::storage)?;
    if names.prior_connection(connection) {
        return Ok(None);
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let state = index.0.read().map_err(err)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let record = port["record_id"].as_str().ok_or_else(Error::storage)?;
    let Some(parent) = state.sip.records.get(record) else {
        return Ok(Some(Captured::Mismatch));
    };
    let child = state.sip.children.get(parent).ok_or_else(Error::storage)?;
    let start = &child.start;
    let source = &start.source;
    let (Some(core), Some(call), Some(answer), Some(connected)) =
        (&child.core, &child.call, &child.answer, &child.connected)
    else {
        return Ok(Some(Captured::Mismatch));
    };
    let answer = json(answer)?;
    let connected = json(connected)?;
    let matches_parent = match (&source.parent, &start.public) {
        (InitialTelephoneParent::Invitation { .. }, Some(invite)) => {
            port["source_kind"] == "initial-sip"
                && port.get("consultation_record_id").is_none()
                && invite.connection == connection
                && invite.runtime == child.runtime
                && child.acceptance.is_some()
                && connected.get("private_audio").is_none()
        }
        (
            InitialTelephoneParent::Consultation {
                record_id,
                connection_id,
            },
            None,
        ) => {
            record_id == parent
                && connection_id == connection
                && port["source_kind"] == "private-initial-sip"
                && port["consultation_record_id"] == *parent
                && child.acceptance.is_none()
                && connected["private_audio"] == true
                && connected["private_consultation_record_id"] == *parent
                && connected["runtime_connection_id"] == *core
                && connected["call_id"] == *call
                && connected["stream_revision"] == 2
                && state
                    .links
                    .binding(parent)
                    .is_some_and(|(origin, epoch, leg)| {
                        !origin.restore
                            && origin.id == *parent
                            && origin.session == source.session_id
                            && epoch == child.runtime
                            && leg.offer.is_none()
                            && leg.sip_policy.is_some()
                            && leg.connection == connection
                            && leg.endpoint == source.endpoint_id
                            && leg.revision == source.endpoint_revision
                            && leg.device == source.device_id
                            && leg.participant == source.target.participant_id
                            && leg.epoch == source.target.membership_epoch
                    })
        }
        _ => false,
    };
    if !matches_parent
        || state.sip.discarded.contains(parent)
        || start.record != record
        || child.name != connection
        || runtime.is_some_and(|epoch| epoch != child.runtime)
        || session.is_some_and(|sid| sid != source.session_id)
        || child.state != OperationState::Completed
        || child.cancelled
        || child.attempt.is_none()
        || child.effect.is_none()
        || child.answered.is_none()
        || !child.accepted
        || child.ready.is_none()
        || port["generation"] != 1
        || port["runtime_connection_id"] != *core
        || port["sip_call_id"] != *call
        || port["participant_id"] != source.target.participant_id
        || port["membership_epoch"] != source.target.membership_epoch
        || port["identity_id"] != source.target.identity_id
        || port["endpoint_id"] != source.endpoint_id
        || port["endpoint_revision"] != source.endpoint_revision
        || port["device_id"] != source.device_id
        || port["endpoint_credential_id"] != start.policy.endpoint_credential_id
        || port["route_credential_id"] != start.policy.route_credential_id
        || port["route_owner_id"] != source.route_owner_id
        || answer["runtime_connection_id"] != *core
        || answer["call_id"] != *call
        || connected["connection_id"] != connection
        || connected["generation"] != 1
        || connected["participant_id"] != source.target.participant_id
        || connected["membership_epoch"] != source.target.membership_epoch
        || connected["endpoint_id"] != source.endpoint_id
        || connected["device_id"] != source.device_id
    {
        return Ok(Some(Captured::Mismatch));
    }
    // A release ends this installation's connection, as a retirement does. A
    // consultation can then still return. It claims nothing of the far end.
    let result = match (&child.retired, &child.closure) {
        (None, None) if child.released.is_some() => Captured::Retired,
        (None, None) => Captured::Live {
            revision: connected["stream_revision"]
                .as_u64()
                .ok_or_else(Error::storage)?,
        },
        (Some(_), Some(closure)) => {
            let ended = json(closure)?;
            if ended["kind"] == "owned-runtime-absent"
                && ended["generation"] == 1
                && ended["runtime_connection_id"] == *core
                && ended["call_id"] == *call
            {
                Captured::Retired
            } else {
                Captured::Mismatch
            }
        }
        _ => Captured::Mismatch,
    };
    Ok(Some(result))
}
