//! A stream must still address the original completed offer, the current
//! physical generation, and the most recently applied credential epoch.
use super::*;
use connect_protocol::{membership::MemberView, native_streams::Intent};
pub(crate) struct Basis {
    pub record: String,
    pub expected: Option<u64>,
    pub offer: String,
    pub endpoint: String,
    pub operation: String,
    pub resources: Vec<String>,
    pub revision: u64,
}
pub(crate) fn stream(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    member: &MemberView,
    device: &str,
    key: &str,
    wire: &Intent,
) -> Result<Option<Basis>> {
    let Some(prepared) = crate::connection_control::preparation::get(c, &wire.connection_id)?
    else {
        return Ok(None);
    };
    let (cmd, media) = read(c, |state| {
        let m = state.media.get(&wire.connection_id)?;
        Some((state.records.get(&m.parent)?.clone(), m.clone()))
    })?
    .flatten()
    .ok_or_else(Error::forbidden)?;
    let a = &cmd.base;
    let Source::Offer {
        preparation,
        endpoint,
        core,
    } = &a.source
    else {
        return Err(Error::forbidden());
    };
    if cmd.retired
        || cmd.record.cancel_requested
        || cmd.record.state != OperationState::Completed
        || cmd
            .record
            .effects
            .first()
            .is_none_or(|e| e.state != EffectState::Confirmed)
        || a.issuer != actor.identity_id
        || a.session != wire.session_id
        || a.conversation != wire.conversation_id
        || a.connection != wire.connection_id
        || a.participant != member.participant_id
        || a.epoch != member.membership_epoch
        || a.runtime != store.runtime_epoch()
        || media.runtime.as_ref() != Some(&a.runtime)
        || !matches!(media.state.as_str(), "ready" | "active")
        || media.generation != a.generation
        || prepared.owner != a.issuer
        || prepared.tenant != a.tenant
        || prepared.record != *preparation
        || prepared.operation_id != a.operation
        || prepared.runtime_connection_id != *core
        || prepared.endpoint != *endpoint
    {
        return Err(Error::forbidden());
    }
    let (applied, pending) = epochs::current(c, &media.parent)?;
    if pending.is_some_and(|v| v.started) {
        return Err(Error::forbidden());
    }
    let permitted = match applied {
        Some(binding) => {
            binding.runtime_epoch == a.runtime
                && binding.source_expires_at > crate::now()
                && binding.device_id == device
                && binding.key_id == key
                && binding.credential_id == actor.credential_id
        }
        None => {
            a.source_expires > crate::now()
                && a.device == device
                && a.key == key
                && a.credential == actor.credential_id
        }
    };
    if !permitted {
        return Err(Error::forbidden());
    }
    let base = media
        .readiness
        .as_ref()
        .and_then(|v| v["stream_revision"].as_u64())
        .ok_or_else(Error::storage)?;
    let revision = crate::runtime_membership::topology::attempts::media::revision(
        c,
        &wire.connection_id,
        a.generation,
        &a.runtime,
        base,
    )?;
    Ok(Some(Basis {
        record: cmd.record.record_id.clone(),
        expected: a.expected,
        offer: prepared.offer.to_string(),
        endpoint: endpoint.clone(),
        operation: a.operation.clone(),
        resources: a.resources.clone(),
        revision,
    }))
}
pub(in crate::transitions) fn resources(
    c: &Connection,
    id: &str,
) -> Result<Option<(Vec<String>, i64)>> {
    let Some(cmd) = get(c, id)? else {
        return Ok(None);
    };
    let (applied, pending) = epochs::current(c, id)?;
    if cmd.retired
        || cmd.record.state != OperationState::Completed
        || !matches!(cmd.base.source, Source::Offer { .. })
        || pending.is_some_and(|v| v.started)
    {
        return Err(Error::forbidden());
    }
    Ok(Some((
        cmd.base.resources.clone(),
        applied.map_or(cmd.base.source_expires, |v| v.source_expires_at),
    )))
}
