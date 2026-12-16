//! A stream must still address the original completed offer, the current
//! physical generation, and the most recently applied credential epoch.
use super::*;
use connect_protocol::{membership::MemberView, native_streams::Intent};

/// An ICE admission pins its original direct offer, independently of later
/// stream revisions, credential refreshes and retirement. These references
/// convey no authority to dispatch media.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct IceAnchor {
    first: i64,
    ready: i64,
    preparation: String,
}

pub(in crate::transitions) fn ice(
    c: &Connection,
    id: &str,
) -> Result<(Vec<String>, i64, IceAnchor)> {
    let (resources, until) = resources(c, id)?.ok_or_else(Error::forbidden)?;
    let anchor = read(c, |s| {
        if s.active.contains_key(id) {
            return Err(conflict());
        }
        let cmd = s.records.get(id).ok_or_else(Error::forbidden)?;
        let Source::Offer { preparation, .. } = &cmd.base.source else {
            return Err(Error::forbidden());
        };
        if cmd.retired
            || cmd.record.cancel_requested
            || cmd
                .record
                .effects
                .first()
                .is_none_or(|e| e.state != EffectState::Confirmed)
        {
            return Err(Error::forbidden());
        }
        Ok(IceAnchor {
            first: cmd.first,
            ready: *s
                .media_sequence
                .get(&cmd.base.connection)
                .ok_or_else(Error::forbidden)?,
            preparation: preparation.clone(),
        })
    })?
    .ok_or_else(Error::forbidden)??;
    Ok((resources, until, anchor))
}

impl IceAnchor {
    /// Replay just this parent's signed prefix from the snapshot being
    /// restored. A running installation's maps cannot vouch for a backup.
    pub(crate) fn verify(
        &self,
        c: &Connection,
        prepared: &crate::connection_control::preparation::Preparation,
        source: &crate::protected_sdp::journal::Source,
        address: crate::protected_sdp::journal::Address,
        admission: i64,
    ) -> Result<()> {
        let b = &source.binding;
        let scope = (address.tenant, address.actor, address.conversation);
        let (sequence, origin) = prepared.journal_scope();
        if scope != origin
            || sequence <= 0
            || sequence >= self.first
            || self.first >= self.ready
            || self.ready >= admission
            || self.preparation != prepared.record
            || prepared.owner != b.owner
            || prepared.tenant != b.tenant
            || prepared.operation_id != source.parent_operation
            || prepared.runtime_connection_id != source.core_connection
            || prepared.value.generation != b.generation
            || prepared.value.participant_id != source.participant
            || prepared.value.membership_epoch != source.epoch
            || prepared.value.session_id != b.session
            || prepared.value.conversation_id != b.conversation
            || prepared.value.connection_id != b.connection
        {
            return Err(Error::storage());
        }
        let key: String = c
            .query_row(
                "SELECT cursor_key FROM installation WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(err)?;
        let mut index = Index::new(Seal::new_from_slice(key.as_bytes()).map_err(err)?);
        let subject = connect_durable::movement_ledger::session_address(
            address.tenant,
            address.actor,
            &b.parent,
        );
        let mut first = self.first;
        while first <= self.ready {
            let page = connect_durable::session_journal::native_offer_origin(
                c,
                address.tenant,
                subject,
                first,
                self.ready,
            )
            .map_err(err)?;
            let last = page.last().ok_or_else(Error::storage)?.seq;
            if last < first {
                return Err(Error::storage());
            }
            for entry in page {
                index.fold(&entry, None).map_err(err)?;
            }
            first = last.checked_add(1).ok_or_else(Error::storage)?;
        }
        let state = index.entries.get_mut().map_err(err)?;
        let cmd = state.records.get(&b.parent).ok_or_else(Error::storage)?;
        let a = &cmd.base;
        let Source::Offer {
            preparation,
            endpoint,
            core,
        } = &a.source
        else {
            return Err(Error::storage());
        };
        let intent: Value = serde_json::from_str(&a.intent).map_err(err)?;
        if cmd.scope != scope
            || cmd.first != self.first
            || state.media_sequence.get(&b.connection) != Some(&self.ready)
            || cmd.retired
            || cmd.record.cancel_requested
            || cmd.record.state != OperationState::Completed
            || cmd
                .record
                .effects
                .first()
                .is_none_or(|e| e.state != EffectState::Confirmed)
            || *preparation != self.preparation
            || *endpoint != prepared.endpoint
            || *core != source.core_connection
            || a.tenant != b.tenant
            || a.issuer != b.owner
            || a.session != b.session
            || a.conversation != b.conversation
            || a.connection != b.connection
            || a.generation != b.generation
            || a.operation != source.parent_operation
            || a.runtime != source.runtime
            || a.participant != source.participant
            || a.epoch != source.epoch
            || a.resources != source.resources
            || intent["offer"] != prepared.offer
        {
            return Err(Error::storage());
        }
        Ok(())
    }
}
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
