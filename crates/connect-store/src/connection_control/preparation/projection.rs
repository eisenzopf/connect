//! Adapters still resolving relationships in SQL see a read-only projection.
//! The Rust map is authoritative. The view exposes commitments only.
use super::*;
use connect_protocol::events::{EventSource, JournalData, JournalEvent};
use rusqlite::functions::FunctionFlags;

pub(crate) fn register(c: &Connection, owner: &Weak<crate::InstallationOwnership>) -> Result<()> {
    protected_sdp::capture::register(c, owner)?;
    crate::transitions::provider_sessions::journal::incoming::register(c, owner)?;
    let keys = owner.clone();
    c.create_scalar_function(
        "connect_prepared_sources_v1",
        0,
        FunctionFlags::SQLITE_UTF8,
        move |_| {
            let Some(owner) = keys.upgrade() else {
                return Ok("[]".to_owned());
            };
            let Some(bound) = owner.session_writer.get() else {
                return Ok("[]".to_owned());
            };
            crate::authority_facts::used_process_state();
            let state = bound
                .sdp
                .preparations
                .0
                .read()
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            serde_json::to_string(&state.connections.keys().collect::<Vec<_>>())
                .map_err(|_| rusqlite::Error::InvalidQuery)
        },
    )
    .map_err(io)?;
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_prepared_field_v1",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            use rusqlite::{types::Value as Sql, Error as Bad};
            let id: String = ctx.get(0)?;
            let field: String = ctx.get(1)?;
            let owner = owner.upgrade().ok_or(Bad::InvalidQuery)?;
            let bound = owner.session_writer.get().ok_or(Bad::InvalidQuery)?;
            crate::authority_facts::used_process_state();
            let state = bound
                .sdp
                .preparations
                .0
                .read()
                .map_err(|_| Bad::InvalidQuery)?;
            let d = state.connections.get(&id).ok_or(Bad::InvalidQuery)?;
            Ok(match field.as_str() {
                "session" => Sql::Text(d.value.session_id.clone()),
                "participant" => Sql::Text(d.value.participant_id.clone()),
                "epoch" => Sql::Integer(
                    d.value
                        .membership_epoch
                        .try_into()
                        .map_err(|_| Bad::InvalidQuery)?,
                ),
                "identity" => Sql::Text(d.owner.clone()),
                "tenant" => Sql::Text(d.tenant.clone()),
                "endpoint" => Sql::Text(d.endpoint.clone()),
                "runtime" => Sql::Text(d.runtime_connection_id.clone()),
                "operation" => Sql::Text(d.operation_id.clone()),
                "credential" => Sql::Text(d.credential.clone()),
                "offer" => Sql::Text(
                    crate::provisioning::canonical_json(&d.offer).map_err(|_| Bad::InvalidQuery)?,
                ),
                "at" => Sql::Integer(d.created_at),
                _ => return Err(Bad::InvalidQuery),
            })
        },
    )
    .map_err(io)?;
    c.execute_batch("CREATE TEMP VIEW IF NOT EXISTS prepared_native_connections AS
          SELECT value AS id,connect_prepared_field_v1(value,'session') AS session_id,
            connect_prepared_field_v1(value,'participant') AS participant_id,connect_prepared_field_v1(value,'epoch') AS membership_epoch,
            connect_prepared_field_v1(value,'identity') AS identity_id,connect_prepared_field_v1(value,'tenant') AS tenant_id,
            connect_prepared_field_v1(value,'endpoint') AS endpoint_id, 1 AS generation, NULL AS replaces,
            'preparing' AS state, 0 AS revision, NULL AS observed_runtime_id,
            NULL AS observed_at, NULL AS readiness_json
          FROM json_each(connect_prepared_sources_v1());
        CREATE TEMP VIEW IF NOT EXISTS prepared_native_offers AS
          SELECT value AS connection_id,connect_prepared_field_v1(value,'runtime') AS runtime_connection_id,
            connect_prepared_field_v1(value,'operation') AS operation_id,connect_prepared_field_v1(value,'credential') AS credential_id,
            connect_prepared_field_v1(value,'offer') AS offer_json,connect_prepared_field_v1(value,'at') AS created_at
          FROM json_each(connect_prepared_sources_v1());").map_err(io)
}

pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
) -> Result<Option<JournalEvent>> {
    if !actor.permits("session_get") {
        return Ok(None);
    }
    let v = installed(c).ok_or_else(Error::storage)?;
    let d = v
        .preparations
        .0
        .read()
        .map_err(io)?
        .events
        .get(&seq)
        .cloned()
        .ok_or_else(Error::storage)?;
    let value = &d.value;
    if (d.offer.get("handoff_preparation").is_some()
        && (!actor.permits("connection.offer") || !actor.permits("session.handoff")))
        || member.conversation_id != value.conversation_id
        || !member.active
        || !d.recipients.iter().any(|a| {
            a.identity == actor.identity_id
                && a.identity == member.identity_id
                && a.epoch == member.membership_epoch
                && a.participant == member.participant_id
        })
    {
        return Ok(None);
    }
    let source = match crate::audience::member(c, &d.owner, &value.conversation_id, true) {
        Ok(source) => source,
        Err(e) if e.code == "forbidden" => return Ok(None),
        Err(e) => return Err(e),
    };
    if source.participant_id != value.participant_id
        || source.membership_epoch != value.membership_epoch
    {
        return Ok(None);
    }
    match crate::audience::require_original(
        c,
        actor,
        &value.conversation_id,
        ContentKind::Session,
        &value.session_id,
    ) {
        Ok(()) => (),
        Err(e) if e.code == "forbidden" => return Ok(None),
        Err(e) => return Err(e),
    }
    let key = serde_json::to_vec(&(
        "connection-preparation/v1",
        &d.record,
        seq,
        &member.participant_id,
        member.membership_epoch,
    ))
    .map_err(io)?;
    Ok(Some(JournalEvent {
        event_id: format!("evt_{}", hex::encode(Sha256::digest(key))),
        cursor: String::new(),
        source: EventSource {
            kind: "connect-connection-preparation".into(),
            correlation_id: value.connection_id.clone(),
        },
        conversation_id: member.conversation_id.clone(),
        session_id: Some(value.session_id.clone()),
        connection_id: Some(value.connection_id.clone()),
        participant_id: Some(value.participant_id.clone()),
        operation_id: (d.owner == actor.identity_id).then(|| d.operation.clone()),
        kind: "connection_preparing".into(),
        revision: d.session_revision,
        observed_at: d.created_at,
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data: JournalData::ConnectionPrepared(value.clone()),
    }))
}
