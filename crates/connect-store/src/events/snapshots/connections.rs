//! Installed physical connections are the union of adopted slots, native
//! preparations and SIP children. The provisioning directory alone determines
//! whether their endpoint can still be disclosed. Session-owned offers and
//! replacements are merged separately by the publication owner.
use super::*;

/// Both capture and continuation derive the same physical generation. Read a
/// whole session once for capture and only the named parent for a later page.
fn current(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    session: &str,
    connection: Option<&str>,
) -> Result<Vec<ConnectionState>> {
    let index = crate::operations::application::installed(c).ok_or_else(Error::storage)?;
    if !actor.permits("session_get") {
        return Ok(Vec::new());
    }
    crate::authority_facts::used_process_state();
    // Do not enumerate every installed preparation and SIP child through a
    // virtual SQL table. Capture checks for collisions with bootstrap slots
    // once. A continuation can only address a previously captured parent.
    let mut candidates =
        crate::connection_control::preparation::snapshot_connections(c, session, connection)?;
    candidates.extend(
        crate::transitions::private_execution::sip::snapshot_connections(c, session, connection)?,
    );
    if connection.is_none() || candidates.is_empty() {
        candidates.extend(crate::authority_facts::all(
            c,
            "SELECT v.id,v.participant_id,v.membership_epoch,v.endpoint_id,
                v.generation,v.revision,v.state,v.replaces,
                json_set(v.readiness_json,'$.stream_revision',
                    connect_observed_stream_v1(v.id,v.generation,v.observed_runtime_id,
                                               json_extract(v.readiness_json,'$.stream_revision'))),
                v.observed_runtime_id,v.identity_id,v.tenant_id
         FROM main.connections v
         WHERE v.session_id=?1 AND (?2 IS NULL OR v.id=?2)",
            params![session, connection],
            |row| {
                let state: String = row.get(6)?;
                Ok((
                    ConnectionState {
                        connection_id: row.get(0)?,
                        session_id: session.to_owned(),
                        participant_id: row.get(1)?,
                        membership_epoch: row.get(2)?,
                        endpoint_id: row.get(3)?,
                        generation: row.get(4)?,
                        revision: row.get(5)?,
                        stream_revision: crate::events::stream_revision(
                            state.clone(),
                            row.get(8)?,
                            row.get(9)?,
                        )?,
                        state,
                        replaces: row.get(7)?,
                        device_id: String::new(),
                    },
                    row.get::<_, String>(10)?,
                    row.get::<_, String>(11)?,
                ))
            },
        )?);
    }
    candidates.sort_unstable_by(|a, b| a.0.connection_id.cmp(&b.0.connection_id));
    if candidates
        .windows(2)
        .any(|pair| pair[0].0.connection_id == pair[1].0.connection_id)
    {
        return Err(Error::storage());
    }
    let mut result = Vec::new();
    for (mut state, identity, tenant) in candidates {
        crate::transitions::native_command::project_connection(c, &mut state)?;
        let Some(endpoint) = index.resources.endpoint(&state.endpoint_id)? else {
            continue;
        };
        let device = &endpoint.device;
        if !endpoint.verified()
            || device.identity != identity
            || device.tenant != tenant
            || (!state.device_id.is_empty() && state.device_id != device.spec.id)
            || index.resources.device(&device.spec.id)?.as_ref() != Some(device)
        {
            continue;
        }
        state.device_id = device.spec.id.clone();
        if crate::connection_control::private_consultation::visible(c, actor, &state.connection_id)?
            && publications::visible(c, actor, cid, &state)?
        {
            result.push(state);
        }
    }
    Ok(result)
}

pub(super) fn capture(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    session: &str,
) -> Result<Vec<ConnectionState>> {
    current(c, actor, cid, session, None)
}

/// A continuation can narrow the original view, never transfer its grant to
/// a different incarnation even when the same stream name is present again.
pub(super) fn revalidate(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    old: &ConnectionState,
) -> Result<Option<ConnectionState>> {
    Ok(
        current(c, actor, cid, &old.session_id, Some(&old.connection_id))?
            .pop()
            .filter(|now| {
                now.generation == old.generation
                    && now.participant_id == old.participant_id
                    && now.membership_epoch == old.membership_epoch
                    && now.endpoint_id == old.endpoint_id
                    && now.device_id == old.device_id
            }),
    )
}
