//! Older scoped queries use connection-local read-only relations backed by
//! this installation's changes. They store no rows or query results. A lookup
//! within a conversation enumerates its own changes only, and never re-enters
//! SQL in the callback. Direct authority readers use the Rust directory.
use super::*;
use rusqlite::functions::FunctionFlags;
use std::sync::Weak;

fn unavailable() -> rusqlite::Error {
    rusqlite::Error::UserFunctionError(Box::new(std::io::Error::other(
        "Membership generation unavailable",
    )))
}
pub(crate) fn register_bindings(
    c: &Connection,
    installation: &Weak<crate::InstallationOwnership>,
) -> Result<()> {
    // Offline administration has no installed runtime. A formerly live
    // installation that loses its owner must fail closed instead.
    let offline = Weak::ptr_eq(installation, &Weak::new());
    // The ordered journal writer registers these bindings without the
    // identity projections. NULL means no directory is installed.
    let owner = installation.clone();
    c.create_scalar_function(
        "connect_journal_identity_v1",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            if offline {
                return Ok(None::<bool>);
            }
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            let Some(identities) = owner.identities.get() else {
                return Ok(None);
            };
            crate::authority_facts::used_process_state();
            identities
                .contains(
                    &ctx.get::<String>(0)?,
                    ctx.get::<Option<String>>(1)?.as_deref(),
                )
                .map(Some)
                .map_err(|_| unavailable())
        },
    )
    .map_err(storage)?;
    let owner = installation.clone();
    // Historical SQL adapters enumerate names only. A point lookup must
    // never serialize metadata and grant history for other Conversations.
    c.create_scalar_function(
        "connect_openings_v1",
        0,
        FunctionFlags::SQLITE_UTF8,
        move |_| {
            if offline {
                return Ok("[]".to_owned());
            }
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            let Some(writer) = owner.session_writer.get() else {
                return Ok("[]".to_owned());
            };
            crate::authority_facts::used_process_state();
            let state = writer.grants.0.read().map_err(|_| unavailable())?;
            let entries = state
                .rooms
                .iter()
                .filter_map(|(cid, r)| r.parent.as_ref().filter(|p| p.journal).map(|_| cid))
                .collect::<Vec<_>>();
            serde_json::to_string(&entries).map_err(|_| unavailable())
        },
    )
    .map_err(storage)?;
    let owner = installation.clone();
    c.create_scalar_function(
        "connect_room_column_v1",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            use rusqlite::types::Value;
            if offline {
                return Ok(Value::Null);
            }
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            let Some(writer) = owner.session_writer.get() else {
                return Ok(Value::Null);
            };
            crate::authority_facts::used_process_state();
            let state = writer.grants.0.read().map_err(|_| unavailable())?;
            let id = ctx.get::<String>(0)?;
            let Some(info) = state.rooms.get(&id).and_then(|r| r.parent.as_ref()) else {
                return Ok(Value::Null);
            };
            Ok(match ctx.get::<i64>(1)? {
                1 => Value::Integer(info.key),
                2 => Value::Text(info.tenant.clone()),
                3 => Value::Text(info.policy.clone()),
                4 => Value::Integer(info.created),
                5 => info.idle.map_or(Value::Null, |n| Value::Integer(n as i64)),
                6 => info.metadata.clone().map_or(Value::Null, Value::Text),
                7 => info.creator.clone().map_or(Value::Null, Value::Text),
                8 => Value::Integer(info.closed.into()),
                9 => Value::Integer(info.revision as i64),
                10 => info.closed_at.map_or(Value::Null, Value::Integer),
                11 => info
                    .reason_code
                    .map_or(Value::Null, |n| Value::Integer(n as i64)),
                12 => info.reason.clone().map_or(Value::Null, Value::Text),
                _ => return Err(unavailable()),
            })
        },
    )
    .map_err(storage)?;
    let owner = installation.clone();
    c.create_scalar_function(
        "connect_connection_parent_v161",
        3,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            if offline {
                return Ok(true);
            }
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            let Some(writer) = owner.session_writer.get() else {
                return Ok(true);
            };
            crate::authority_facts::used_process_state();
            let sid = ctx.get::<String>(0)?;
            let id = ctx.get::<String>(1)?;
            let physical = ctx.get::<Option<String>>(2)?;
            let room = {
                let state = writer.grants.0.read().map_err(|_| unavailable())?;
                state
                    .participants
                    .get(&id)
                    .map(|(room, _)| room.clone())
                    .or(physical)
            };
            let Some(room) = room else { return Ok(false) };
            owner
                .memberships
                .session_access(&room, &sid, None)
                .map(|v| v.is_some())
                .map_err(|_| unavailable())
        },
    )
    .map_err(storage)?;
    let owner = installation.clone();
    c.create_scalar_function(
        "connect_participant_binding_v161",
        5,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            if offline {
                return Ok(None::<bool>);
            }
            let id = ctx.get::<String>(0)?;
            let conversation = ctx.get::<Option<String>>(1)?;
            let identity = ctx.get::<Option<String>>(2)?;
            let epoch = ctx.get::<Option<u64>>(3)?;
            let history = ctx.get::<bool>(4)?;
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            let Some(writer) = owner.session_writer.get() else {
                return Ok(None);
            };
            crate::authority_facts::used_process_state();
            let state = writer.grants.0.read().map_err(|_| unavailable())?;
            let Some((room, subject)) = state.participants.get(&id) else {
                return Ok(None);
            };
            let m = &state
                .rooms
                .get(room)
                .and_then(|r| r.members.get(subject))
                .ok_or_else(unavailable)?
                .member;
            Ok(Some(
                m.participant_id == id
                    && m.identity_id == *subject
                    && m.conversation_id == *room
                    && conversation.as_ref().is_none_or(|v| v == room)
                    && identity.as_ref().is_none_or(|v| v == subject)
                    && epoch.is_none_or(|v| {
                        v > 0 && (v == m.membership_epoch || history && v < m.membership_epoch)
                    }),
            ))
        },
    )
    .map_err(storage)?;
    let owner = installation.clone();
    c.create_scalar_function(
        "connect_grant_covered",
        3,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let cid = ctx.get::<String>(0)?;
            let kind = ctx.get::<i64>(1)?;
            let key = ctx.get::<String>(2)?;
            if offline {
                return Ok(false);
            }
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            let Some(writer) = owner.session_writer.get() else {
                return Ok(false);
            };
            crate::authority_facts::used_process_state();
            let state = writer.grants.0.read().map_err(|_| unavailable())?;
            let Some(room) = state.rooms.get(&cid) else {
                return Ok(false);
            };
            match kind {
                1 => Ok(room.members.contains_key(&key)),
                2 => Ok(room.invites.contains_key(&key)),
                3 => Ok(room.shares.contains_key(&key)),
                _ => Err(unavailable()),
            }
        },
    )
    .map_err(storage)?;
    let owner = installation.clone();
    c.create_scalar_function(
        "connect_grant_changes",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let cid = ctx.get::<String>(0)?;
            let kind = ctx.get::<i64>(1)?;
            if offline {
                return Ok("[]".to_owned());
            }
            let owner = owner
                .upgrade()
                .filter(|o| o.current())
                .ok_or_else(unavailable)?;
            let Some(writer) = owner.session_writer.get() else {
                return Ok("[]".to_owned());
            };
            crate::authority_facts::used_process_state();
            let state = writer.grants.0.read().map_err(|_| unavailable())?;
            let Some(room) = state.rooms.get(&cid) else {
                return Ok("[]".to_owned());
            };
            match kind {
                1 => serde_json::to_string(&room.members),
                2 => serde_json::to_string(&room.invites),
                3 => serde_json::to_string(&room.shares),
                _ => return Err(unavailable()),
            }
            .map_err(|_| unavailable())
        },
    )
    .map_err(storage)?;
    Ok(())
}
pub(crate) fn register(
    c: &Connection,
    installation: &Weak<crate::InstallationOwnership>,
) -> Result<()> {
    register_bindings(c, installation)?;
    c.execute_batch(include_str!("projections.sql"))
        .map_err(storage)
}
