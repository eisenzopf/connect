//! Read-only projections for policy predicates still shared with uninstalled
//! stores. The command paths look up the Rust records directly by ID.
use super::*;
use rusqlite::{functions::FunctionFlags, types::Value as Sql, Error as Bad};
pub(crate) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    let data = owner.clone();
    c.create_scalar_function(
        "connect_native_rotations_v1",
        0,
        FunctionFlags::SQLITE_UTF8,
        move |_| {
            let Some(owner) = data.upgrade() else {
                return Ok("[]".to_owned());
            };
            crate::authority_facts::used_process_state();
            let Some(index) = commands(&owner) else {
                return Ok("[]".to_owned());
            };
            let rotations = index.rotations.read().map_err(|_| Bad::InvalidQuery)?;
            serde_json::to_string(&rotations.by_id).map_err(|_| Bad::InvalidQuery)
        },
    )
    .map_err(err)?;
    let data = owner.clone();
    c.create_scalar_function(
        "connect_native_ids_v1",
        1,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(owner) = data.upgrade() else {
                return Ok("[]".to_owned());
            };
            crate::authority_facts::used_process_state();
            let Some(index) = commands(&owner) else {
                return Ok("[]".to_owned());
            };
            let state = index.entries.read().map_err(|_| Bad::InvalidQuery)?;
            let kind = ctx.get::<String>(0)?;
            let keys = state
                .records
                .iter()
                .filter_map(|(k, v)| match (kind.as_str(), &v.base.source) {
                    ("all", _)
                    | ("stream", Source::Stream { .. })
                    | ("offer", Source::Offer { .. }) => Some(k),
                    ("life", Source::Offer { .. })
                        if v.record.state == OperationState::Completed =>
                    {
                        Some(k)
                    }
                    ("effect", _) if v.dispatch.is_some() => Some(k),
                    ("data", _) if v.base.data().is_some() => Some(k),
                    _ => None,
                })
                .collect::<Vec<_>>();
            serde_json::to_string(&keys).map_err(|_| Bad::InvalidQuery)
        },
    )
    .map_err(err)?;
    let data = owner.clone();
    c.create_scalar_function(
        "connect_native_field_v1",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(id) = ctx.get::<Option<String>>(0)? else {
                return Ok(Sql::Null);
            };
            let Some(owner) = data.upgrade() else {
                return Ok(Sql::Null);
            };
            crate::authority_facts::used_process_state();
            let Some(index) = commands(&owner) else {
                return Ok(Sql::Null);
            };
            let state = index.entries.read().map_err(|_| Bad::InvalidQuery)?;
            let field = ctx.get::<String>(1)?;
            let text = |v: &str| Sql::Text(v.to_owned());
            let int = |v: u64| Sql::Integer(v as i64);
            let object = |v: &Value| Sql::Text(v.to_string());
            if let Some(field) = field.strip_prefix("media.") {
                let Some(m) = state.media.get(&id) else {
                    return Ok(Sql::Null);
                };
                return Ok(match field {
                    "generation" => int(m.generation),
                    "revision" => int(m.revision),
                    "state" => text(&m.state),
                    "at" => m.at.map_or(Sql::Null, Sql::Integer),
                    "runtime" => m.runtime.as_deref().map_or(Sql::Null, text),
                    "readiness" => m.readiness.as_ref().map_or(Sql::Null, object),
                    _ => return Err(Bad::InvalidQuery),
                });
            }
            let Some(row) = state.records.get(&id) else {
                return Ok(Sql::Null);
            };
            let a = &row.base;
            let r = &row.record;
            let e = r.effects.first();
            let d = row.dispatch.as_ref();
            let worker = d.filter(|_| r.state == OperationState::Preparing);
            Ok(match field.as_str() {
                "data.message" => a.data().map_or(Sql::Null, |d| text(&d.message)),
                "data.revision" => a.data().map_or(Sql::Null, |d| int(d.revision)),
                "data.members" => match a.data() {
                    Some(d) => {
                        Sql::Text(serde_json::to_string(&d.members).map_err(|_| Bad::InvalidQuery)?)
                    }
                    None => Sql::Null,
                },
                "tenant" => text(&a.tenant),
                "owner" => text(&a.issuer),
                "operation" => text(&a.operation),
                "command" => text(&a.command),
                "conversation" => text(&a.conversation),
                "session" => text(&a.session),
                "connection" => r.connection_id.as_deref().map_or(Sql::Null, text),
                "expected" => a.expected.map_or(Sql::Null, int),
                "digest" => text(&a.digest),
                "intent" => text(&a.intent),
                "state" => text(r.state.as_str()),
                "revision" => int(r.revision),
                "created" => Sql::Integer(r.created_at),
                "updated" => Sql::Integer(r.updated_at),
                "expires" => Sql::Integer(a.expires),
                "cancelled" => int(r.cancel_requested as u64),
                "first" => Sql::Integer(row.first),
                "result" => r.result.as_ref().map_or(Sql::Null, object),
                "problem" => r.problem.as_ref().map_or(Sql::Null, object),
                "worker_generation" => {
                    int(d.is_some() as u64 + (d.is_some() && worker.is_none()) as u64)
                }
                "worker" => worker.map_or(Sql::Null, |d| text(&d.attempt)),
                "until" => worker.map_or(Sql::Null, |_| Sql::Integer(a.expires)),
                "worker_runtime" => worker.map_or(Sql::Null, |d| text(&d.runtime)),
                "generation" => int(a.generation),
                "participant" => text(&a.participant),
                "epoch" => int(a.epoch),
                "credential" => text(&a.credential),
                "key" => text(&a.key),
                "device" => text(&a.device),
                "resources" => {
                    Sql::Text(serde_json::to_string(&a.resources).map_err(|_| Bad::InvalidQuery)?)
                }
                "expiry" => Sql::Integer(a.source_expires),
                "reserve" => int(1 + a.resources.len() as u64),
                "runtime" => text(&a.runtime),
                "closed" => int(r.state.terminal() as u64),
                "retired" => int(row.retired as u64),
                "started" => int(d.is_some() as u64),
                "effect" => d.map_or(Sql::Null, |d| text(&d.effect)),
                "attempt" => d.map_or(Sql::Null, |d| text(&d.attempt)),
                "attempt_runtime" => d.map_or(Sql::Null, |d| text(&d.runtime)),
                "provider" => e.map_or(Sql::Null, |e| text(&e.provider)),
                "effect_state" => e.map_or(Sql::Null, |e| text(e.state.as_str())),
                "source" => match &a.source {
                    Source::Offer { preparation, .. } | Source::Refused { preparation, .. } => {
                        text(preparation)
                    }
                    Source::Stream { parent, .. } => text(parent),
                },
                "endpoint" => match &a.source {
                    Source::Offer { endpoint, .. } => text(endpoint),
                    _ => Sql::Null,
                },
                _ => return Err(Bad::InvalidQuery),
            })
        },
    )
    .map_err(err)
}
pub(crate) fn install(c: &Connection) -> Result<()> {
    c.execute_batch(include_str!("bridge.sql")).map_err(err)
}
