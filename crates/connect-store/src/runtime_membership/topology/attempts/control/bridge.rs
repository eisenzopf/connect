//! SQL-only consumers (private source, exact physical generation and
//! admission checks) can join the issued facts. No rows are materialized in
//! SQLite. Ordinary original lookups go straight to the two Rust maps.
use super::*;
use rusqlite::{types::Value, Error as SqlError};

pub(in crate::runtime_membership::topology::attempts) fn register(
    c: &Connection,
    owner: &Weak<InstallationOwnership>,
) -> Result<()> {
    let names = owner.clone();
    c.create_scalar_function(
        "connect_handoff_records_v1",
        0,
        FunctionFlags::SQLITE_UTF8,
        move |_| {
            let Some(owner) = names.upgrade() else {
                return Ok("[]".to_owned());
            };
            let Some(index) = owner.memberships.2 .2 .0.get() else {
                return Ok("[]".to_owned());
            };
            let map = index.controls.read().map_err(|_| SqlError::InvalidQuery)?;
            serde_json::to_string(&map.originals.keys().collect::<Vec<_>>())
                .map_err(|_| SqlError::InvalidQuery)
        },
    )
    .map_err(err)?;
    let data = owner.clone();
    c.create_scalar_function(
        "connect_handoff_basis_v1",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(id) = ctx.get::<Option<String>>(0)? else {
                return Ok(Value::Null);
            };
            let Some(owner) = data.upgrade() else {
                return Ok(Value::Null);
            };
            let Some(index) = owner.memberships.2 .2 .0.get() else {
                return Ok(Value::Null);
            };
            let map = index.controls.read().map_err(|_| SqlError::InvalidQuery)?;
            let Some(item) = map.originals.get(&id) else {
                return Ok(Value::Null);
            };
            let a = &item.admission;
            let p = &item.progress;
            let text = |s: &String| Value::Text(s.clone());
            let int = |n: u64| Value::Integer(n as i64);
            Ok(match ctx.get::<String>(1)?.as_str() {
                "issuer" => text(&p.issuer),
                "command" => text(&p.command),
                "problem" => item
                    .problem
                    .as_ref()
                    .map_or(Value::Null, |p| Value::Text(p.to_string())),
                "tenant" => text(&a.tenant),
                "operation" => text(&p.operation),
                "state" => text(&p.state.as_str().to_owned()),
                "revision" => int(item.revision),
                "cancelled" => Value::Integer(i64::from(item.cancelled)),
                "expires" => Value::Integer(a.expires),
                "created" => Value::Integer(item.created),
                "updated" => Value::Integer(item.updated),
                "expected" => int(a.expected),
                "connection" => a.connection.as_ref().map_or(Value::Null, text),
                "digest" => text(&p.original_digest),
                "intent" => text(&a.intent),
                "conversation" => text(&p.conversation),
                "session" => text(&p.session),
                "model" => a.model.as_ref().map_or(Value::Null, |v| text(&v.1)),
                "model_digest" => a.model.as_ref().map_or(Value::Null, |v| text(&v.0)),
                "members" => Value::Text(
                    serde_json::to_string(&a.members).map_err(|_| SqlError::InvalidQuery)?,
                ),
                "connections" => Value::Text(
                    serde_json::to_string(&a.connections).map_err(|_| SqlError::InvalidQuery)?,
                ),
                _ => return Err(SqlError::InvalidQuery),
            })
        },
    )
    .map_err(err)
}

pub(in crate::runtime_membership::topology::attempts) fn install(c: &Connection) -> Result<()> {
    c.execute_batch(
        "CREATE TEMP VIEW handoff_operations AS
         SELECT record_id,tenant_id,owner_id,operation_id,command_type,conversation_id,session_id,
                connection_id,digest,intent_json,ledger_version,tombstoned,worker_generation,
                lease_owner,lease_expires_at,worker_runtime,expected_revision,state,revision,expires_at,
                created_at,updated_at,cancel_requested,result_json
           FROM private_execution_operations
         UNION ALL
         SELECT i.value,connect_handoff_basis_v1(i.value,'tenant'),connect_handoff_basis_v1(i.value,'issuer'),
                connect_handoff_basis_v1(i.value,'operation'),'session.handoff',
                connect_handoff_basis_v1(i.value,'conversation'),connect_handoff_basis_v1(i.value,'session'),
                connect_handoff_basis_v1(i.value,'connection'),connect_handoff_basis_v1(i.value,'digest'),
                connect_handoff_basis_v1(i.value,'intent'),1,0,0,NULL,NULL,NULL,
                connect_handoff_basis_v1(i.value,'expected'),connect_handoff_basis_v1(i.value,'state'),
                connect_handoff_basis_v1(i.value,'revision'),connect_handoff_basis_v1(i.value,'expires'),
                connect_handoff_basis_v1(i.value,'created'),connect_handoff_basis_v1(i.value,'updated'),
                connect_handoff_basis_v1(i.value,'cancelled'),NULL
           FROM json_each(connect_handoff_records_v1()) i
           WHERE connect_handoff_basis_v1(i.value,'command')='session.handoff';
         CREATE TEMP VIEW handoff_members AS
         SELECT operation_record_id,participant_id,identity_id,membership_epoch FROM main.operation_members
         UNION ALL
         SELECT i.value,m.key,json_extract(m.value,'$[0]'),json_extract(m.value,'$[1]')
           FROM json_each(connect_handoff_records_v1()) i,
                json_each(connect_handoff_basis_v1(i.value,'members')) m;
         CREATE TEMP VIEW handoff_connections AS
         SELECT operation_record_id,connection_id,generation FROM main.operation_connections
         UNION ALL
         SELECT i.value,m.key,m.value
           FROM json_each(connect_handoff_records_v1()) i,
                json_each(connect_handoff_basis_v1(i.value,'connections')) m;
         CREATE TEMP VIEW handoff_admissions AS
         SELECT operation_record_id,source,source_event_id,digest,data_json FROM main.operation_observations
         UNION ALL
         SELECT i.value,'native-session-owner-admission',i.value,
                connect_handoff_basis_v1(i.value,'model_digest'),connect_handoff_basis_v1(i.value,'model')
           FROM json_each(connect_handoff_records_v1()) i WHERE connect_handoff_basis_v1(i.value,'model') IS NOT NULL;"
    ).map_err(err)
}
