//! Legacy predicates read individual fields of the active operation. SQLite
//! never owns a materialized copy of a new consultation or return plan.
use super::*;
use rusqlite::{functions::FunctionFlags, types::Value, Error as SqlError};
pub(crate) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    super::links::register(c, owner)?;
    super::provider::register(c, owner)?;
    super::sip::register(c, owner)?;
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_private_execution_v1",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(id) = ctx.get::<Option<String>>(0)? else {
                return Ok(Value::Null);
            };
            let Some(owner) = owner.upgrade() else {
                return Ok(Value::Null);
            };
            if !owner.current() {
                return Err(SqlError::InvalidQuery);
            }
            let Some(index) = owner.private_executions.get() else {
                return Ok(Value::Null);
            };
            crate::authority_facts::used_process_state();
            let s = index.0.read().map_err(|_| SqlError::InvalidQuery)?;
            let a = s
                .staged
                .as_ref()
                .filter(|(thread, a)| *thread == std::thread::current().id() && a.origin.id == id)
                .map(|(_, a)| a)
                .or_else(|| s.records.get(&id));
            let provider = s.providers.get(&id);
            match ctx.get::<String>(1)?.as_str() {
                "steps" if provider.is_some() => {
                    return Ok(Value::Integer(
                        (provider.map_or(0, |v| v.events.len()) + a.map_or(0, |v| v.events.len()))
                            as i64,
                    ))
                }
                "state"
                    if provider
                        .is_some_and(|p| p.state() == OperationState::Unknown || a.is_none()) =>
                {
                    return Ok(Value::Text(
                        provider
                            .ok_or(SqlError::InvalidQuery)?
                            .state()
                            .as_str()
                            .into(),
                    ))
                }
                _ => (),
            }
            let Some(a) = a else { return Ok(Value::Null) };
            let p = a.plan.as_deref();
            let t = a.target.as_deref();
            let text = |s: Option<&String>| s.cloned().map_or(Value::Null, Value::Text);
            Ok(match ctx.get::<String>(1)?.as_str() {
                "version" => Value::Integer(a.version),
                "at" => Value::Integer(a.at),
                "worker" => text(p.map(|p| &p.worker)),
                "until" => p.map_or(Value::Null, |p| Value::Integer(p.until)),
                "state" if a.uncertain && !a.switched() => Value::Text("unknown".into()),
                "state" if a.plan.is_some() => Value::Text("preparing".into()),
                "state" => Value::Null,
                "problem" => Value::Null,
                "steps" => Value::Integer(a.events.len() as i64),
                "attempt_id" => text(p.map(|p| &p.attempt)),
                "credential_id" => Value::Text(a.credential.clone()),
                "runtime_epoch" => Value::Text(a.runtime.clone()),
                "effect_id" => text(p.map(|p| &p.effect)),
                "source_expires_at" => Value::Integer(a.expires),
                "selection_json" => text(p.map(|p| &p.selection)),
                "plan_json" => text(p.map(|p| &p.plan)),
                "plan_digest" => text(p.map(|p| &p.digest)),
                "started" => Value::Integer(i64::from(a.submitted())),
                "applied_json" => text(a.applied.as_deref()),
                "decoded_audio_observed" => Value::Integer(i64::from(a.decoded)),
                "media_failure" => text(a.failure.as_ref()),
                // When the server itself gave the call back, without a return.
                "ended_at" => a
                    .ended
                    .as_ref()
                    .map_or(Value::Null, |_| Value::Integer(a.at)),
                "consultation_record_id" => text(t.map(|t| &t.source)),
                "context_selection_json" => text(t.map(|t| &t.context)),
                "audience_json" => text(t.map(|t| &t.audience)),
                "original_digest" => Value::Text(a.origin.hash.clone()),
                _ => return Err(SqlError::InvalidQuery),
            })
        },
    )
    .map_err(err)
}
pub(crate) fn install(c: &Connection) -> Result<()> {
    super::provider::install(c)?;
    super::sip::install(c)?;
    c.execute_batch(include_str!("readers.sql")).map_err(err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_fence_and_unsent_abandonment_override_a_durable_preparation() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE operations AS SELECT
          'op' record_id,'tenant' tenant_id,'owner' owner_id,'work' operation_id,'hash' digest,
          'session.consult' command_type,'room' conversation_id,'s' session_id,'c' connection_id,
          1 expected_revision,'{}' intent_json,'accepted' state,1 revision,NULL result_json,
          NULL problem_json,0 tombstoned,0 worker_generation,NULL lease_owner,NULL lease_expires_at,
          1 created_at,1 updated_at,500 expires_at,1 ledger_version,NULL worker_runtime,
          0 worker_cleanup,0 cancel_requested;
          CREATE TABLE operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,
              state,attempt,provider_ref,observation_json,submission_generation,compensates_effect_id);
          CREATE TEMP VIEW current_native_operations AS SELECT * FROM operations;
          CREATE TEMP VIEW current_native_effects AS SELECT * FROM operation_effects;").unwrap();
        c.create_scalar_function(
            "connect_private_execution_v1",
            2,
            FunctionFlags::SQLITE_UTF8,
            |ctx| {
                Ok(match ctx.get::<String>(1)?.as_str() {
                    "worker" => Value::Text("boot".into()),
                    "attempt_id" => Value::Text("issued".into()),
                    "effect_id" => Value::Text("effect".into()),
                    "until" => Value::Integer(100),
                    "state" => Value::Text("preparing".into()),
                    "started" => Value::Integer(0),
                    _ => Value::Null,
                })
            },
        )
        .unwrap();
        c.create_scalar_function(
            "connect_handoff_records_v1",
            0,
            FunctionFlags::SQLITE_UTF8,
            |_| Ok(String::from("[]")),
        )
        .unwrap();
        c.create_scalar_function(
            "connect_handoff_basis_v1",
            2,
            FunctionFlags::SQLITE_UTF8,
            |_| Ok(Value::Null),
        )
        .unwrap();
        c.create_scalar_function(
            "connect_private_calls_v1",
            1,
            FunctionFlags::SQLITE_UTF8,
            |_| Ok(String::from("[]")),
        )
        .unwrap();
        install(&c).unwrap();
        let lease = || {
            c.query_row(
                "SELECT worker_runtime,lease_expires_at FROM private_execution_operations",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .unwrap()
        };
        let effect = || {
            c.query_row(
                "SELECT state FROM issued_consultation_effects WHERE id='effect'",
                [],
                |r| r.get::<_, String>(0),
            )
            .unwrap()
        };
        assert_eq!(lease(), ("boot".into(), 100));
        assert_eq!(effect(), "prepared");
        c.execute(
            "UPDATE operations SET worker_runtime='fenced',lease_expires_at=4",
            [],
        )
        .unwrap();
        assert_eq!(lease(), ("fenced".into(), 4));
        c.execute(
            "UPDATE operations SET state='unknown',worker_runtime=NULL,lease_expires_at=NULL",
            [],
        )
        .unwrap();
        assert_eq!(effect(), "cancelled");
    }
}
