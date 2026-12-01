//! Initial native readiness changes only the offered connection and its attempt.
use super::*;

pub(in super::super) fn capture(
    store: &Store,
    c: &Connection,
    proof: &Arc<AuthorityGuardSet>,
    lease: &crate::NativeOfferLease,
    details: &str,
    now: i64,
) -> Result<(Key, Capture)> {
    lease.media_binding().historical(c, store)?;
    let record = lease.record_id();
    let connection = lease.connection_id();
    let effect = lease.effect_id();
    let snapshot = |table, key: &str| {
        row_snapshot(c, table, &[Value::Text(key.into())])?.ok_or_else(Error::forbidden)
    };
    let old_operation = snapshot(Table::Operations, record)?;
    let old_connection = snapshot(Table::Connections, connection)?;
    let old_effect = snapshot(Table::Effects, effect)?;
    let conversation = text(&old_operation, "conversation_id")?;
    if now >= lease.expires_at()
        || !store.authority_covers(
            proof,
            &[
                crate::AuthorityScope::conversation(conversation, crate::AuthorityMode::Read)?,
                crate::AuthorityScope::connection(connection, crate::AuthorityMode::Write)?,
            ],
        )
        || text(&old_operation, "connection_id")? != connection
        || text(&old_operation, "state")? != "preparing"
        || text(&old_connection, "state")? != "preparing"
        || text(&old_effect, "operation_record_id")? != record
        || text(&old_effect, "state")? != "submitting"
    {
        return Err(Error::forbidden());
    }

    let advance = |old: &Row, state: &str| -> Result<Row> {
        let mut next = old.clone();
        let revision = integer(old, "revision")?;
        if revision >= 9_007_199_254_740_991 {
            return Err(Error::forbidden());
        }
        next.set("revision", Value::Integer(revision + 1))?;
        next.set("state", Value::Text(state.into()))?;
        Ok(next)
    };
    let mut ready = advance(&old_connection, "ready")?;
    ready.set(
        "observed_runtime_id",
        Value::Text(store.runtime_epoch().into()),
    )?;
    ready.set("observed_at", Value::Integer(now))?;
    ready.set("readiness_json", Value::Text(details.into()))?;
    let mut confirmed = old_effect.clone();
    confirmed.set("state", Value::Text("confirmed".into()))?;
    let mut completed = advance(&old_operation, "completed")?;
    completed.set("updated_at", Value::Integer(now))?;
    completed.set("result_json", Value::Text(details.into()))?;
    let mut invalidated = completed.clone();
    for column in ["lease_owner", "lease_expires_at", "worker_runtime"] {
        invalidated.set(column, Value::Null)?;
    }
    invalidated.set(
        "worker_generation",
        Value::Integer((integer(&completed, "worker_generation")? + 1).min(9_007_199_254_740_991)),
    )?;
    let lifetime = Row::new(
        Table::NativeConnectionLifetimes,
        vec![
            Value::Text(record.into()),
            Value::Text(connection.into()),
            Value::Text(store.runtime_epoch().into()),
            Value::Integer(integer(&old_connection, "generation")?),
            Value::Integer(0),
        ],
    )?;

    Ok((
        Key {
            record: record.into(),
            phase: "initial-native-offer-ready",
            stage: Stage::Confirm,
            attempt: text(&old_operation, "lease_owner")?.into(),
            effect: effect.into(),
            expected: details.into(),
            reservation: connection.into(),
            digest: text(&old_operation, "digest")?.into(),
            runtime: store.runtime_epoch().into(),
        },
        Capture {
            rows: vec![
                Transition::new(c, Some(&old_connection), Some(&ready))?,
                Transition::new(c, Some(&old_effect), Some(&confirmed))?,
                Transition::new(c, Some(&old_operation), Some(&completed))?,
                Transition::new(c, None, Some(&lifetime))?,
                Transition::new(c, Some(&completed), Some(&invalidated))?,
            ],
            until: Some(lease.expires_at()),
        },
    ))
}
