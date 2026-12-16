//! Metadata for the installed receive selection on one original SIP call.
use super::*;
use rusqlite::OptionalExtension;

pub(in super::super) fn capture(
    store: &Store,
    c: &Connection,
    read: &crate::InitialTelephoneMediaRead,
    participant: &str,
    recorded_at: i64,
) -> Result<(Key, Capture)> {
    let origin = read.origin();
    let required = AuthorityScope::record(origin.record_id(), crate::AuthorityMode::Write)?;
    if !store.authority_covers(read.interval(), &[required])
        || !read.current()
        || !read.is_connected()
        || !read.may_receive()
    {
        return Err(Error::forbidden());
    }
    let (key, readiness) = c
        .query_row(
            "SELECT i.attempt_id,i.effect_id,p.observation_json,i.parent_record_id,o.digest,
                json_set(conn.readiness_json,'$.stream_revision',p.after_revision)
         FROM initial_telephone_receive_projections p
         JOIN initial_telephone_operations i ON i.operation_record_id=p.operation_record_id
         JOIN operations o ON o.record_id=p.operation_record_id
         JOIN connections conn ON conn.id=o.connection_id
         WHERE p.operation_record_id=?1 AND p.participant_id=?2 AND p.recorded_at=?3
         AND i.runtime_connection_id=?4 AND i.sip_call_id=?5 AND i.attempt_runtime=?6
         AND o.command_type='connection.offer' AND o.connection_id=?7 AND o.tombstoned=0
         AND conn.observed_runtime_id=?6 AND conn.generation=1 AND conn.state IN ('active','ready')
         AND conn.participant_id=i.target_participant_id
         AND connect_observed_stream_v1(conn.id,conn.generation,conn.observed_runtime_id,json_extract(conn.readiness_json,'$.stream_revision'))=p.before_revision",
            rusqlite::params![
                origin.record_id(),
                participant,
                recorded_at,
                origin.runtime_connection_id(),
                origin.sip_call_id(),
                store.runtime_epoch(),
                origin.connection_id()
            ],
            |row| {
                Ok((
                    Key {
                        record: origin.record_id().to_owned(),
                        phase: "initial-telephone-receive-observation",
                        stage: Stage::Confirm,
                        attempt: row.get(0)?,
                        effect: row.get(1)?,
                        expected: row.get(2)?,
                        reservation: row.get(3)?,
                        digest: row.get(4)?,
                        runtime: store.runtime_epoch().to_owned(),
                    },
                    row.get::<_, String>(5)?,
                ))
            },
        )
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)?;
    let connection = row_snapshot(
        c,
        Table::Connections,
        &[Value::Text(origin.connection_id().to_owned())],
    )?
    .ok_or_else(Error::forbidden)?;
    let operation = row_snapshot(c, Table::Operations, &[Value::Text(key.record.clone())])?
        .ok_or_else(Error::forbidden)?;
    let advance = |row: &Row| -> Result<Row> {
        let previous = integer(row, "revision")?;
        if previous >= 9_007_199_254_740_991 {
            return Err(Error::forbidden());
        }
        let mut next = row.clone();
        next.set("revision", Value::Integer(previous + 1))?;
        Ok(next)
    };
    let mut updated_connection = advance(&connection)?;
    updated_connection.set("readiness_json", Value::Text(readiness))?;
    let mut updated_operation = advance(&operation)?;
    updated_operation.set("updated_at", Value::Integer(recorded_at))?;
    Ok((
        key,
        Capture {
            rows: vec![
                Transition::new(c, Some(&connection), Some(&updated_connection))?,
                Transition::new(c, Some(&operation), Some(&updated_operation))?,
            ],
            until: Some(read.expires_at()),
        },
    ))
}
