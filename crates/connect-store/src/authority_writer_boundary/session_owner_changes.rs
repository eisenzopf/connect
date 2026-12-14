//! Dependencies of a warm, Session-owned handoff beyond an already-installed RTP route.
//! Installed on the primary writer under the ownership-transfer transaction. AFTER
//! triggers avoid phantom insert notifications from ON CONFLICT DO NOTHING.
//! The existing commit hook serializes invalidation against physical publication.
//! A queued SQL notification is a revocation signal, never a grant of authority.
use super::*;

/// TEMP triggers are connection-local. Ownership transfer requires registration
/// of every live primary used by the installation. Persistently guarded tables
/// reject uncoordinated writers.
pub(crate) fn install_session_owner_triggers(connection: &Connection) -> Result<()> {
    super::session_owner_commit::install(connection)?;
    let mut sql = String::new();
    let mut trigger = |name: &str, event: &str, table: &str, predicate: &str, select: &str| {
        let receipt = super::session_owner_commit::extra(select);
        sql.push_str(&format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_owner_{name}
             AFTER {event} ON main.{table} WHEN {predicate} BEGIN {select}; {receipt} END;\n"
        ));
    };
    let change = super::route_changes::CHANGE;
    // A new physical attachment can enter the Session even though its ID was
    // absent from every per-origin watch set at ownership transfer.
    for (event, row) in [("insert", "NEW"), ("delete", "OLD")] {
        let mutate_session = format!("SELECT {change}('owner-session',{row}.session_id,NULL)");
        trigger(
            &format!("connection_{event}"),
            event,
            "connections",
            "1",
            &mutate_session,
        );
        trigger(
            &format!("membership_{event}"),
            event,
            "session_participants",
            "1",
            &mutate_session,
        );
        trigger(
            &format!("lifetime_{event}"),
            event,
            "native_connection_lifetimes",
            "1",
            &format!(
                "SELECT {change}('owner-session',session_id,NULL) FROM connections WHERE id={row}.connection_id"
            ),
        );
        trigger(
            &format!("private_leg_{event}"),
            event,
            "native_consultation_legs",
            "1",
            &format!("SELECT {change}('owner-connection',{row}.connection_id,NULL)"),
        );
    }
    let session = format!("SELECT {change}('owner-session',NEW.session_id,NULL)");
    trigger(
        "connection_membership",
        "UPDATE OF state, generation, observed_runtime_id",
        "connections",
        // A generation or physical binding change already requires a
        // refresh. Classify states only for a same-binding state change.
        "OLD.generation IS NOT NEW.generation OR OLD.observed_runtime_id IS NOT NEW.observed_runtime_id
         OR (OLD.state IS NOT NEW.state AND
             ((OLD.state IN ('ready','active')) != (NEW.state IN ('ready','active'))
               OR (OLD.state='held') != (NEW.state='held')))",
        &session,
    );
    trigger(
        "lifetime_state",
        "UPDATE OF retired,generation,runtime_epoch",
        "native_connection_lifetimes",
        "OLD.retired IS NOT NEW.retired OR OLD.generation IS NOT NEW.generation OR OLD.runtime_epoch IS NOT NEW.runtime_epoch",
        &format!(
            "SELECT {change}('owner-session',session_id,NULL) FROM connections WHERE id=NEW.connection_id"
        ),
    );
    trigger(
        "endpoint_revision",
        "UPDATE OF revision",
        "endpoints",
        "OLD.revision IS NOT NEW.revision",
        &format!("SELECT {change}('owner-endpoint',NEW.id,NULL)"),
    );
    trigger(
        "stream_revision",
        "UPDATE OF readiness_json",
        "connections",
        "json_extract(OLD.readiness_json,'$.stream_revision') IS NOT json_extract(NEW.readiness_json,'$.stream_revision')",
        &format!("SELECT {change}('owner-connection',NEW.id,NULL)"),
    );
    trigger(
        "topology",
        "UPDATE OF topology_revision",
        "sessions",
        "OLD.topology_revision IS NOT NEW.topology_revision",
        &format!("SELECT {change}('owner-session',NEW.id,NULL)"),
    );
    trigger(
        "cancel",
        "UPDATE",
        "operations",
        "NEW.command_type='session.handoff' AND (OLD.cancel_requested IS NOT NEW.cancel_requested OR OLD.expires_at IS NOT NEW.expires_at OR OLD.tombstoned IS NOT NEW.tombstoned OR (OLD.state IS NOT NEW.state AND NEW.state IN ('cancelled','failed','unknown','interrupted')))",
        &format!("SELECT {change}('owner-operation',NEW.record_id,NULL)"),
    );
    trigger(
        "original_deleted",
        "DELETE",
        "operations",
        "OLD.command_type='session.handoff'",
        &format!("SELECT {change}('owner-operation',OLD.record_id,NULL)"),
    );
    for table in [
        "native_consultation_attempts",
        "native_consultation_returns",
        "native_replacements",
        "native_handoffs",
    ] {
        trigger(
            &format!("movement_{table}"),
            "INSERT",
            table,
            "1",
            &format!(
                "SELECT {change}('owner-move',session_id,NEW.operation_record_id) FROM operations WHERE record_id=NEW.operation_record_id AND session_id IS NOT NULL"
            ),
        );
    }
    // The audience owner is a separate source from its recipient rows.
    // Include both names when a writer moves or reclassifies an existing row.
    for (event, row) in [
        ("insert", "NEW"),
        ("delete", "OLD"),
        ("update", "OLD"),
        ("update", "NEW"),
    ] {
        sql.push_str(&format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_membership_owner_{event}_{row}
            AFTER {event} ON main.audience_resources WHEN {row}.kind='session'
            BEGIN SELECT {change}('session-audience',{row}.id,NULL); END;
            CREATE TEMP TRIGGER IF NOT EXISTS connect_membership_presence_{event}_{row}
            AFTER {event} ON main.session_connected_presence
            BEGIN SELECT {change}('session-presence',{row}.session_id,NULL); END;"
        ));
    }

    // A new offer needs additive changes too. They do not withdraw an
    // established codec, route, or peer grant. Coalesce by Session at commit.
    sql.push_str(&format!(
        "CREATE TEMP TRIGGER IF NOT EXISTS connect_session_projection
        AFTER UPDATE OF state,state_revision,topology_revision,updated_at,ended_reason,media ON main.sessions
        WHEN OLD.state IS NOT NEW.state OR OLD.state_revision IS NOT NEW.state_revision
          OR OLD.topology_revision IS NOT NEW.topology_revision OR OLD.updated_at IS NOT NEW.updated_at
          OR OLD.ended_reason IS NOT NEW.ended_reason OR OLD.media IS NOT NEW.media
        BEGIN SELECT {change}(CASE
          WHEN OLD.state IN ('accepted','ready','active')
           AND (OLD.state IS NEW.state OR NEW.state='active')
           AND OLD.topology_revision IS NEW.topology_revision
           AND OLD.ended_reason IS NEW.ended_reason AND OLD.media IS NEW.media
          THEN 'session-observation' ELSE 'session-view' END,NEW.id,NULL); END;
        CREATE TEMP TRIGGER IF NOT EXISTS connect_room_projection
        AFTER UPDATE OF revision ON main.conversations WHEN OLD.revision IS NOT NEW.revision
        BEGIN SELECT {change}('conversation-view',NEW.id,NULL); END;
        "
    ));
    for (table, fields) in [
        ("main_sessions", &["session_id", "conversation_id"][..]),
        (
            "session_control",
            &[
                "session_id",
                "conversation_id",
                "intent",
                "capabilities_json",
                "codec_preferences_json",
            ][..],
        ),
        (
            "session_presence_capabilities",
            &[
                "session_id",
                "participant_id",
                "membership_epoch",
                "capabilities_json",
            ][..],
        ),
        (
            "session_reconnect_boundaries",
            &["session_id", "deadline_millis"][..],
        ),
    ] {
        let changes = fields
            .iter()
            .map(|name| format!("OLD.{name} IS NOT NEW.{name}"))
            .collect::<Vec<_>>()
            .join(" OR ");

        for (event, row) in [
            ("insert", "NEW"),
            ("delete", "OLD"),
            ("update", "OLD"),
            ("update", "NEW"),
        ] {
            let condition = match (event, row) {
                ("update", "OLD") => "OLD.session_id IS NOT NEW.session_id",
                ("update", "NEW") => changes.as_str(),
                _ => "1",
            };
            sql.push_str(&format!(
                "CREATE TEMP TRIGGER IF NOT EXISTS connect_{table}_projection_{event}_{row}
                AFTER {event} ON main.{table} WHEN {condition}
                BEGIN SELECT {change}('session-view',{row}.session_id,NULL); END;"
            ));
        }
    }
    connection.execute_batch(&sql).map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_session_owner_change_set_is_selective_and_records_the_competing_original() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("
            CREATE TABLE connections(id TEXT PRIMARY KEY,session_id,state,generation,observed_runtime_id,readiness_json);
            CREATE TABLE endpoints(id TEXT PRIMARY KEY,revision);
            INSERT INTO endpoints VALUES('e',1);
            CREATE TABLE sessions(id TEXT PRIMARY KEY,topology_revision,state,state_revision,updated_at,ended_reason,media);
            CREATE TABLE audience_resources(kind,id);
            CREATE TABLE session_connected_presence(session_id);
            CREATE TABLE session_presence_capabilities(session_id,participant_id,membership_epoch,capabilities_json);
            CREATE TABLE session_reconnect_boundaries(session_id,deadline_millis);
            CREATE TABLE main_sessions(session_id,conversation_id);
            CREATE TABLE session_control(session_id,conversation_id,intent,capabilities_json,codec_preferences_json);
            CREATE TABLE conversations(id,revision);
            CREATE TABLE session_participants(session_id,participant_id);
            CREATE TABLE native_connection_lifetimes(connection_id,retired,generation,runtime_epoch);
            CREATE TABLE native_consultation_legs(connection_id);
            CREATE TABLE operations(record_id TEXT PRIMARY KEY,session_id,command_type,cancel_requested,expires_at,tombstoned,state);
            CREATE TABLE native_consultation_attempts(operation_record_id);
            CREATE TABLE native_consultation_returns(operation_record_id);
            CREATE TABLE native_replacements(operation_record_id);
            CREATE TABLE native_handoffs(operation_record_id);
            INSERT INTO sessions(id,topology_revision) VALUES('s',1),('other',1);
            INSERT INTO connections VALUES('a','s','ready',1,'epoch','{\"stream_revision\":1}');
            INSERT INTO operations VALUES('orig','s','session.handoff',0,30,0,'accepted');
        ").unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = seen.clone();
        c.create_scalar_function(
            super::super::route_changes::CHANGE,
            3,
            FunctionFlags::SQLITE_UTF8,
            move |cx| {
                let key = cx.get::<String>(0)?;
                let id = cx.get::<String>(1)?;
                let record = cx.get::<Option<String>>(2)?;
                sink.lock().unwrap().push((key, id, record));
                Ok(1_i64)
            },
        )
        .unwrap();
        c.execute_batch("CREATE TEMP TABLE connect_owner_committed(token INTEGER PRIMARY KEY);")
            .unwrap();
        c.create_scalar_function(
            "connect_live_session_change_token_v1",
            3,
            FunctionFlags::SQLITE_UTF8,
            |_| Ok(None::<i64>),
        )
        .unwrap();
        install_session_owner_triggers(&c).unwrap();
        install_session_owner_triggers(&c).unwrap();
        c.execute_batch("
            INSERT OR IGNORE INTO connections SELECT * FROM connections WHERE id='a';
            UPDATE connections SET state='active',readiness_json='{\"stream_revision\":1,\"observed\":true}' WHERE id='a';
            UPDATE operations SET state='preparing' WHERE record_id='orig';
        ").unwrap();
        assert!(seen.lock().unwrap().is_empty());
        c.execute_batch(
            "
            INSERT INTO connections VALUES('b','other','ready',1,'epoch','{}');
            UPDATE connections SET readiness_json='{\"stream_revision\":2}' WHERE id='a';
            UPDATE operations SET cancel_requested=1 WHERE record_id='orig';
            UPDATE endpoints SET revision=2 WHERE id='e';
            INSERT INTO native_handoffs VALUES('orig');
            UPDATE sessions SET topology_revision=2 WHERE id='s';
        ",
        )
        .unwrap();
        let mut events = seen.lock().unwrap().clone();
        // SQLite does not specify the relative order of AFTER triggers on
        // the same statement. Earlier, independent writes stay ordered.
        assert_eq!(events.len(), 7);
        events[5..].sort();
        assert_eq!(
            events,
            vec![
                ("owner-session".into(), "other".into(), None),
                ("owner-connection".into(), "a".into(), None),
                ("owner-operation".into(), "orig".into(), None),
                ("owner-endpoint".into(), "e".into(), None),
                ("owner-move".into(), "s".into(), Some("orig".into())),
                ("owner-session".into(), "s".into(), None),
                ("session-view".into(), "s".into(), None),
            ]
        );

        // A joined/start fact refreshes the snapshot but does not grant
        // media. An access change in the same update always dominates.
        seen.lock().unwrap().clear();
        c.execute_batch(
            "UPDATE sessions SET state='accepted' WHERE id='s';
             UPDATE sessions SET state_revision=1,updated_at=1 WHERE id='s';
             UPDATE sessions SET state='active',updated_at=2 WHERE id='s';
             UPDATE sessions SET state_revision=2,media='video' WHERE id='s';
             UPDATE sessions SET state='ended',updated_at=3 WHERE id='s';",
        )
        .unwrap();
        let observations = seen.lock().unwrap();
        assert_eq!(
            observations
                .iter()
                .map(|row| row.0.as_str())
                .collect::<Vec<_>>(),
            [
                "session-view",
                "session-observation",
                "session-observation",
                "session-view",
                "session-view"
            ],
        );
    }
}
