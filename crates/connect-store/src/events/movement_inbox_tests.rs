use super::*;
use connect_protocol::provisioning::IdentityKind;

#[test]
fn movement_inbox_binds_installation_keys_before_pagination() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE identities(id,tenant_id,durable_tenant_k,durable_principal_k);
         CREATE TABLE conversations(id,tenant_id,conversation_k);
         CREATE TABLE durable_journal_facts(seq,tenant_k,conversation_k,actor_k,subject_kind,
             ordinary_anchor,body,occurred_ms,revision,original_seq,kind,format_version,terminal,
             digest,session_k,subject_k,mutation_id);
         CREATE TABLE durable_journal_deliveries(seq,recipient_k,membership_epoch,projection);
         CREATE INDEX journal_inbox ON durable_journal_deliveries(recipient_k,seq);
         INSERT INTO identities VALUES ('owner','tenant',1,2);
         INSERT INTO conversations VALUES ('room','tenant',3);
         INSERT INTO durable_journal_facts(seq,tenant_k,conversation_k,actor_k,subject_kind,ordinary_anchor)
         VALUES(1,1,3,2,12,3), (2,9,3,2,12,3), (3,1,9,2,12,3), (4,1,3,9,12,3),
               (5,1,3,2,12,3), (6,1,3,2,12,3), (7,1,3,2,12,3), (8,1,3,2,12,5),
               (9,1,3,2,6,5), (10,1,3,2,7,5), (11,1,3,2,8,5);
         INSERT INTO durable_journal_deliveries
         VALUES(1,2,4,1), (2,2,4,1), (3,2,4,1), (4,2,4,1), (5,9,4,1),
               (6,2,9,1), (7,2,4,2), (8,2,4,1), (9,2,4,1), (10,2,4,2), (11,2,4,1);",
    )
    .unwrap();
    // The unmounted query returns Session sequence numbers. Mounted
    // conversion to installation rank is covered in tests::mixed_order.
    let sequences = |after: i64, through: i64, sessions: bool, movements: bool, rooms: bool| {
        c.prepare_cached(session_inbox::DELIVERY_QUERY)
            .unwrap()
            .query_map(
                params![2, 3, 4, 1, after, through, sessions, movements, rooms, false],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    assert_eq!(sequences(0, 11, false, true, true), [1, 8, 9]);
    assert_eq!(sequences(1, 8, false, true, true), [8]);
    assert_eq!(sequences(0, 11, true, false, true), [9, 10, 11]);
    assert_eq!(sequences(0, 11, true, true, false), [1, 8, 10, 11]);
    assert!(sequences(0, 11, false, false, false).is_empty());
}

#[test]
fn movement_inbox_checks_the_original_appearance_and_both_current_grants() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE connections(id,session_id,participant_id,membership_epoch);
         CREATE TABLE connection_offers(connection_id,offer_json,runtime_connection_id);
         CREATE TABLE native_consultation_legs(connection_id,audience_json);
         CREATE TABLE sip_consultation_reservations(connection_id,audience_json);",
    )
    .unwrap();
    let actor = Actor {
        credential_id: "token".into(),
        identity_id: "owner".into(),
        scope: crate::Scope {
            operations: vec!["operation.get".into(), "connection.replace".into()],
            recipients: vec!["initiator".into(), "retained".into()],
        },
        expires_at: i64::MAX,
    };
    let member = MemberView {
        identity_id: actor.identity_id.clone(),
        conversation_id: "room".into(),
        participant_id: "participant".into(),
        membership_epoch: 4,
        kind: IdentityKind::Human,
        role: "member".into(),
        active: true,
        removal_reason: None,
    };
    let entry = || movement_ledger::Projection {
        event_id: "event".into(),
        kind: "operation_updated".into(),
        participant: member.participant_id.clone(),
        recipient: actor.identity_id.clone(),
        conversation_id: member.conversation_id.clone(),
        data_json: serde_json::json!({
            "runtime_operation":true, "command_type":"connection.replace",
            "operation_id":"operation", "record_id":"record", "state":"completed",
            "replacement_subjects":["initiator","retained"],
            "session_id":"session", "connection_id":"source"
        })
        .to_string(),
        epoch: 4,
        revision: 7,
    };
    let read = |who: &Actor, delivery| addressed(&c, who, &member, delivery, 7, 1_999).unwrap();
    let allowed = read(&actor, entry()).unwrap();
    assert!(allowed.runtime_operation);
    let event = allowed.event;
    assert_eq!(event.event_id, "event");
    assert_eq!(event.source.correlation_id, "operation");
    assert_eq!(event.observed_at, 1);
    assert_eq!(event.audience[0].membership_epoch, 4);
    assert!(matches!(
        event.data,
        JournalData::Operation {
            state: connect_protocol::transitions::OperationState::Completed,
            ..
        }
    ));
    for index in 0..2 {
        let mut narrower = actor.clone();
        narrower.scope.recipients.remove(index);
        assert!(read(&narrower, entry()).is_none());
        let mut narrower = actor.clone();
        narrower.scope.operations.remove(index);
        assert!(read(&narrower, entry()).is_none());
    }
    for bad in [
        movement_ledger::Projection {
            participant: "other".into(),
            ..entry()
        },
        movement_ledger::Projection {
            recipient: "other".into(),
            ..entry()
        },
        movement_ledger::Projection {
            conversation_id: "other".into(),
            ..entry()
        },
        movement_ledger::Projection {
            epoch: 5,
            ..entry()
        },
    ] {
        assert!(read(&actor, bad).is_none());
    }
    assert!(addressed(&c, &actor, &member, entry(), 8, 1_999).is_err());
    for source in ["native_consultation_legs", "sip_consultation_reservations"] {
        c.execute(&format!("INSERT INTO {source} VALUES ('source','[]')"), [])
            .unwrap();
        assert!(read(&actor, entry()).is_none());
        c.execute(&format!("DELETE FROM {source}"), []).unwrap();
        assert!(read(&actor, entry()).is_some());
    }
}

#[test]
fn device_inbox_separates_owner_and_public_scope_and_resolves_only_its_own_original() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE identities(id,tenant_id,durable_tenant_k,durable_principal_k);
         CREATE TABLE conversations(id,tenant_id,conversation_k);
         CREATE TABLE durable_journal_facts(seq INTEGER PRIMARY KEY,tenant_k,conversation_k,actor_k,subject_kind,
             ordinary_anchor,body,occurred_ms,revision,original_seq,kind,format_version,terminal,
             digest,session_k,subject_k,mutation_id);
         CREATE TABLE durable_journal_deliveries(seq,recipient_k,membership_epoch,projection);
         CREATE INDEX journal_inbox ON durable_journal_deliveries(recipient_k,seq);
         INSERT INTO identities VALUES ('reader','tenant',1,2);
         INSERT INTO conversations VALUES ('room','tenant',3);
         INSERT INTO durable_journal_facts(seq,tenant_k,conversation_k,actor_k,subject_kind,
             original_seq,kind,format_version,terminal,digest,session_k,subject_k,mutation_id)
         VALUES (1,1,3,2,13,1,2,1,0,zeroblob(32),7,9,'mine'),
                (2,1,3,5,13,2,2,1,0,zeroblob(32),7,8,'other'),
                (3,1,3,5,13,2,7,1,0,NULL,7,8,NULL),
                (4,1,3,5,13,2,7,1,0,NULL,7,8,NULL),
                (5,1,3,5,13,1,7,1,0,NULL,7,8,NULL),
                (6,1,3,5,13,2,7,1,0,NULL,7,9,NULL);
         INSERT INTO durable_journal_deliveries
         VALUES (1,2,4,1),(2,2,4,1),(3,2,4,2),(4,2,5,2),(5,2,4,2),(6,2,4,2);"
    ).unwrap();
    let read = |owner: bool, public: bool| {
        c.prepare_cached(session_inbox::DELIVERY_QUERY)
            .unwrap()
            .query_map(
                params![2, 3, 4, 1, 0, 6, public, false, false, owner],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(9)?)),
            )
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    assert!(read(false, false).is_empty());
    assert_eq!(read(true, false), [(1, Some("mine".to_string()))]);
    // A missing original is an error in device_inbox::project and can
    // never substitute an operation from the same room or another issuer.
    assert_eq!(
        read(false, true),
        [(3, Some("other".to_string())), (5, None), (6, None)]
    );
}
