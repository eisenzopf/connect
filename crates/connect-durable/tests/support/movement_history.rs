use super::*;

fn movement(c: &Connection, op: i64, room: i64, session: &str, revision: u64) {
    let id = format!("move-{op}");
    let record = crate::IdCodec::new(&[42; 32]).unwrap().encode(OpKey(op));
    let seq = 9 * (op - 1) + 1;
    let mut fact = Fact {
        tenant_k: 1,
        actor_k: 2,
        conversation_k: Some(room),
        session_k: Some(session_address(1, room, session)),
        subject_kind: SUBJECT_MOVEMENT,
        subject_k: op,
        revision: Some(1),
        occurred_ms: now_ms(),
        phase: Phase::Admission {
            mutation_id: id.clone(),
            digest: [5; 32],
        },
        body: serde_json::to_vec(&Change::Admit {
            owner_epoch: 1,
            reserve: 1,
            expires_at: None,
            conversation: format!("room-{room}"),
            session: session.into(),
            expected_revision: Some(revision),
            authority: Box::new(ReplacementAuthority {
                private_consultation: None,
                transport: Some(ReplacementTransport::Native),
                actor_participant_id: "member".into(),
                actor_epoch: 9,
                initiator_identity: "owner".into(),
                retained_identity: "peer".into(),
                source_connection_id: "old".into(),
                retained_connection_id: "retained".into(),
                candidate_connection_id: None,
                video: None,
            }),
        })
        .unwrap(),
        deliveries: Vec::new(),
    };
    let append = |high, fact: &Fact| {
        let mut stored = fact.clone();
        let change = serde_json::from_slice(&fact.body).unwrap();
        stored.body = evidence::seal(
            &crate::IdCodec::new(&[7; 32]).unwrap(),
            &[1; 16],
            high + 1,
            fact,
            &change,
        )
        .unwrap();
        crate::session_journal::append(c, high, std::slice::from_ref(&stored), false, false, None)
            .unwrap();
    };
    append(seq - 1, &fact);
    let mut high = seq;
    for step in [Step::Prepare, Step::Allocate, Step::Start] {
        let setup = Setup {
            step,
            target: "new".into(),
            generation: 2,
            endpoint: "endpoint".into(),
            device: "device".into(),
            binding: (step != Step::Prepare).then_some(42),
            request: [1; 32],
        };
        fact.phase = Phase::Attempt { original_seq: seq };
        fact.body = serde_json::to_vec(&Change::Setup(Box::new(setup))).unwrap();
        append(high, &fact);
        high += 1;
        fact.phase = Phase::Settlement {
            original_seq: seq,
            attempt_seq: high,
            terminal: false,
        };
        fact.body = serde_json::to_vec(&Change::Prepared).unwrap();
        append(high, &fact);
        high += 1;
    }
    fact.phase = Phase::Attempt { original_seq: seq };
    fact.revision = Some(2);
    fact.body = serde_json::to_vec(&Change::Issue { effect: op }).unwrap();
    append(high, &fact);
    fact.phase = Phase::Settlement {
        original_seq: seq,
        attempt_seq: high + 1,
        terminal: true,
    };
    fact.revision = Some(3);
    fact.deliveries.push(Delivery {
        recipient_k: 2,
        membership_epoch: Some(9),
        projection: 1,
    });
    fact.body = serde_json::to_vec(&Change::Finish {
        state: OperationState::Succeeded,
        withdrawn_cut: None,
        code: None,
        payload: Some(vec![1]),
        projection: Box::new(Projection {
            event_id: format!("rt-{record}-3-0"),
            kind: "operation_updated".into(),
            recipient: "owner".into(),
            participant: "member".into(),
            conversation_id: format!("room-{room}"),
            revision: 3,
            epoch: 9,
            data_json: serde_json::json!({
                "runtime_operation":true, "record_id":record, "operation_id":id,
                "command_type":"connection.replace", "state":"completed",
                "session_id":session,"connection_id":"old",
                "replacement_subjects":["owner","peer"]
            })
            .to_string(),
        }),
    })
    .unwrap();
    append(high + 1, &fact);
}

#[test]
fn cold_movement_history_is_scoped_ordered_bounded_and_checks_delivery() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(include_str!("../../migrations/013_session_journal.sql"))
        .unwrap();
    c.execute_batch(include_str!("../../migrations/014_installation_order.sql"))
        .unwrap();
    c.execute_batch("CREATE TABLE durable_tenants(tenant_k INTEGER PRIMARY KEY); INSERT INTO durable_tenants VALUES(1)").unwrap();
    movement(&c, 1, 11, "call", 7);
    movement(&c, 2, 22, "call", 4);
    movement(&c, 3, 11, "other", 3);
    movement(&c, 4, 11, "call", 5);
    assert!(published(&c, crate::TenantKey::new(2), 11, "call", 2)
        .unwrap()
        .is_empty());
    let rows = published(&c, crate::TenantKey::new(1), 11, "call", 2).unwrap();
    assert_eq!(rows.iter().map(|r| r.op.get()).collect::<Vec<_>>(), [4, 1]);
    assert!(published(&c, crate::TenantKey::new(1), 11, "call", 1).is_err());
    assert!(published(&c, crate::TenantKey::new(1), 22, "other", 1)
        .unwrap()
        .is_empty());
    c.execute(
        "UPDATE durable_journal_deliveries SET membership_epoch=10 WHERE seq=9",
        [],
    )
    .unwrap();
    assert!(published(&c, crate::TenantKey::new(1), 11, "call", 2).is_err());
    assert_eq!(
        published(&c, crate::TenantKey::new(1), 22, "call", 1).unwrap()[0]
            .op
            .get(),
        2
    );
    // An orphaned setup confirmation is never a publishable cut.
    c.execute("DELETE FROM durable_journal_facts WHERE seq=11", [])
        .unwrap();
    assert!(published(&c, crate::TenantKey::new(1), 22, "call", 1).is_err());
    // A Start, Issue or Finish can straddle the bounded fact page.
    for op in 5..=20 {
        movement(&c, op, 33, "many", op as u64);
    }
    assert_eq!(
        published(&c, crate::TenantKey::new(1), 33, "many", 16)
            .unwrap()
            .len(),
        16
    );
}
