use super::*;
use connect_durable::{IdCodec, OpKey, ServerKey};

fn ids() -> IdCodec {
    IdCodec::new(&[23; 32]).unwrap()
}

pub(crate) fn plan() -> Plan {
    Plan {
        version: 1,
        tenant: 9,
        actor: 1,
        subject: 101,
        owner: "id1".into(),
        policy: "policy".into(),
        conversation: "room".into(),
        session: "call".into(),
        revision: 2,
        created_ms: 1_765_432_100_000,
        expires_at: 1_765_432_130,
        targets: (1..=2)
            .map(|i| Target {
                child: format!("scodec_child_{i}"),
                connection: format!("private-connection-{i}"),
                generation: 1,
                offer: format!("offer-{i}"),
                revision: 1,
                keys: (9, i),
                selection: CodecSelection::capture(vec![serde_json::json!({"id":"voice"})])
                    .unwrap(),
                control_digest: "dc".repeat(32),
                changed: true,
            })
            .collect(),
    }
}

#[test]
fn two_targets_preserve_refusal_and_lost_answer_without_exposing_a_completed_result() {
    let plan = plan();
    let pending = Progress::default();
    let mut state = pending.clone();
    let original = state.record(&plan).unwrap();
    assert_eq!(original.state, State::Accepted);
    assert!(original.result.is_none());
    state.issued = true;
    state.settlement = Some(Settlement {
        issued: true,
        at: 1_765_432_105,
        outcomes: vec![Disposition::Refused, Disposition::Unknown],
    });
    let unknown = state.record(&plan).unwrap();
    assert_eq!(unknown.record_id, original.record_id);
    assert_eq!(unknown.state, State::Unknown);
    assert!(unknown.result.is_none());
    state.cancelled = true;
    assert_eq!(state.record(&plan).unwrap().state, State::Unknown);
    state.settlement.as_mut().unwrap().outcomes[1] = plan
        .applied(&ids(), &plan.targets[1], &ids().encode(OpKey::from_raw(2)))
        .unwrap();
    let cancelled = state.record(&plan).unwrap();
    assert_eq!(cancelled.state, State::Cancelled);
    assert!(cancelled.result.is_none());
    state.cancelled = false;
    let complete = state.record(&plan).unwrap();
    assert_eq!(complete.state, State::Completed);
    assert!(!serde_json::to_string(&complete)
        .unwrap()
        .contains("private-connection-"));
    let outcome: Outcome = serde_json::from_value(complete.result.unwrap()).unwrap();
    assert_eq!(outcome.counts.targets, 2);
    assert_eq!(outcome.counts.refused, 1);
    assert_eq!(outcome.counts.updated, 1);
    assert_eq!(outcome.policy_operation_id, "policy");
    assert_eq!(pending.record(&plan).unwrap(), original);
    state.settlement.as_mut().unwrap().outcomes.pop();
    assert!(state.record(&plan).is_err());
}

/// A real Session key is a hash, far above what canonical JSON can write.
#[test]
fn a_plan_read_from_the_journal_takes_its_session_key_from_the_row() {
    let exact = 4_590_475_848_727_305_666;
    let mut plan = plan();
    plan.subject = exact;
    let body = canonical(&plan).unwrap();
    let saved: Plan = serde_json::from_slice(&body).unwrap();
    assert_ne!(saved.subject, exact);
    let mut row = plan.admission().unwrap();
    row.session_k = Some(exact);
    assert_eq!(saved.clone().read_from(&row), Some(plan));
    // The saved text stays the same. A key with another text is refused.
    assert_eq!(canonical(&saved).unwrap(), body);
    row.session_k = Some(exact + 4096);
    assert_eq!(saved.clone().read_from(&row), None);
    row.session_k = None;
    assert_eq!(saved.read_from(&row), None);
}

#[test]
fn crossed_batch_reference_and_repeated_targets_fail_closed() {
    let mut plan = plan();
    let mut snapshot = Snapshot::default();
    let entry = Entry {
        seq: 1,
        fact: plan.admission().unwrap(),
    };
    assert!(snapshot.restore(&entry, None, &ids()).is_err());
    plan.targets[0].revision += 1;
    assert!(snapshot
        .restore(&entry, Some(plan.clone()), &ids())
        .is_err());
    plan.targets[0] = plan.targets[1].clone();
    assert!(!plan.valid_targets());
}

pub(crate) async fn append_terminal_cancel(
    db: &connect_durable::Durable,
    plan: &Plan,
    seq: i64,
) -> OperationRecord {
    let decision = Cancellation {
        original_seq: seq,
        operation: "withdraw".into(),
        digest: [8; 32],
        state: State::Completed,
        at: chrono::Utc::now().timestamp(),
    };
    let receipt = decision.record(plan).unwrap();
    let fact = plan.cancel_fact(&decision).unwrap();
    db.write_retained(move |tx| tx.append_session_facts(&[fact]))
        .await
        .unwrap();
    receipt
}

#[test]
fn reordered_stream_observation_preserves_selection_but_a_changed_format_does_not() {
    let left = serde_json::json!({"id":"left","kind":"audio","codec":{"name":"pcmu"}});
    let right = serde_json::json!({"id":"right","kind":"audio","codec":{"name":"pcma"}});
    let frozen = CodecSelection::capture(vec![left.clone(), right.clone()]).unwrap();
    let mut reversed = vec![right, left];
    assert_eq!(CodecSelection::capture(reversed.clone()).unwrap(), frozen);
    reversed[0]["codec"]["name"] = "pcmu".into();
    assert_ne!(CodecSelection::capture(reversed).unwrap(), frozen);
}

#[test]
fn recovered_cancellation_preserves_preparing_decision_and_never_hides_unconfirmed_io() {
    for (observed, expected) in [
        (Disposition::Unknown, State::Unknown),
        (Disposition::Refused, State::Cancelled),
    ] {
        let plan = plan();
        let mut snapshot = Snapshot::default();
        let original = Entry {
            seq: 7,
            fact: plan.admission().unwrap(),
        };
        snapshot
            .restore(&original, Some(plan.clone()), &ids())
            .unwrap();
        let decision = Cancellation {
            original_seq: original.seq,
            operation: "withdraw".into(),
            digest: [7; 32],
            state: State::Preparing,
            at: 1_765_432_105,
        };
        let request = Entry {
            seq: 8,
            fact: plan.cancel_fact(&decision).unwrap(),
        };
        snapshot.restore(&request, None, &ids()).unwrap();
        let done = Settlement {
            issued: true,
            at: 1_765_432_106,
            outcomes: vec![observed, Disposition::Cancelled],
        };
        let observation = Entry {
            seq: 9,
            fact: plan.settlement(7, &done).unwrap(),
        };
        snapshot.restore(&observation, None, &ids()).unwrap();
        let book = Book::restore(&snapshot).unwrap();
        let before = book
            .route(&plan.owner, "withdraw")
            .unwrap()
            .unwrap()
            .record()
            .unwrap();
        assert_eq!(before, decision.record(&plan).unwrap());
        let policy = book
            .route(&plan.owner, &plan.reference().operation_id)
            .unwrap()
            .unwrap();
        let after = policy.record().unwrap();
        assert_eq!(after.state, expected);
        assert!(after.cancel_requested);
        assert!(after.result.is_none());
        assert!(!policy.batch.available());
        assert!(snapshot.restore(&observation, None, &ids()).is_err());
    }
}

#[test]
fn only_the_matching_completed_physical_child_can_supply_codec_evidence() {
    let mut plan = plan();
    let target = &mut plan.targets[0];
    let codec = serde_json::json!({"name":"pcma","params":{"payload_type":8}});
    target.selection = CodecSelection::capture(vec![serde_json::json!({
        "id":"voice", "kind":"audio", "direction":"sendrecv", "codec":codec
    })])
    .unwrap();
    let mut child = Progress::default().record(&plan).unwrap();
    let target = &plan.targets[0];
    child.operation_id.clone_from(&target.child);
    child.record_id = ids().encode(OpKey::from_raw(10));
    child.command_type = "connection.update".into();
    child.expected_revision = Some(target.revision);
    child.connection_id = Some(target.connection.clone());
    child.state = State::Completed;
    child.result = Some(serde_json::json!({
        "connection_id":target.connection, "stream_revision":2, "resources_changed":true,
        "codec_bindings":[{
            "stream_id":"voice","medium":"audio","direction":"sendrecv","codec":codec,
            "stream_local_id":4,"stream_generation":1,"connection_generation":1
        }]
    }));
    let batch = Book::restore(&Snapshot::default())
        .unwrap()
        .install(Arc::new(plan.clone()), 7, Progress::default(), &[])
        .unwrap();
    let expected = batch
        .confirmed(&ids(), &target.child, child.clone())
        .unwrap();
    assert_eq!(
        expected,
        plan.applied(&ids(), target, &child.record_id).unwrap()
    );
    assert!(batch
        .confirmed(&ids(), &plan.targets[1].child, child.clone())
        .is_err());
    child.state = State::Unknown;
    assert!(batch
        .confirmed(&ids(), &target.child, child.clone())
        .is_err());
    child.state = State::Completed;
    child.result.as_mut().unwrap()["codec_bindings"][0]["connection_generation"] = 2.into();
    assert!(batch.confirmed(&ids(), &target.child, child).is_err());
}

#[test]
fn reopen_rejects_unissued_missing_or_cross_scoped_codec_success() {
    let plan = plan();
    let ids = ids();
    let mut snapshot = Snapshot::default();
    snapshot
        .restore(
            &Entry {
                seq: 7,
                fact: plan.admission().unwrap(),
            },
            Some(plan.clone()),
            &ids,
        )
        .unwrap();
    let pending = snapshot.clone();
    let applied = plan
        .applied(&ids, &plan.targets[0], &ids.encode(OpKey::from_raw(10)))
        .unwrap();
    let mut done = Settlement {
        issued: false,
        at: 1_765_432_106,
        outcomes: vec![applied, Disposition::Refused],
    };
    let entry = |d: &Settlement| Entry {
        seq: 8,
        fact: plan.settlement(7, d).unwrap(),
    };
    assert!(Progress {
        settlement: Some(done.clone()),
        ..Progress::default()
    }
    .record(&plan)
    .is_err());
    assert!(snapshot.restore(&entry(&done), None, &ids).is_err());
    done.issued = true;
    let mut missing = entry(&done);
    let mut body = serde_json::to_value(&done).unwrap();
    body["outcomes"][0] = "updated".into();
    missing.fact.body = canonical(&body).unwrap();
    assert!(snapshot.restore(&missing, None, &ids).is_err());
    let mut crossed = done.clone();
    crossed.outcomes.swap(0, 1);
    assert!(snapshot.restore(&entry(&crossed), None, &ids).is_err());
    let mut forged = done.clone();
    let Disposition::Updated { record, .. } = &mut forged.outcomes[0] else {
        panic!()
    };
    *record = ids.encode(OpKey::from_raw(11));
    assert!(snapshot.restore(&entry(&forged), None, &ids).is_err());
    let mut other_plan = plan.clone();
    other_plan.targets[0].child.push_str("_other");
    let mut other = Snapshot::default();
    other
        .restore(
            &Entry {
                seq: 7,
                fact: other_plan.admission().unwrap(),
            },
            Some(other_plan),
            &ids,
        )
        .unwrap();
    assert!(other.restore(&entry(&done), None, &ids).is_err());
    assert_eq!(snapshot, pending);
    snapshot.restore(&entry(&done), None, &ids).unwrap();
    let row = Book::restore(&snapshot)
        .unwrap()
        .route(&plan.owner, &plan.reference().operation_id)
        .unwrap()
        .unwrap()
        .record()
        .unwrap();
    assert_eq!(row.state, State::Completed);
    let outcome: Outcome = serde_json::from_value(row.result.unwrap()).unwrap();
    assert_eq!((outcome.counts.updated, outcome.counts.refused), (1, 1));
}
