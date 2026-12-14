use super::*;

#[test]
fn a_runtime_original_is_stable_and_owner_scoped() {
    let id = replacement_id(1, 2, "op").unwrap();
    assert_eq!(replacement_id(1, 2, "op").unwrap(), id);
    assert_ne!(replacement_id(2, 2, "op").unwrap(), id);
    assert_ne!(replacement_id(1, 1, "op").unwrap(), id);
    assert_ne!(replacement_id(1, 2, "other").unwrap(), id);
    assert!(replacement_id(1, 2, "").is_none());
}

fn record(operation: &str, digest: &str) -> AcceptRecord {
    AcceptRecord {
        key: OperationKey {
            tenant: "tnt".into(),
            owner: "idn".into(),
            operation: operation.into(),
            keys: DurableKeys {
                tenant: 1,
                principal: 1,
            },
        },
        command_type: "connection.replace",
        digest: digest.into(),
        conversation: "cnv".into(),
        conversation_k: 7,
        session: "ses".into(),
        connection: Some("conn-1".to_owned()),
        expected_revision: Some(7),
        authority: None,
        terminal_reserve: 1,
        expires_at: None,
    }
}

#[test]
fn accept_replays_the_same_intent_and_conflicts_on_another() {
    let sink = MemorySink::default();
    let Accept::New(accepted) = sink.accept(&record("op", "d1")).unwrap() else {
        panic!("first accept");
    };
    let Accept::Replay(replay) = sink.accept(&record("op", "d1")).unwrap() else {
        panic!("replay");
    };
    assert_eq!(replay.accepted, accepted);
    assert_eq!(sink.accept(&record("op", "d2")).unwrap(), Accept::Conflict);
    assert_eq!(sink.writes().accepts, 1);
}

#[test]
fn an_attempt_is_committing_before_it_is_sent_and_finish_is_once() {
    let sink = MemorySink::default();
    let Accept::New(accepted) = sink.accept(&record("op", "d")).unwrap() else {
        panic!()
    };
    let attempt = ExternalAttempt {
        id: "op:takeover:1".into(),
        provider: "device-takeover",
        idempotency_key: "op:1".into(),
    };
    sink.begin_external(&accepted, &attempt).unwrap();
    sink.begin_external(&accepted, &attempt).unwrap();
    let key = accepted.key.clone();
    assert_eq!(sink.record(&key).unwrap().state, DurableState::Committing);
    assert_eq!(sink.writes().externals, 1);
    let done = Finish::Completed {
        result_json: "{}".into(),
    };
    let note = JournalNote {
        recipient: "idn".into(),
        kind: "operation_updated",
        body_json: "{}".into(),
        membership: None,
    };
    sink.finish(&accepted, &done, std::slice::from_ref(&note))
        .unwrap();
    sink.finish(&accepted, &done, &[note]).unwrap();
    assert_eq!(
        sink.finish(&accepted, &Finish::Cancelled, &[]),
        Err(DurableError::NotOpen)
    );
    assert_eq!(sink.writes().finishes, 1);
    assert_eq!(sink.journal().len(), 1);
    assert!(sink.unfinished().unwrap().is_empty());
    assert_eq!(
        sink.begin_external(&accepted, &attempt),
        Err(DurableError::NotOpen)
    );
}

#[test]
fn an_injected_failure_records_nothing() {
    let sink = MemorySink::default();
    sink.fail_next(DurableError::Unknown);
    assert_eq!(sink.accept(&record("op", "d")), Err(DurableError::Unknown));
    assert!(matches!(
        sink.accept(&record("op", "d")).unwrap(),
        Accept::New(_)
    ));
}
