//! The generic durable writer can hold opaque outcomes. Only this binding
//! knows which of them can truthfully answer a connection.replace request.
use super::*;

fn insert_opaque(f: &Fixture, intent: &AcceptRecord, outcome: durable::Outcome<'static>) {
    let request = intent.clone();
    f.sink
        .write(move |tx| {
            let source = durable::OperationSource {
                conversation_id: request.conversation,
                session_id: request.session,
                connection_id: request.connection,
                expected_revision: request.expected_revision,
                authority: request
                    .authority
                    .map(durable::OperationAuthority::Replacement),
            };
            let intent = durable::AcceptIntent {
                owner: owner_key(&request.key),
                operation_id: request.key.operation.as_bytes(),
                command: durable::Command::ConnectionReplace,
                digest: &digest_bytes(&request.digest),
                session: None,
                terminal_reserve: Some(request.terminal_reserve),
                expires_at: request.expires_at,
                journal: Some(request.conversation_k),
            };
            let durable::Accept::New(handle) = tx.accept_with_source(intent, Some(&source))? else {
                panic!("new replacement");
            };
            tx.finish(handle, outcome)
        })
        .unwrap();
}

#[test]
fn malformed_results_never_project_a_success_or_a_different_failure() {
    use durable::Outcome::{Cancelled, Failed, Succeeded};
    // The mounted movement writer refuses an unaddressed terminal.
    // Exercise the lower-level opaque writer in isolation so malformed
    // bytes actually reach both the binding reader and duplicate admission.
    let mut config = crate::session_runtime::durable_open::test_config(1);
    config.transition_journal = None;
    let f = fixture_with_config(config);
    for (index, malformed) in [
        Succeeded(None),
        Succeeded(Some(&[0xff])),
        Succeeded(Some(b"{")),
        Succeeded(Some(b"[]")),
        Succeeded(Some(b"null")),
        Succeeded(Some(b"false")),
        Failed {
            code: durable::FailureCode::Forbidden,
            payload: Some(b"{"),
        },
        Failed {
            code: durable::FailureCode::Forbidden,
            payload: Some(br#"{"problem":"not-published"}"#),
        },
        Failed {
            code: durable::FailureCode::Forbidden,
            payload: Some(br#"{"problem":"unknown-code"}"#),
        },
        Cancelled(Some(br#"{"generation":7}"#)),
    ]
    .into_iter()
    .enumerate()
    {
        let intent = record(&format!("bad-{index}"), DIGEST);
        insert_opaque(&f, &intent, malformed);
        assert_eq!(
            f.sink.stored(&intent.key),
            Err(DurableError::Refused),
            "read {index}"
        );
        assert_eq!(
            f.sink.accept(&intent),
            Err(DurableError::Refused),
            "replay {index}"
        );
    }
    // A raw writer cannot serve signed history. Close it before mounting
    // the reader so that two writers never own the same installation.
    drop(f.sink);
    Arc::try_unwrap(f.durable).ok().unwrap().close();
    let reader = Arc::new(
        durable::Durable::open(
            f.world.store.path(),
            crate::session_runtime::durable_open::test_config(2),
        )
        .unwrap(),
    );
    f.world.install_history(&reader, &f._runtime);
    assert!(f.world.operation_events(&f.start).is_empty());
}

#[test]
fn a_malformed_live_finish_leaves_the_original_open_for_a_valid_retry() {
    let f = fixture();
    let intent = record("op-payload", DIGEST);
    let accepted = prepared_native(&f, &intent.key.operation);
    f.sink
        .begin_external(&accepted, &takeover(&intent.key.operation))
        .unwrap();
    let notes = [note(&owner())];
    for result_json in ["{", "null"] {
        let malformed = Finish::Completed {
            result_json: result_json.to_owned(),
        };
        assert_eq!(
            f.sink.finish(&accepted, &malformed, &notes),
            Err(DurableError::Refused)
        );
        let pending = f.sink.stored(&intent.key).unwrap().unwrap();
        assert_eq!(pending.state, DurableState::Committing);
        assert_eq!(pending.accepted, accepted);
        assert!(f.entries().is_empty());
    }
    let valid = Finish::Completed {
        result_json: r#"{"generation":3}"#.to_owned(),
    };
    let finished = f.sink.finish(&accepted, &valid, &notes).unwrap();
    assert_eq!(finished.outcome, Some(valid));
    assert_eq!(
        f.sink.stored(&intent.key).unwrap().as_ref(),
        Some(&finished)
    );
    assert_eq!(f.sink.accept(&intent).unwrap(), Accept::Replay(finished));
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn a_record_for_another_command_owner_or_operation_cannot_be_projected_as_a_replacement() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-origin");
    let record = stored(&f, "op-origin");
    let project = |row: &durable::OperationRecord| {
        record_of(row, &accepted.key, &accepted.record_id, f.durable.ids())
    };
    let mut wrong = record.clone();
    wrong.command = durable::Command::ConnectionOffer;
    assert!(project(&wrong).is_err());
    let mut wrong = record.clone();
    let source = std::sync::Arc::make_mut(wrong.source.as_mut().unwrap());
    let actual = source.replacement().unwrap();
    source.authority = Some(durable::OperationAuthority::Offer(
        durable::OfferAuthority {
            actor_participant_id: actual.actor_participant_id.clone(),
            actor_epoch: actual.actor_epoch,
            initiator_identity: actual.initiator_identity.clone(),
        },
    ));
    assert!(project(&wrong).is_err());
    let mut missing = record.clone();
    std::sync::Arc::make_mut(missing.source.as_mut().unwrap()).authority = None;
    assert!(project(&missing).is_err());
    let mut wrong = record.clone();
    wrong.operation_id = b"another".to_vec();
    assert!(project(&wrong).is_err());
    let mut wrong = record.clone();
    wrong.owner = durable::PrincipalKey::new(record.owner.tenant(), record.owner.get() + 1);
    assert!(project(&wrong).is_err());
    assert_eq!(project(&record).unwrap().accepted, accepted);
}

#[test]
fn an_uncertain_acknowledgement_replays_the_actual_terminal_transition() {
    let f = fixture();
    for (index, (sent, requested, expected)) in [
        (true, Finish::Interrupted, DurableState::Unknown),
        (true, Finish::expired(), DurableState::Unknown),
        (false, Finish::Unknown, DurableState::Failed),
        (true, Finish::ExpiredAfterTeardown, DurableState::Failed),
    ]
    .into_iter()
    .enumerate()
    {
        let operation = format!("uncertain-{index}");
        let accepted = if sent {
            prepared_native(&f, &operation)
        } else {
            accept(&f.sink, &operation)
        };
        if sent {
            f.sink
                .begin_external(&accepted, &takeover(&operation))
                .unwrap();
        }
        let notes = [note(&owner())];
        let committed = f.sink.finish(&accepted, &requested, &notes).unwrap();
        assert_eq!(committed.state, expected);
        assert_eq!(
            f.sink.finish(&accepted, &requested, &notes).unwrap(),
            committed
        );
        assert_eq!(
            f.sink.finish(&accepted, &Finish::Cancelled, &notes),
            Err(DurableError::NotOpen)
        );
        if requested == Finish::ExpiredAfterTeardown {
            assert_eq!(
                f.sink.finish(&accepted, &Finish::expired(), &notes),
                Err(DurableError::NotOpen)
            );
        }
        assert_eq!(f.entries().len(), index + 1);
    }
}
