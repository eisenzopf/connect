//! A dropped acknowledgment after SQLite commit, before the caller
//! receives its updated handle. No live transport or remote endpoint.
use super::*;
use connect_media::replace::FinishProblem;

thread_local! {
    static LOSE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(in crate::session_runtime::durable_binding) fn lose_reply() -> bool {
    LOSE.with(|lose| lose.replace(false))
}

fn pending(f: &Fixture) -> Vec<durable::EffectRecord> {
    f._runtime
        .block_on(f.durable.read(|r| r.unfinished_effects()))
        .unwrap()
        .value
}

fn cut() -> ExternalAttempt {
    ExternalAttempt {
        id: "local:cut:7:9:1".into(),
        provider: "telephone-cut",
        idempotency_key: "local:7:9:1".into(),
    }
}

fn dial() -> ExternalAttempt {
    ExternalAttempt {
        id: "local:dial:call@example.invalid".into(),
        provider: "sip-invite",
        idempotency_key: "call@example.invalid".into(),
    }
}

/// The same cold reader used by Session activation must see the committed
/// cut, even if no lifecycle event followed it before shutdown.
#[test]
fn a_completed_telephone_cut_replays_one_movement_without_legacy_rows() {
    use crate::session_runtime::durable_open::test_config;
    use durable::session_journal::{Phase, SUBJECT_MOVEMENT};
    let f = fixture();
    let before = f.sink.spent();
    let accepted = accept_telephone(&f, "phone-complete");
    assert_eq!(
        f.sink.spent().data_statements() - before.data_statements(),
        1
    );
    for attempt in [dial(), cut()] {
        let before = f.sink.spent();
        f.sink.begin_external(&accepted, &attempt).unwrap();
        let issued = f.sink.spent();
        assert_eq!(issued.data_statements() - before.data_statements(), 1);
        f.sink.begin_external(&accepted, &attempt).unwrap();
        assert_eq!(f.sink.spent(), issued);
    }
    let attempts = pending(&f);
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].provider, durable::Provider::SipReplace);
    assert_eq!(attempts[1].provider, durable::Provider::DeviceSignal);
    let outcome = Finish::Completed {
        result_json: r#"{"connection_id":"phone","generation":2}"#.into(),
    };
    let before = f.sink.spent();
    let done = f
        .sink
        .finish(&accepted, &outcome, &[note(&owner())])
        .unwrap();
    assert_eq!(
        f.sink.spent().data_statements() - before.data_statements(),
        2
    );
    assert_eq!(done.state, DurableState::Completed);
    assert_eq!(f.sink.finish(&accepted, &outcome, &[]), Ok(done.clone()));
    assert!(pending(&f).is_empty());
    assert_eq!(f.entries().len(), 1);
    drop(f.sink);
    drop(f.journal);
    f.world.release_view();
    Arc::try_unwrap(f.durable).ok().unwrap().close();

    let path = f.dir.path().join("state.sqlite");
    let db = durable::Durable::open(&path, test_config(2)).unwrap();
    let cid = f.world.conversation_k;
    let tenant = accepted.key.keys.tenant;
    let sid = durable::movement_ledger::session_address(tenant, cid, "ses");
    let receipt = f
        ._runtime
        .block_on(db.read(move |reads| {
            let rows = reads.session_observations(tenant, cid, sid, 0, 8)?;
            assert_eq!(rows.len(), 1, "exactly one replayable topology cut");
            let row = &rows[0];
            assert_eq!(row.fact.subject_kind, SUBJECT_MOVEMENT);
            assert!(matches!(
                row.fact.phase,
                Phase::Settlement { terminal: true, .. }
            ));
            assert_eq!(row.fact.deliveries.len(), 1);
            let source = reads.verify_movement(row)?;
            assert_eq!(source.expected_revision, Some(7));
            assert_eq!(
                source.replacement().unwrap().transport,
                Some(durable::ReplacementTransport::Telephone)
            );
            let op = attempts[0].op;
            for original in attempts {
                let effect = reads.effect(original.effect)?.unwrap();
                assert_eq!(effect.op.get(), row.fact.subject_k);
                assert_eq!(effect.state, durable::EffectState::Confirmed);
                assert_eq!(effect.provider, original.provider);
                assert_eq!(effect.provider_ref, original.provider_ref);
                assert_eq!(effect.idempotency_key, original.idempotency_key);
            }
            Ok(reads.operation_by_key(op)?.unwrap())
        }))
        .unwrap()
        .value;
    assert_eq!(receipt.state, durable::OperationState::Succeeded);
    assert_eq!(db.ids().encode(receipt.op), accepted.record_id);
    assert_eq!(receipt.operation_id, b"phone-complete");
    db.close();
    let raw =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let legacy: i64 = raw
        .query_row(
            "SELECT (SELECT count(*) FROM durable_operations)
              + (SELECT count(*) FROM durable_operation_outcomes)
              + (SELECT count(*) FROM durable_external_effects)
              + (SELECT count(*) FROM journal)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        legacy, 0,
        "the operation, its effects and its delivery belong to the movement journal"
    );
}

#[test]
fn only_a_proved_sip_cut_advances_topology_in_an_unknown_finish_and_cold_fold() {
    use crate::session_runtime::durable_open::test_config;
    use durable::movement_ledger::{applied_cut, session_address};
    for proved in [false, true] {
        let f = fixture();
        let accepted = accept_telephone(&f, "withdrawn");
        for attempt in [dial(), cut()] {
            f.sink.begin_external(&accepted, &attempt).unwrap();
        }
        let (finish, crossed) = if proved {
            (Finish::UnknownAfterCut, Finish::Unknown)
        } else {
            (Finish::Unknown, Finish::UnknownAfterCut)
        };
        let notes = [note(&owner())];
        let before = f.sink.spent();
        LOSE.with(|lose| lose.set(true));
        assert_eq!(
            f.sink.finish(&accepted, &finish, &notes),
            Err(DurableError::Unknown)
        );
        assert_eq!(
            f.sink.spent().data_statements() - before.data_statements(),
            2
        );
        assert_eq!(
            f.sink.finish(&accepted, &crossed, &notes),
            Err(DurableError::NotOpen)
        );
        let (done, grant) = f.sink.finish_published(&accepted, &finish, &notes).unwrap();
        assert!(grant.is_none());
        assert_eq!(done.state, DurableState::Unknown);
        assert_eq!(done.applied_cut(), proved);
        assert_eq!(done.outcome, Some(finish));
        assert_eq!(f.entries().len(), 1);
        assert_eq!(
            f.sink.begin_external(&accepted, &dial()),
            Err(DurableError::NotOpen)
        );
        let attempts = pending(&f);
        assert_eq!(attempts.len(), 2);
        assert!(attempts
            .iter()
            .all(|e| e.state == durable::EffectState::Unknown));
        let op = attempts[0].op;
        drop(f.sink);
        drop(f.journal);
        f.world.release_view();
        Arc::try_unwrap(f.durable).ok().unwrap().close();
        let db =
            durable::Durable::open(&f.dir.path().join("state.sqlite"), test_config(2)).unwrap();
        let cid = f.world.conversation_k;
        let tenant = accepted.key.keys.tenant;
        let sid = session_address(tenant, cid, "ses");
        f._runtime
            .block_on(db.read(move |reader| {
                let rows = reader.session_observations(tenant, cid, sid, 0, 8)?;
                let mut cuts = 0;
                for row in rows {
                    reader.verify_movement(&row)?;
                    if applied_cut(&row.fact)? {
                        cuts += 1;
                        assert_eq!(row.fact.deliveries.len(), 1);
                        assert!(matches!(
                            row.fact.phase,
                            durable::session_journal::Phase::Unknown { .. }
                        ));
                    }
                }
                assert_eq!(cuts, usize::from(proved));
                assert_eq!(reader.movement_withdrawn_cut(op), proved);
                let row = reader.operation_by_key(op)?.unwrap();
                assert_eq!(row.state, durable::OperationState::Unknown);
                assert!(row.outcome.is_none());
                Ok(())
            }))
            .unwrap();
        db.close();
    }
}

fn lose_begin(second: bool) {
    let f = fixture();
    let accepted = accept_telephone(&f, "op-dropped-begin");
    let attempt = if second {
        f.sink.begin_external(&accepted, &dial()).unwrap();
        cut()
    } else {
        dial()
    };
    LOSE.with(|lose| lose.set(true));
    assert_eq!(
        f.sink.begin_external(&accepted, &attempt),
        Err(DurableError::Unknown),
        "a lost begin cannot authorize transmission"
    );
    let before = pending(&f);
    let row = stored(&f, &accepted.key.operation);
    assert_eq!(row.state, durable::OperationState::Committing);
    assert_eq!(row.accepted_revision, accepted.accepted_revision);
    assert_eq!(before.len(), if second { 2 } else { 1 });
    assert_eq!(before[0].provider, durable::Provider::SipReplace);
    assert_eq!(
        before[0].provider_ref.as_deref(),
        Some("call@example.invalid")
    );
    if second {
        assert_eq!(before[1].provider, durable::Provider::DeviceSignal);
        assert_ne!(before[0].effect, before[1].effect);
    }
    assert!(before
        .iter()
        .all(|e| e.op == row.op && e.state == durable::EffectState::Submitting));
    assert!(f.entries().is_empty());

    let notes = [note(&owner())];
    assert_eq!(
        f.sink.finish(&accepted, &Finish::UnknownAfterCut, &notes),
        Err(DurableError::Refused)
    );
    assert_eq!(pending(&f), before);
    let done = f.sink.finish(&accepted, &Finish::Unknown, &notes).unwrap();
    assert_eq!(done.accepted, accepted);
    assert_eq!(done.state, DurableState::Unknown);
    let after = pending(&f);
    assert_eq!(after.len(), before.len());
    for (old, new) in before.iter().zip(&after) {
        assert_eq!(new.op, old.op);
        assert_eq!(new.effect, old.effect);
        assert_eq!(new.idempotency_key, old.idempotency_key);
        assert_eq!(new.provider_ref, old.provider_ref);
        assert_eq!(new.state, durable::EffectState::Unknown);
    }
    assert_eq!(f.sink.finish(&accepted, &Finish::Unknown, &notes), Ok(done));
    assert_eq!(
        f.sink.finish(&accepted, &Finish::Cancelled, &notes),
        Err(DurableError::NotOpen)
    );
    assert_eq!(
        f.sink.begin_external(&accepted, &attempt),
        Err(DurableError::NotOpen)
    );
    assert_eq!(f.entries().len(), 1);
    assert_eq!(pending(&f), after);
}

#[test]
fn a_lost_dial_reply_cannot_strand_the_acceptance_before_terminal_settlement() {
    lose_begin(false);
}

#[test]
fn a_lost_cut_reply_cannot_leave_a_submitting_effect_after_terminal_settlement() {
    lose_begin(true);
}

#[test]
fn a_dial_needs_teardown_to_distinguish_expiry_from_uncertainty() {
    for (sent, requested, expected) in [
        (
            false,
            Finish::Unknown,
            Finish::Failed {
                problem: FinishProblem::Uncertain,
            },
        ),
        (true, Finish::expired(), Finish::Unknown),
        (true, Finish::ExpiredAfterTeardown, Finish::expired()),
    ] {
        let f = fixture();
        let accepted = accept_telephone(&f, "op-expiry");
        if sent {
            f.sink.begin_external(&accepted, &dial()).unwrap();
        }
        let notes = [note(&owner())];
        let record = f.sink.finish(&accepted, &requested, &notes).unwrap();
        assert_eq!(record.accepted, accepted);
        assert_eq!(
            record.state,
            if expected == Finish::Unknown {
                DurableState::Unknown
            } else {
                DurableState::Failed
            }
        );
        assert_eq!(record.outcome, Some(expected.clone()));
        assert_eq!(f.sink.stored(&accepted.key).unwrap(), Some(record.clone()));
        assert_eq!(f.sink.finish(&accepted, &requested, &notes), Ok(record));
        assert_eq!(f.entries().len(), 1);
        let effects = pending(&f);
        if expected == Finish::Unknown {
            assert_eq!(effects.len(), 1);
            assert_eq!(effects[0].state, durable::EffectState::Unknown);
        } else {
            assert!(effects.is_empty());
        }
    }
}

#[test]
fn an_ambiguous_sip_begin_cannot_grant_a_dial_or_a_different_provider() {
    for after_dial in [false, true] {
        let f = fixture();
        let accepted = accept_telephone(&f, "fenced-call");
        let attempt = if after_dial {
            f.sink.begin_external(&accepted, &dial()).unwrap();
            cut()
        } else {
            dial()
        };
        LOSE.with(|lose| lose.set(true));
        assert_eq!(
            f.sink.begin_external(&accepted, &attempt),
            Err(DurableError::Unknown)
        );
        let before = pending(&f);
        assert_eq!(before.len(), if after_dial { 2 } else { 1 });
        let mut conflict = attempt.clone();
        conflict.idempotency_key.push('x');
        for denied in [takeover("fenced-call"), dial(), attempt, conflict] {
            assert_eq!(
                f.sink.begin_external(&accepted, &denied),
                Err(DurableError::Refused)
            );
        }
        assert_eq!(pending(&f), before);
        let closed = f
            .sink
            .finish(&accepted, &Finish::Unknown, &[note(&owner())])
            .unwrap();
        assert_eq!(closed.state, DurableState::Unknown);
        assert_eq!(pending(&f).len(), before.len());
        assert!(pending(&f)
            .iter()
            .all(|e| e.state == durable::EffectState::Unknown));
        assert_eq!(f.entries().len(), 1);
    }
}

#[test]
fn a_lost_native_finish_preserves_exactly_one_installation_receipt() {
    let f = fixture();
    let accepted = prepared_native(&f, "native-ack");
    f.sink
        .begin_external(&accepted, &takeover("native-ack"))
        .unwrap();
    let completed = Finish::Completed {
        result_json: r#"{"generation":2}"#.into(),
    };
    let finish = |outcome: &Finish| {
        f.sink
            .finish_published(&accepted, outcome, &[note(&owner())])
    };
    LOSE.with(|lose| lose.set(true));
    assert!(matches!(finish(&completed), Err(DurableError::Unknown)));
    assert_eq!(f.entries().len(), 1);
    assert!(finish(&Finish::Cancelled).is_err());
    let (view, proof) = finish(&completed).unwrap();
    assert_eq!(view.accepted, accepted);
    let row = proof
        .expect("original committed job")
        .consume(&f.durable)
        .unwrap();
    assert_eq!(row, stored(&f, "native-ack"));
    assert!(finish(&completed).unwrap().1.is_none());
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn a_lost_native_setup_finish_reply_keeps_the_pending_attempt_unknown() {
    use durable::movement_ledger::{Setup, Step};
    for requested in [
        Finish::Cancelled,
        Finish::Failed {
            problem: FinishProblem::Refused,
        },
    ] {
        let f = fixture();
        let accepted = accept(&f.sink, "setup-lost-ack");
        let record = accepted.record_id.clone();
        let revision = accepted.accepted_revision;
        let setup = Setup {
            step: Step::Prepare,
            target: "conn-target".into(),
            generation: 2,
            endpoint: "endpoint".into(),
            device: "new-device".into(),
            binding: None,
            request: [3; 32],
        };
        // A committed attempt whose observation never arrived. The ticket
        // is deliberately dropped and cannot prove either physical outcome.
        drop(
            f._runtime
                .block_on(
                    f.durable
                        .write(move |tx| tx.begin_setup(&record, revision, setup)),
                )
                .unwrap()
                .value,
        );
        let finish = |outcome: &Finish| {
            f.sink
                .finish_published(&accepted, outcome, &[note(&owner())])
        };
        LOSE.with(|lose| lose.set(true));
        assert!(matches!(finish(&requested), Err(DurableError::Unknown)));
        let original = stored(&f, "setup-lost-ack");
        assert_eq!(original.state, durable::OperationState::Unknown);
        assert_eq!(original.revision, revision + 1);
        assert_eq!(f.entries().len(), 1);
        assert!(matches!(
            finish(&Finish::Completed {
                result_json: "{}".into()
            }),
            Err(DurableError::NotOpen)
        ));
        let (reply, publication) = finish(&requested).unwrap();
        assert_eq!(reply.accepted, accepted);
        assert_eq!(reply.outcome, Some(Finish::Unknown));
        assert!(publication.is_none());
        assert_eq!(finish(&requested).unwrap().0, reply);
        assert_eq!(stored(&f, "setup-lost-ack"), original);
        assert_eq!(f.entries().len(), 1);
        assert!(!f.sink.lock().contains_key(&accepted.key));
    }
}
