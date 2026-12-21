//! These are writer and projection controls. Only the custodian can
//! observe actual physical End and obtain its R1 release in production.
use super::*;
use connect_protocol::transitions::{OperationAction, OperationState};
use connect_session_runtime::connection::{ControlFacts, ControlIntent};
use connect_store::PeerOperationClaim;
use durable::{Command, OperationAuthority};
use serde_json::json;

mod control_precommit;

pub(super) fn bind_turn(open: &Open, intent: ControlIntent) {
    let expected = open.request.source.expected_revision;
    let turn = connect_session_runtime::RuntimeModel::compiled()
        .control(
            intent,
            ControlFacts {
                current_authority: true,
                current_binding: true,
                signal_scope: true,
                compatible: true,
                expected_revision: expected,
                stream_revision: expected.unwrap_or(1),
            },
        )
        .unwrap();
    open.bind_control_turn(turn).unwrap();
}

fn cancel(operation: &str) -> PeerOperationClaim {
    PeerOperationClaim {
        action: OperationAction::Cancel {
            operation_id: format!("cancel-{operation}"),
            target_operation_id: operation.into(),
            reason: None,
        },
        conversation_id: None,
        session_id: None,
        connection_id: None,
    }
}

#[test]
fn cancellation_guard_refuses_a_busy_control_without_signalling_it() {
    use crate::session_runtime::durable_sink::OperationKey;
    use tokio_util::sync::CancellationToken;
    let f = readiness::Fixture::new();
    let registrations = Operations::default();
    let input = request(&f);
    let key = OperationKey {
        owner: f.world.owner.clone(),
        tenant: "tenant".into(),
        operation: input.operation.clone(),
        keys: TEST_KEYS,
    };
    let open = open(&f, &input);
    let stop = CancellationToken::new();
    let active = registrations
        .register(key.clone(), &open, stop.clone())
        .unwrap();
    let prior = registrations.observe(&key).unwrap().unwrap();
    let (_, signal) = prior.prepare_cancel(&cancel(&input.operation)).unwrap();
    {
        let state = active.hold_state();
        signal.assert_busy_while_held();
        assert!(!state.cancel_requested);
    }
    assert!((signal.valid)());
    assert!(!stop.is_cancelled());
}

#[test]
fn cancellation_prevents_a_not_yet_dispatched_end_but_cannot_undo_a_confirmed_release() {
    use crate::session_runtime::durable_sink::{DurableKeys, OperationKey};
    use tokio_util::sync::CancellationToken;
    let f = readiness::Fixture::new();
    let registrations = Operations::default();
    for (claimed, early) in [(false, true), (true, true), (true, false)] {
        let mut input = request(&f);
        input.operation = format!("end-{claimed}-{early}");
        let key = OperationKey {
            owner: f.world.owner.clone(),
            tenant: "tenant".into(),
            operation: input.operation.clone(),
            keys: DurableKeys {
                tenant: input.owner.tenant().get(),
                principal: input.owner.get(),
            },
        };
        let open = open(&f, &input);
        let stop = CancellationToken::new();
        let active = registrations
            .register(key.clone(), &open, stop.clone())
            .unwrap();
        let prior = registrations.observe(&key).unwrap().unwrap();
        f.rt.block_on(open.begin().wait()).unwrap();
        if claimed {
            let (handle, effect) = open.begun().unwrap();
            f.db.control_signal(handle, effect).unwrap();
            bind_turn(&open, ControlIntent::End);
        }
        if !early {
            // The control wins between preparation and the actual writer
            // fence. The stale preparation can neither commit nor wake it.
            let (_, pending) = prior.prepare_cancel(&cancel(&input.operation)).unwrap();
            assert!((pending.valid)());
            active.committing().unwrap();
            assert!(!(pending.valid)());
            drop(pending);
            assert!(!stop.is_cancelled());
        }
        let (target, signal) = prior.prepare_cancel(&cancel(&input.operation)).unwrap();
        let decision = crate::session_runtime::replace_submit::cancel_reply(
            &format!("cancel-{}", input.operation),
            &target,
            1,
        )
        .unwrap();
        assert!(!stop.is_cancelled());
        assert!((signal.valid)());
        signal.publish();
        assert_eq!(decision.result.unwrap()["disposition"], "cancel_requested");
        assert_eq!(stop.is_cancelled(), early);
        let journal = f.world.store.clone();
        let mut pending = if early {
            assert!(active.committing().is_err());
            open.settle(journal, OfferOutcome::Cancelled).unwrap()
        } else {
            assert!(
                open.attempt.activating(),
                "confirmed control may still settle"
            );
            let witness = open
                .control_witness(
                    &input.parent.as_ref().unwrap().origin,
                    &input.operation,
                    input.source.expected_revision,
                    control::Applied::End {
                        connection_id: "connection-1",
                        ended: true,
                    },
                )
                .unwrap();
            open.completion(journal, finish::Answer::Control(witness))
        };
        let row = f.rt.block_on(pending.wait()).unwrap().value;
        active.publish(row).unwrap();
        let completed = active
            .status(&PeerOperationClaim {
                action: OperationAction::Get {
                    operation_id: input.operation.clone(),
                },
                conversation_id: None,
                session_id: None,
                connection_id: None,
            })
            .unwrap();
        assert_eq!(
            completed.state,
            if early {
                OperationState::Cancelled
            } else {
                OperationState::Completed
            }
        );
        let (terminal, _) = prior.prepare_cancel(&cancel(&input.operation)).unwrap();
        let later =
            crate::session_runtime::replace_submit::cancel_reply("later", &terminal, 2).unwrap();
        assert_eq!(later.result.unwrap()["disposition"], "already_terminal");
    }
}

#[test]
fn restart_does_not_redeliver_end_and_reholds_the_same_unconfirmed_stream_original() {
    use connect_session_runtime::capacity::{Kind, StreamStage};
    let f = readiness::Fixture::new();
    let input = request(&f);
    let start = f.world.cursor();
    let open = open(&f, &input);
    let original = input.original().unwrap();
    let active = readiness::register(&open);
    f.rt.block_on(open.begin().wait()).unwrap();
    active.committing().unwrap();
    drop(active);
    let op = open.op();
    drop(open);
    f.world.release_view();
    Arc::try_unwrap(f.db).ok().unwrap().close();
    let db = Arc::new(
        durable::Durable::open(
            &f.dir.path().join("offers.sqlite"),
            durable_open::test_config(2),
        )
        .unwrap(),
    );
    bind_recovery_writer(&f.world, &db);
    let recover = || {
        f.rt.block_on(recover_unfinished(
            &db,
            f.world.store.clone(),
            chrono::Utc::now().timestamp_millis() as u64,
        ))
        .unwrap()
    };
    let first = recover();
    assert_eq!(first.closed.len(), 1);
    assert_eq!(first.closed[0].op, op);
    assert_eq!(first.closed[0].status().unwrap(), durable::Status::Unknown);
    assert_eq!(first.rehold.len(), 1);
    assert_eq!(first.rehold[0].original, original);
    assert!(matches!(
        first.rehold[0].kind,
        Kind::Stream {
            stage: StreamStage::Later,
            ..
        }
    ));
    let again = recover();
    assert!(again.closed.is_empty());
    assert_eq!(again.rehold, first.rehold);
    let saved =
        f.rt.block_on(input.reserve(&db, f.world.store.clone()))
            .unwrap()
            .value;
    assert!(matches!(saved,Reservation::Replay(row) if row==first.closed[0]));
    let (world, db) = f.rt.block_on(restored_reader(f.world, db, first.rehold));
    let events = world.operation_events(&start);
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["data"]["data"]["state"], "unknown");
    world.release_view();
    Arc::try_unwrap(db).ok().unwrap().close();
}

fn request(f: &readiness::Fixture) -> Admission {
    let mut input = f.request.clone();
    input.parent = Some(end_binding(&input));
    input.operation = "end-1".into();
    input.ready = None;
    input.source.authority = Some(OperationAuthority::End(
        input.source.offer().unwrap().clone(),
    ));
    input
}

fn open(f: &readiness::Fixture, input: &Admission) -> Open {
    let journal = f.world.store.clone();
    let reply =
        f.rt.block_on(input.clone().reserve(&f.db, journal))
            .unwrap();
    let Reservation::New(open) = reply.value else {
        panic!("new End")
    };
    open
}

#[test]
fn stale_end_revision_is_an_accepted_conflict_without_dispatch_or_false_retirement() {
    let f = readiness::Fixture::new();
    let mut input = request(&f);
    input.source.expected_revision = Some(9);
    let start = f.world.cursor();
    let open = open(&f, &input);
    let registered = readiness::register(&open);
    let journal = f.world.store.clone();
    let mut finish = open.stale_revision(journal.clone()).unwrap();
    let row = f.rt.block_on(finish.wait()).unwrap().value;
    assert_eq!(row.command, Command::ConnectionEnd);
    assert_eq!(
        row.status().unwrap(),
        durable::Status::Failed(durable::FailureCode::Conflict)
    );
    registered.publish(row.clone()).unwrap();
    assert!(open.begun().is_err());
    let live = registered
        .status(&PeerOperationClaim {
            action: OperationAction::Get {
                operation_id: input.operation.clone(),
            },
            conversation_id: None,
            session_id: None,
            connection_id: None,
        })
        .unwrap();
    assert_eq!(live.state, OperationState::Failed);
    assert_eq!(live.command_type, "connection.end");
    let saved =
        f.rt.block_on(input.clone().reserve(&f.db, journal.clone()))
            .unwrap();
    assert!(matches!(saved.value, Reservation::Replay(r) if r==row));
    input.digest[0] ^= 1;
    assert!(matches!(
        f.rt.block_on(input.reserve(&f.db, journal)),
        Err(durable::Error::Conflict(_))
    ));
    let events = f.world.operation_events(&start);
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0]["data"]["data"]["state"], "accepted");
    assert_eq!(events[1]["data"]["data"]["state"], "failed");
}

#[test]
fn current_control_answer_must_agree_with_exact_command_origin_revision_and_generation() {
    let f = readiness::Fixture::new();
    let input = request(&f);
    let open = open(&f, &input);
    let active = readiness::register(&open);
    f.rt.block_on(open.begin().wait()).unwrap();
    let (handle, effect) = open.begun().unwrap();
    assert!(f.db.claim_offer(handle, effect).is_err());
    f.db.control_signal(handle, effect).unwrap();
    active.committing().unwrap();
    bind_turn(&open, ControlIntent::End);
    assert!(open.stale_revision(f.world.store.clone()).is_err());
    let mut terminal = open
        .settle(f.world.store.clone(), OfferOutcome::Unknown)
        .unwrap();
    let mut record = f.rt.block_on(terminal.wait()).unwrap().value;
    assert_eq!(record.status().unwrap(), durable::Status::Unknown);
    active.publish(record.clone()).unwrap();
    let mut source = input.source;
    let valid = json!({"connection_id":"connection-1","ended":true});
    for payload in [
        json!({"connection_id":"other","ended":true}),
        json!({"connection_id":"connection-1","ended":false}),
        json!({"connection_id":"connection-1","ended":true,"streams":[]}),
    ] {
        record.outcome = Some(serde_json::to_vec(&payload).unwrap());
        assert!(control::details(&record, &source, Some(1)).is_err());
    }
    record.outcome = Some(serde_json::to_vec(&valid).unwrap());
    assert_eq!(control::details(&record, &source, Some(1)).unwrap(), valid);
    record.command = Command::StreamSubscribe;
    source.expected_revision = Some(1);
    let selected = json!({"connection_id":"connection-1","command_type":"stream.subscribe","connection_generation":1,"expected_revision":1,"stream_revision":2,"resources_changed":true,"stream_bindings":null});
    record.outcome = Some(serde_json::to_vec(&selected).unwrap());
    assert_eq!(
        control::details(&record, &source, Some(1)).unwrap(),
        selected
    );
    for (key, wrong) in [
        ("connection_id", json!("other")),
        ("command_type", json!("stream.unsubscribe")),
        ("connection_generation", json!(2)),
        ("expected_revision", json!(2)),
        ("stream_revision", json!(0)),
        ("ended", json!(true)),
    ] {
        let mut altered = selected.clone();
        altered[key] = wrong;
        record.outcome = Some(serde_json::to_vec(&altered).unwrap());
        assert!(
            control::details(&record, &source, Some(1)).is_err(),
            "{key}"
        );
    }
}
