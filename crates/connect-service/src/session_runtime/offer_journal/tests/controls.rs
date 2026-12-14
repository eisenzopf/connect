//! These are writer and projection controls. Only the custodian can
//! observe actual physical End and obtain its R1 release in production.
use super::*;
use connect_protocol::transitions::{OperationAction, OperationState};
use connect_store::PeerOperationClaim;
use durable::{Command, OperationAuthority};
use serde_json::json;

fn request(f: &readiness::Fixture) -> Admission {
    let mut input = f.request.clone();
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
    active.committing().unwrap();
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
        assert!(control::details(&record, &source).is_err());
    }
    record.outcome = Some(serde_json::to_vec(&valid).unwrap());
    assert_eq!(control::details(&record, &source).unwrap(), valid);
    record.command = Command::StreamSubscribe;
    source.expected_revision = Some(1);
    let selected = json!({"connection_id":"connection-1","command_type":"stream.subscribe","connection_generation":1,"expected_revision":1,"stream_revision":2,"resources_changed":true,"stream_bindings":null});
    record.outcome = Some(serde_json::to_vec(&selected).unwrap());
    assert_eq!(control::details(&record, &source).unwrap(), selected);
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
        assert!(control::details(&record, &source).is_err(), "{key}");
    }
}
