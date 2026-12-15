//! Submit through the Session writer and inspect the very same operation
//! through the HTTP and signed command authorizers. No physical media here.
use super::*;
use durable::OperationAuthority;

fn end(mut request: Admission) -> Admission {
    request.parent = Some(end_binding(&request));
    request.operation = "end-1".into();
    request.source.authority = Some(OperationAuthority::End(
        request.source.offer().unwrap().clone(),
    ));
    request.ready = None;
    request
}

fn status(world: &TestStore) -> Value {
    let mut message = get(world);
    message["payload"]["operation_id"] = json!("end-1");
    message
}

fn decision(world: &TestStore) -> Value {
    let mut message = cancel(world);
    message["payload"]["operation_id"] = json!("end-1");
    message
}

fn control_scope(action: &str) -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    // Held operation status no longer requires permission for a new offer.
    scope.operations = vec![action.to_owned(), "connection.end".into()];
    scope
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn current_http_scope_captured_before_release_retains_the_exact_committed_unknown() {
    use connect_protocol::transitions::{OperationAction, OperationState};
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("unknown-handoff.sqlite"));
    let service = activate(&world).await;
    let mut request = end(setup(&world));
    let runtime = service.canonical_runtime.get().unwrap();
    let key = enroll(&world, &runtime.durable, &mut request).await;
    let open = reserve(&world, &runtime.durable, request).await;
    let offers = runtime.replacer.get().unwrap().offers();
    let active = offers
        .register(key.clone(), &open, CancellationToken::new())
        .unwrap();
    open.begin().wait().await.unwrap();
    let (handle, effect) = open.begun().unwrap();
    runtime.durable.control_signal(handle, effect).unwrap();
    active.committing().unwrap();
    super::super::controls::bind_turn(
        &open,
        connect_session_runtime::connection::ControlIntent::End,
    );
    let claim = connect_store::PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: key.operation.clone(),
        },
        conversation_id: Some(world.conversation.clone()),
        session_id: Some("session".into()),
        connection_id: Some("connection-1".into()),
    };
    let (_, reader) = issue(&world, control_scope("operation.get")).await;
    let (grant, original) = runtime
        .authorize_runtime_operation(&reader, &claim)
        .await
        .unwrap()
        .unwrap();
    let RuntimeObservation::Offer(held) = original else {
        panic!("wrong owner")
    };
    assert_eq!(grant.offer_record(), Some(held.scope.record.as_str()));
    let committed = open
        .settle(world.store.clone(), OfferOutcome::Unknown)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    active.publish(committed).unwrap();
    drop(active);
    assert!(grant.current());
    assert!(offers.observe(&key).unwrap().is_none());
    let observed = held.respond(&claim).unwrap();
    assert_eq!(observed.state, OperationState::Unknown);
    assert_eq!(Some(observed.record_id.as_str()), grant.offer_record());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_end_cancel_is_pending_until_its_original_settles() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("end-live.sqlite"));
    let service = activate(&world).await;
    let mut request = end(setup(&world));
    let runtime = service.canonical_runtime.get().unwrap();
    let key = enroll(&world, &runtime.durable, &mut request).await;
    let open = reserve(&world, &runtime.durable, request).await;
    let stop = CancellationToken::new();
    let active = runtime
        .replacer
        .get()
        .unwrap()
        .offers()
        .register(key, &open, stop.clone())
        .unwrap();
    open.begin().wait().await.unwrap();
    let (_, reader) = issue(&world, control_scope("operation.get")).await;
    let (credential, canceller) = issue(&world, control_scope("operation.cancel")).await;
    let (_, other) = issue(&world, Scope::collaboration(vec!["*".into()])).await;
    http(&service, &other, status(&world), false).await;
    http(&service, &canceller, status(&world), false).await;
    http(&service, &reader, decision(&world), false).await;
    let mut foreign = decision(&world);
    foreign["connid"] = json!("other");
    http(&service, &canceller, foreign, false).await;
    assert!(!stop.is_cancelled());
    let before = world.cursor();
    let response = signed(&service, &world, credential, &decision(&world)).await;
    assert_eq!(response["type"], "operation.updated", "{response}");
    assert_eq!(
        response["payload"]["result"]["disposition"],
        "cancel_requested"
    );
    assert!(stop.is_cancelled());
    assert!(active.committing().is_err());
    let pending = http(&service, &reader, status(&world), true).await;
    assert_eq!(pending["command_type"], "connection.end");
    // OperationUpdated carries the disposition on the cancel reply. The
    // requested flag belongs to the original worker's OperationRecord.
    let retained = active
        .status(&connect_store::PeerOperationClaim {
            action: connect_protocol::transitions::OperationAction::Get {
                operation_id: "end-1".into(),
            },
            conversation_id: Some(world.conversation.clone()),
            session_id: Some("session".into()),
            connection_id: Some("connection-1".into()),
        })
        .unwrap();
    assert!(retained.cancel_requested);
    assert_eq!(pending["record_id"], retained.record_id);
    assert_ne!(pending["record_id"], response["payload"]["record_id"]);
    assert_eq!(pending["operation_id"], retained.operation_id);
    assert_eq!(pending["revision"], retained.revision);
    assert_eq!(pending["state"], "preparing");
    assert_eq!(pending["state"], json!(retained.state));
    assert!(pending["result"].is_null() && pending["problem"].is_null());
    assert_ne!(pending["state"], "cancelled");
    assert!(world.operation_events(&before).is_empty());
    let row = open
        .settle(world.store.clone(), OfferOutcome::Cancelled)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    active.publish(row).unwrap();
    drop(active);
    let completed = http(&service, &reader, status(&world), true).await;
    assert_eq!(completed["state"], "cancelled");
    assert_eq!(completed["record_id"], pending["record_id"]);
    let repeated = http(&service, &canceller, decision(&world), true).await;
    assert_eq!(repeated, response["payload"]);
    let mut later = decision(&world);
    later["operation_id"] = json!("second-decision");
    let late = http(&service, &canceller, later, true).await;
    assert_ne!(late["record_id"], repeated["record_id"]);
    assert_eq!(late["result"]["disposition"], "already_terminal");
    let events = world.operation_events(&before);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["data"]["data"]["state"], "cancelled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_unknown_end_has_no_retry_or_cancellation_worker() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("end-restart.sqlite"));
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let mut request = end(setup_on_writer(&world, &db).await);
    let key = enroll(&world, &db, &mut request).await;
    let open = reserve(&world, &db, request).await;
    let id = db.ids().encode(open.op());
    let active = readiness::register_for(&open, &key.tenant);
    open.begin().wait().await.unwrap();
    active.committing().unwrap();
    drop((active, open));
    world.release_view();
    Arc::try_unwrap(db).ok().unwrap().close();
    let world = world.reopen();
    let service = activate(&world).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let (_, reader) = issue(&world, control_scope("operation.get")).await;
    let (credential, canceller) = issue(&world, control_scope("operation.cancel")).await;
    let state = http(&service, &reader, status(&world), true).await;
    assert_eq!(state["record_id"], id);
    assert_eq!(state["state"], "unknown");
    assert_eq!(state["command_type"], "connection.end");
    assert!(runtime
        .replacer
        .get()
        .unwrap()
        .offers()
        .observe(&key)
        .unwrap()
        .is_none());
    let before = world.cursor();
    let response = signed(&service, &world, credential, &decision(&world)).await;
    assert_eq!(response["type"], "operation.updated", "{response}");
    let answer = &response["payload"];
    assert_ne!(answer["record_id"], id);
    assert_eq!(answer["result"]["state_at_decision"], "unknown");
    assert_eq!(answer["result"]["disposition"], "reconciliation_required");
    let http_answer = http(&service, &canceller, decision(&world), true).await;
    assert_eq!(http_answer["result"], answer["result"]);
    assert_eq!(http(&service, &reader, status(&world), true).await, state);
    assert!(world.operation_events(&before).is_empty());
}
