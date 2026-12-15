//! The operation ID alone is never enough. Verify the real HTTP and signed
//! grants, exact receipt identity and lookup cost across worker turnover.
mod controls;
use super::*;
use crate::session_runtime::{
    durable_binding::DurableBinding,
    durable_keys::provision,
    durable_sink::OperationKey,
    operation_wire_fixture::signed,
    replace::observation::{Lookup, RuntimeObservation},
};
use crate::{Service, StoreCredentialBinding, StoreValidator};
use connect_store::Scope;
use rvoip_auth_core::{bearer::ValidatedBearer, BearerValidator};
use rvoip_uctp::v2::Envelope;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

#[test]
fn a_registered_replay_requires_the_original_get_scope_without_cancelling() {
    use connect_protocol::transitions::OperationAction;
    let f = readiness::Fixture::new();
    let open = f.open("offer-1");
    let live = readiness::register(&open);
    let current = connect_store::PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: "offer-1".into(),
        },
        conversation_id: Some(f.world.conversation.clone()),
        session_id: Some("session".into()),
        connection_id: Some("connection-1".into()),
    };
    let before = live.status(&current).unwrap();
    let changes: &[fn(&mut connect_store::PeerOperationClaim)] = &[
        |claim| claim.session_id = Some("other".into()),
        |claim| claim.connection_id = Some("other".into()),
        |claim| claim.conversation_id = Some("other".into()),
        |claim| {
            claim.action = OperationAction::Get {
                operation_id: "other".into(),
            }
        },
        |claim| {
            claim.action = OperationAction::Cancel {
                operation_id: "cancel".into(),
                target_operation_id: "offer-1".into(),
                reason: None,
            }
        },
    ];
    for change in changes {
        let mut wrong = current.clone();
        change(&mut wrong);
        assert!(live.status(&wrong).is_err());
    }
    let after = live.status(&current).unwrap();
    assert_eq!(before.record_id, after.record_id);
    assert_eq!(before.revision, after.revision);
    assert!(!after.cancel_requested);
    let row = f.row("offer-1");
    assert!(open.request.matches_record(&row));
    let mut changed = row.clone();
    let durable::OperationAuthority::Offer(actor) = Arc::make_mut(changed.source.as_mut().unwrap())
        .authority
        .as_mut()
        .unwrap()
    else {
        panic!()
    };
    actor.actor_epoch += 1;
    assert!(!open.request.matches_record(&changed));
    let mut changed = row.clone();
    changed.journal = Some(row.journal.unwrap() + 1);
    assert!(!open.request.matches_record(&changed));
}

async fn issue(world: &TestStore, scope: Scope) -> (ValidatedBearer, StoreCredentialBinding) {
    let expiry = chrono::Utc::now().timestamp() + 600;
    let key = world.store.issue(&world.owner, scope, expiry).unwrap();
    let credential = StoreValidator::canonical(world.store.clone())
        .validate_credential(&key.token)
        .await
        .unwrap();
    let binding = StoreCredentialBinding::from_validated(&world.store, &credential).unwrap();
    (credential, binding)
}

async fn http(
    service: &Arc<Service>,
    binding: &StoreCredentialBinding,
    request: Value,
    accepted: bool,
) -> Value {
    let (status, response) = service
        .execute_canonical_http(binding.clone(), Envelope::from_value(request).unwrap())
        .await
        .unwrap();
    let first = &response.envelopes[0];
    assert_eq!(status == 200, accepted, "{first}");
    assert_eq!(
        first["type"],
        if accepted {
            "operation.updated"
        } else {
            "error"
        }
    );
    first["payload"].clone()
}

fn get(world: &TestStore) -> Value {
    json!({"v":2,"type":"operation.get","id":"offer-status","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":"session","connid":"connection-1",
        "payload":{"operation_id":"offer-1"}})
}

fn cancel(world: &TestStore) -> Value {
    let mut message = get(world);
    message["id"] = json!("request-cancel");
    message["type"] = json!("operation.cancel");
    message["operation_id"] = json!("decision");
    message
}

fn cancel_only() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.retain(|op| op != "operation.get");
    scope.operations.push("operation.cancel".into());
    scope
}

async fn enroll(world: &TestStore, db: &durable::Durable, request: &mut Admission) -> OperationKey {
    let keys = provision(&world.store, db, &world.owner).await.unwrap();
    request.owner =
        durable::PrincipalKey::new(durable::TenantKey::new(keys.tenant), keys.principal);
    OperationKey {
        tenant: world
            .store
            .identity_durable_keys(&world.owner)
            .unwrap()
            .tenant_id,
        owner: world.owner.clone(),
        operation: request.operation.clone(),
        keys,
    }
}

async fn reserve(world: &TestStore, db: &Arc<durable::Durable>, request: Admission) -> Open {
    let Reservation::New(open) = request
        .reserve(db, world.store.clone())
        .await
        .unwrap()
        .value
    else {
        panic!("original offer was not new")
    };
    open
}

async fn activate(world: &TestStore) -> Arc<Service> {
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    service
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_dispatchers_read_the_original_offer_after_restart_without_a_replace_grant() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("cold.sqlite"));
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let mut request = setup_on_writer(&world, &db).await;
    let key = enroll(&world, &db, &mut request).await;
    let open = reserve(&world, &db, request).await;
    let record = db.ids().encode(open.op());
    const DETAILS: &[u8] = br#"{"streams":["mic"],"stream_revision":2,"participant_revision":4}"#;
    let active = readiness::activate(&db, &open).await;
    let done = open
        .ready(
            world.store.clone(),
            &readiness::observation(&open),
            &readiness::bindings(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    active.publish(done.clone()).unwrap();
    drop((active, open));
    world.release_view();
    Arc::try_unwrap(db).ok().unwrap().close();
    let world = world.reopen();
    let service = activate(&world).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let before = runtime.durable.counters().live_operations;
    let (credential, reader) = issue(&world, Scope::collaboration(vec!["*".into()])).await;
    assert!(!reader.may_replace);
    let request = get(&world);
    let answer = http(&service, &reader, request.clone(), true).await;
    assert_eq!(answer["record_id"], record);
    assert_eq!(answer["operation_id"], key.operation);
    assert_eq!(answer["command_type"], "connection.offer");
    assert_eq!(answer["state"], "completed");
    assert_eq!(answer["revision"], done.revision);
    assert_eq!(
        answer["result"],
        serde_json::from_slice::<Value>(DETAILS).unwrap()
    );
    assert!(answer.get("native_replacement_prepared").is_none());
    assert_eq!(
        signed(&service, &world, credential, &request).await["payload"],
        answer
    );
    let (_, canceller) = issue(&world, cancel_only()).await;
    let wake = service.changed.notified();
    tokio::pin!(wake);
    assert!(!wake.as_mut().enable());
    let result = http(&service, &canceller, cancel(&world), true).await;
    assert!(!wake.as_mut().enable(), "terminal cancel woke every reader");
    service.notify_changed();
    assert!(wake.as_mut().enable(), "waiter must observe a real wake");
    assert_ne!(result["record_id"], record);
    assert_eq!(
        http(&service, &canceller, cancel(&world), true).await,
        result
    );
    assert_eq!(result["operation_id"], "decision");
    assert_eq!(result["result"]["disposition"], "already_terminal");

    let mut wrong = request.clone();
    wrong["connid"] = json!("other");
    http(&service, &reader, wrong, false).await;
    let mut unsupported = cancel(&world);
    unsupported["type"] = json!("operation.reconcile");
    unsupported["payload"]["outcome"] = json!("completed");
    unsupported["payload"]["evidence_id"] = json!("unsupported");
    let (_, operator) = issue(&world, Scope::operator()).await;
    let denied = http(&service, &operator, unsupported, false).await;
    assert_eq!(denied["code"], 403, "{denied}");
    let (_, narrow) = issue(&world, Scope::collaboration(vec![world.owner.clone()])).await;
    http(&service, &narrow, request.clone(), false).await;
    let mut replace = Scope::collaboration(vec!["*".into()]);
    replace.operations.push("connection.replace".into());
    let (_, controller) = issue(&world, replace).await;
    let collision = json!({"v":2,"type":"connection.replace","id":"colliding-command",
        "ts":chrono::Utc::now(),"cid":world.conversation,"sid":"session","connid":"connection-1",
        "operation_id":key.operation,"expected_revision":3,
        "payload":{"retained_connid":"peer","endpoint_id":"phone"}});
    let conflict = http(&service, &controller, collision, false).await;
    assert_eq!(conflict["code"], 409, "{conflict}");
    assert_eq!(runtime.durable.counters().live_operations, before);
    assert_eq!(http(&service, &reader, request.clone(), true).await, answer);
    let admin = world.store.revalidate(&world.key).unwrap();
    world.store.revoke(&admin, reader.credential_id()).unwrap();
    assert!(service
        .execute_canonical_http(reader, Envelope::from_value(request).unwrap())
        .await
        .is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn current_signed_cancel_reaches_only_the_registered_offer_and_its_terminal_is_durable() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("live.sqlite"));
    let service = activate(&world).await;
    let mut request = setup(&world);
    let runtime = service.canonical_runtime.get().unwrap();
    let key = enroll(&world, &runtime.durable, &mut request).await;
    let open = reserve(&world, &runtime.durable, request).await;
    let stop = CancellationToken::new();
    let offers = runtime.replacer.get().unwrap().offers();
    let active = offers.register(key.clone(), &open, stop.clone()).unwrap();
    open.begin().wait().await.unwrap();
    readiness::claim(&runtime.durable, &open);
    let (credential, canceller) = issue(&world, cancel_only()).await;
    let (_, reader) = issue(&world, Scope::collaboration(vec!["*".into()])).await;
    assert!(!canceller.may_read_operation && !canceller.may_replace);
    http(&service, &reader, cancel(&world), false).await;
    http(&service, &canceller, get(&world), false).await;
    let mut wrong = cancel(&world);
    wrong["sid"] = json!("wrong");
    http(&service, &canceller, wrong, false).await;
    assert!(!stop.is_cancelled());
    let initial = http(&service, &reader, get(&world), true).await;
    assert_eq!(initial["state"], "preparing");
    let reply = signed(&service, &world, credential, &cancel(&world)).await;
    assert_eq!(reply["type"], "operation.updated", "{reply}");
    assert_ne!(reply["payload"]["record_id"], initial["record_id"]);
    assert_eq!(reply["payload"]["operation_id"], "decision");
    assert_eq!(
        reply["payload"]["result"],
        json!({
            "target_operation_id": "offer-1",
            "state_at_decision": "preparing",
            "disposition": "cancel_requested"
        })
    );
    assert!(stop.is_cancelled());
    assert!(active.committing().is_err());
    let cancelled = open
        .settle(world.store.clone(), OfferOutcome::Cancelled)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    active.publish(cancelled).unwrap();
    let final_reply = http(&service, &reader, get(&world), true).await;
    assert_eq!(final_reply["state"], "cancelled");
    assert_eq!(final_reply["record_id"], initial["record_id"]);
    drop(active);
    assert!(offers.observe(&key).unwrap().is_none());
    assert_eq!(
        http(&service, &reader, get(&world), true).await,
        final_reply
    );

    // Lose the signed response. The target progressed, but an HTTP retry and
    // a direct read must still report the original preparing observation.
    let mut decision_get = get(&world);
    decision_get.as_object_mut().unwrap().remove("connid");
    decision_get["payload"]["operation_id"] = json!("decision");
    let original = reply["payload"].clone();
    assert_eq!(
        http(&service, &canceller, cancel(&world), true).await,
        original
    );
    assert_eq!(
        http(&service, &reader, decision_get.clone(), true).await,
        original
    );
    let mut crossed = decision_get.clone();
    crossed["connid"] = json!("connection-1");
    http(&service, &reader, crossed, false).await;
    let mut changed = cancel(&world);
    changed["payload"]["reason"] = json!("changed");
    assert_eq!(
        http(&service, &canceller, changed, false).await["code"],
        409
    );
    let keys = key.keys;
    let entry = runtime
        .durable
        .read(move |r| r.session_original(keys.tenant, keys.principal, "decision"))
        .await
        .unwrap()
        .value
        .unwrap();
    assert!(entry.fact.deliveries.is_empty());
    assert_eq!(
        entry.fact.subject_kind,
        crate::session_runtime::replace::decisions::SUBJECT
    );
    let admin = world.store.revalidate(&world.key).unwrap();
    world
        .store
        .revoke(&admin, canceller.credential_id())
        .unwrap();
    assert!(service
        .execute_canonical_http(canceller, Envelope::from_value(cancel(&world)).unwrap())
        .await
        .is_err());
    drop((reader, open, admin));
    service.drain_canonical_runtime().await.unwrap();
    drop(service);

    let world = world.reopen();
    let service = activate(&world).await;
    let (_, canceller) = issue(&world, cancel_only()).await;
    assert_eq!(
        http(&service, &canceller, cancel(&world), true).await,
        original
    );
    let (_, reader) = issue(&world, Scope::collaboration(vec!["*".into()])).await;
    assert_eq!(http(&service, &reader, decision_get, true).await, original);
    let runtime = service.canonical_runtime.get().unwrap();
    let last = runtime
        .durable
        .read(move |r| r.session_original(keys.tenant, keys.principal, "decision"))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(entry, last);
}

#[test]
fn the_shared_lookup_uses_only_the_recovered_index_and_live_owners() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("meter.sqlite"));
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let mut request = rt.block_on(setup_on_writer(&world, &db));
    let key = rt.block_on(enroll(&world, &db, &mut request));
    let open = rt.block_on(reserve(&world, &db, request));
    let sink = DurableBinding::new(db.clone(), world.store.clone(), rt.handle().clone());
    let identify = || {
        let Some(RuntimeObservation::Offer(offer)) = sink.lookup(&key).unwrap() else {
            panic!("wrong operation type")
        };
        assert_eq!(offer.scope.record, db.ids().encode(open.op()));
    };
    identify();
    assert_eq!(sink.spent().data_statements(), 0);
    let active = sink
        .offers
        .register(key.clone(), &open, CancellationToken::new())
        .unwrap();
    for _ in 0..128 {
        identify();
    }
    assert_eq!(sink.spent().data_statements(), 0);
    let mut foreign = key.clone();
    foreign.keys.principal += 1;
    assert!(sink.lookup(&foreign).unwrap().is_none());
    // The ordered writer excludes an unclaimed principal locally. A name
    // hit would still need the original scope and current authority.
    assert_eq!(sink.spent().data_statements(), 0);
    let stale = sink.offers.observe(&key).unwrap().unwrap();
    drop(active);
    let late = connect_store::PeerOperationClaim {
        action: connect_protocol::transitions::OperationAction::Cancel {
            operation_id: "late-cancel".into(),
            target_operation_id: key.operation.clone(),
            reason: None,
        },
        conversation_id: None,
        session_id: None,
        connection_id: None,
    };
    assert!(stale.prepare_cancel(&late).is_err());
    identify();
    assert_eq!(sink.spent().data_statements(), 0);
    assert_eq!(db.counters().live_operations, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_device_status_needs_current_scope_on_http_and_signed_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("retired.sqlite"));
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let mut request = setup_on_writer(&world, &db).await;
    let key = enroll(&world, &db, &mut request).await;
    let open = reserve(&world, &db, request).await;
    let done = open
        .finish(&db, world.store.clone(), finish::Answer::Cancelled)
        .await
        .unwrap();
    assert_eq!(done.value.status().unwrap(), durable::Status::Cancelled);
    drop(open);
    db.close_period().await.unwrap();
    assert_eq!(db.purge_operations(i64::MAX, 32).await.unwrap().removed, 1);
    world.release_view();
    Arc::try_unwrap(db).ok().unwrap().close();
    let world = world.reopen();
    let service = activate(&world).await;
    let (credential, reader) = issue(&world, Scope::collaboration(vec!["*".into()])).await;
    let request = get(&world);
    assert_eq!(request["payload"]["operation_id"], key.operation);
    let answer = http(&service, &reader, request.clone(), false).await;
    assert_eq!(answer["code"], 410, "{answer}");
    assert_eq!(answer["reason"], "operation_gone");
    assert!(answer.get("result").is_none());
    assert_eq!(
        signed(&service, &world, credential, &request).await["payload"],
        answer
    );
    let (_, narrow) = issue(&world, Scope::collaboration(vec![world.owner.clone()])).await;
    assert_eq!(
        http(&service, &narrow, request.clone(), false).await["code"],
        403
    );
    let mut crossed = request;
    crossed["connid"] = json!("unrelated");
    assert_eq!(http(&service, &reader, crossed, false).await["code"], 403);
}
