mod controls;
mod dispatch;
mod lifetime;
mod readiness;
mod receipts;
mod uncertainty;
use super::*;
use crate::session_runtime::{
    durable_open::{self, TestStore, TEST_KEYS},
    durable_sink::DurableError,
    replace_recovery::recover_unfinished,
};
use connect_protocol::{
    events::{SnapshotItem, SnapshotQuery},
    session_control::{Action, Request},
    Operation,
};
use connect_session_runtime::connection::OfferOutcome;

fn end_binding(request: &Admission) -> Arc<connect_store::ControlBinding> {
    let actor = request.source.offer().unwrap();
    Arc::new(
        connect_store::ControlBinding::new(
            connect_store::ControlOrigin {
                record_id: "parent-1".into(),
                connection_id: request.source.connection_id.clone().unwrap(),
                generation: 1,
                revision: 1,
                endpoint_id: "endpoint-1".into(),
                device_id: "device-1".into(),
                predecessor: None,
                participant_id: actor.actor_participant_id.clone(),
                membership_epoch: actor.actor_epoch,
            },
            request.digest,
        )
        .unwrap(),
    )
}

fn setup(world: &TestStore) -> Admission {
    let (offer, request) = inputs(world);
    world
        .store
        .execute(&world.key, &Operation::SessionControl { request })
        .unwrap();
    offer
}

/// Component tests own a metered writer or deliberately restart it. Use that
/// same writer for the real invite and join the owner before returning it.
async fn setup_on_writer(world: &TestStore, db: &Arc<durable::Durable>) -> Admission {
    setup_with_reply(world, db, None).await
}

async fn setup_with_reply(
    world: &TestStore,
    db: &Arc<durable::Durable>,
    reply: Option<Request>,
) -> Admission {
    use crate::session_runtime::{durable_keys::provision, membership_journal, replace_wiring};
    let store = &world.store;
    let keys = provision(store, db, &world.owner).await.unwrap();
    assert_eq!(keys, TEST_KEYS);
    for id in store.unprovisioned_session_identities().unwrap() {
        provision(store, db, &id).await.unwrap();
    }
    let (offer, request) = inputs(world);
    let mut commands = vec![(world.key.clone(), request)];
    if let Some(reply) = reply {
        let guest = offer
            .subjects
            .iter()
            .find(|name| *name != &world.owner)
            .unwrap();
        let expires = chrono::Utc::now().timestamp() + 600;
        let credential = store
            .issue(guest, connect_store::Scope::operator(), expires)
            .unwrap();
        commands.push((credential.id, reply));
    }
    let source = store
        .runtime_session_directory(&world.conversation)
        .unwrap();
    let tenant = connect_session_runtime::TenantId::new(store.installation_id().unwrap()).unwrap();
    let directory =
        Arc::new(membership_journal::Directory::test_provisioned(&tenant, &source).unwrap());
    let (owner, _replacer) = replace_wiring::start_owner(
        crate::RuntimeModel::compiled(),
        store.clone(),
        db.clone(),
        replace_wiring::recovered_capacity(Vec::new()).unwrap(),
        Arc::new(membership_journal::Catalog::load(db).await.unwrap()),
        Default::default(),
        Default::default(),
    );
    let writer = owner.membership.get().unwrap();
    for (credential, mut request) in commands {
        request.normalize().unwrap();
        let proof = store
            .admit_runtime_session(&credential, &request, None)
            .unwrap();
        assert_eq!(proof.generation, source.generation);
        let admission = writer
            .admission(
                directory.clone(),
                &proof,
                &request,
                None,
                store.limits().request_timeout_ms,
            )
            .unwrap();
        assert!(writer
            .views
            .allows(&directory, admission.session_k, &proof.actor, &request));
        writer.views.validate_media(&admission, &request).unwrap();
        let host = writer.host.clone();
        writer
            .execute(
                admission,
                request,
                move || proof.current(),
                move |slot, decision| host.dispatch(slot, decision),
            )
            .await
            .unwrap();
    }
    assert!(
        owner
            .shutdown_until(tokio::time::Instant::now() + std::time::Duration::from_secs(3))
            .await
    );
    offer
}

fn inputs(world: &TestStore) -> (Admission, Request) {
    let scope = world.replacement_authority("connection-1");
    let page = world
        .store
        .conversation_snapshot(
            &world.key,
            &world.conversation,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap();
    let peer = page
        .items
        .iter()
        .find_map(|item| match item {
            SnapshotItem::Participant(member) if member.identity_id == scope.retained_identity => {
                Some(member.participant_id.clone())
            }
            _ => None,
        })
        .unwrap();
    let request = Request {
        operation_id: "invite".into(),
        conversation_id: world.conversation.clone(),
        session_id: "session".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![peer],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: serde_json::json!({"audio":["opus"]}),
        },
    };
    let mut subjects = vec![world.owner.clone(), scope.retained_identity];
    subjects.sort();
    let offer = Admission {
        owner: durable::PrincipalKey::new(
            durable::TenantKey::new(TEST_KEYS.tenant),
            TEST_KEYS.principal,
        ),
        identity: world.owner.clone(),
        operation: "offer-1".into(),
        digest: [1; 32],
        ready: Some(ready::Scope::fixture()),
        parent: None,
        source: durable::OperationSource {
            conversation_id: world.conversation.clone(),
            session_id: "session".into(),
            connection_id: Some("connection-1".into()),
            expected_revision: None,
            authority: Some(durable::OperationAuthority::Offer(
                durable::OfferAuthority {
                    actor_participant_id: scope.actor_participant_id,
                    actor_epoch: scope.actor_epoch,
                    initiator_identity: world.owner.clone(),
                },
            )),
        },
        subjects,
        audience: None,
        conversation: world.conversation_k,
        until: chrono::Utc::now().timestamp_millis() + 60000,
    };
    (offer, request)
}

struct FailAfterInsert(Arc<connect_store::Store>);
impl JournalWriter for FailAfterInsert {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()> {
        self.0.append_in(tx, entries)?;
        Err(durable::Error::Storage)
    }
    fn unit(&self) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        self.0.unit()
    }
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>> {
        self.0.conversation_in(tx, key)
    }
}

#[test]
fn admission_and_finish_are_atomic_and_a_replay_cannot_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let world = TestStore::create(&path);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let db = Arc::new(durable::Durable::open(&path, durable_open::test_config(1)).unwrap());
    let request = rt.block_on(setup_on_writer(&world, &db));
    let start = world.cursor();
    let refused = Arc::new(FailAfterInsert(world.store.clone()));
    let write =
        |journal: Arc<dyn JournalWriter>| rt.block_on(request.clone().reserve(&db, journal));
    assert!(matches!(
        write(refused.clone()),
        Err(durable::Error::Storage)
    ));
    assert!(world.operation_events(&start).is_empty());
    let accepted = write(world.store.clone()).unwrap();
    let Reservation::New(open) = accepted.value else {
        panic!("rolled-back accept survived")
    };
    assert!(matches!(
        write(world.store.clone()).unwrap().value,
        Reservation::Replay(_)
    ));
    let stored = || durable_open::test_stored(&db, &rt, &request.operation);
    assert_eq!(stored().status().unwrap(), durable::Status::Accepted);
    let active = rt.block_on(readiness::activate(&db, &open));
    let finish = |journal: Arc<dyn JournalWriter>| {
        rt.block_on(
            open.ready(
                journal,
                &readiness::observation(&open),
                &readiness::bindings(),
            )
            .unwrap()
            .wait(),
        )
    };
    assert!(matches!(finish(refused), Err(durable::Error::Storage)));
    assert_eq!(stored().status().unwrap(), durable::Status::Committing);
    assert_eq!(world.operation_events(&start).len(), 1);
    let done = finish(world.store.clone()).unwrap();
    assert_eq!(done.value.op, open.op());
    assert_eq!(stored().status().unwrap(), durable::Status::Succeeded);
    assert!(matches!(
        finish(world.store.clone()),
        Err(durable::Error::Conflict(_))
    ));
    active.publish(done.value.clone()).unwrap();
    let Reservation::Replay(replay) = write(world.store.clone()).unwrap().value else {
        panic!("duplicate dispatch")
    };
    assert_eq!(replay, done.value);
    let events = world.operation_events(&start);
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0]["kind"], "operation_accepted");
    assert_eq!(events[1]["data"]["data"]["state"], "completed");
    eprintln!(
        "offer journal data statements accept={} finish={}",
        accepted.cost.data_statements(),
        done.cost.data_statements()
    );
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[test]
fn restart_closes_once_and_retry_preserves_the_original_scope() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let world = TestStore::create(&path);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let first = Arc::new(durable::Durable::open(&path, durable_open::test_config(1)).unwrap());
    let request = rt.block_on(setup_on_writer(&world, &first));
    let start = world.cursor();
    let Reservation::New(old) = rt
        .block_on(request.clone().reserve(&first, world.store.clone()))
        .unwrap()
        .value
    else {
        panic!()
    };
    Arc::try_unwrap(first).ok().unwrap().close();
    let db = Arc::new(durable::Durable::open(&path, durable_open::test_config(2)).unwrap());
    let recover = || {
        rt.block_on(recover_unfinished(
            &db,
            world.store.clone(),
            chrono::Utc::now().timestamp_millis() as u64,
        ))
        .unwrap()
    };
    let result = recover();
    assert_eq!(result.closed.len(), 1);
    assert_eq!(
        result.closed[0].status().unwrap(),
        durable::Status::Interrupted
    );
    assert!(result.rehold.is_empty());
    assert!(recover().closed.is_empty());
    let mut changed = request.clone();
    changed.subjects.retain(|name| name == &world.owner);
    assert!(matches!(
        rt.block_on(changed.reserve(&db, world.store.clone())),
        Err(durable::Error::Conflict(_))
    ));
    let Reservation::New(retry) = rt
        .block_on(request.reserve(&db, world.store.clone()))
        .unwrap()
        .value
    else {
        panic!()
    };
    assert_eq!(old.op(), retry.op());
    assert!(rt
        .block_on(old.finish(&db, world.store.clone(), finish::Answer::Cancelled))
        .is_err());
    let done = rt
        .block_on(
            retry
                .settle(world.store.clone(), OfferOutcome::Cancelled)
                .unwrap()
                .wait(),
        )
        .unwrap();
    assert_eq!(done.value.accepted_revision, 3);
    let events = world.operation_events(&start);
    let states: Vec<_> = events
        .iter()
        .map(|e| e["data"]["data"]["state"].as_str().unwrap())
        .collect();
    assert_eq!(states, ["accepted", "failed", "accepted", "cancelled"]);
    Arc::try_unwrap(db).ok().unwrap().close();
}
