//! Public status must remain Preparing while the real endpoint is expected
//! to confirm parameters. Only the adapter's answer and outcome are supplied.
use super::*;
use connect_store::{ControlSlot, PreparedControl};

fn query(operation: &str) -> PeerOperationClaim {
    PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: operation.into(),
        },
        conversation_id: None,
        session_id: None,
        connection_id: None,
    }
}

struct Issued {
    open: Open,
    active: Registered,
    key: OperationKey,
    slot: ControlSlot,
    plan: PreparedControl,
    stop: CancellationToken,
}

impl Issued {
    async fn new(
        world: &TestStore,
        db: &Arc<durable::Durable>,
        registry: &Operations,
        plan: PreparedControl,
        mut slot: ControlSlot,
    ) -> Self {
        let key = OperationKey {
            tenant: plan.tenant().into(),
            owner: plan.owner().into(),
            operation: plan.intent().operation_id.clone(),
            keys: DurableKeys {
                tenant: plan.keys().0,
                principal: plan.keys().1,
            },
        };
        let Reservation::New(open) = Admission::control(&plan)
            .unwrap()
            .reserve(db, world.store.clone())
            .await
            .unwrap()
            .value
        else {
            panic!("duplicate")
        };
        let stop = CancellationToken::new();
        let active = registry.register(key.clone(), &open, stop.clone()).unwrap();
        open.begin().wait().await.unwrap();
        let (handle, effect) = open.begun().unwrap();
        slot.dispatch(&plan, handle, effect).unwrap();
        if plan.intent().command == Command::Reconcile {
            let current = plan.subscription_record_id().unwrap();
            let turn = connect_session_runtime::RuntimeModel::compiled()
                .reconcile_subscription(
                    connect_session_runtime::connection::ControlFacts {
                        current_authority: true,
                        current_binding: true,
                        compatible: true,
                        expected_revision: plan.intent().expected_revision,
                        stream_revision: plan.stream_revision(),
                        ..Default::default()
                    },
                    current,
                    Some(current),
                )
                .unwrap();
            open.bind_control_turn(turn).unwrap();
        } else {
            super::super::super::controls::bind_turn(
                &open,
                connect_session_runtime::connection::ControlIntent::Subscribe,
            );
        }
        Self {
            open,
            active,
            key,
            slot,
            plan,
            stop,
        }
    }

    fn outcome(&self, change: bool) -> SelectionObservation {
        SelectionObservation {
            connection_id: self.plan.origin().connection_id().into(),
            command_type: self.plan.intent().command,
            connection_generation: self.plan.origin().generation(),
            expected_revision: self.plan.stream_revision(),
            stream_revision: self.plan.stream_revision() + u64::from(change),
            resources_changed: change,
            stream_bindings: None,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_current_answer_advances_the_original_visible_child() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("reoffer.sqlite"));
    let store = world.store.clone();
    let db = Arc::new(durable_open::open_for_store(&store, true).unwrap());
    store.bind_session_writer(&db).unwrap();
    crate::session_runtime::durable_keys::provision(&store, &db, &world.owner)
        .await
        .unwrap();
    let (lease, mut signed) = activate(&world, &db).await;
    let registry = Operations::default();
    let wait = || AuthorityWait::new(std::time::Duration::from_secs(2));
    signed.command = PeerCommand::NativeStream(Intent {
        command: Command::Subscribe,
        operation_id: "future".into(),
        conversation_id: world.conversation.clone(),
        session_id: "session".into(),
        connection_id: lease.origin().connection_id().into(),
        by_participant: None,
        expected_revision: Some(2),
        payload: json!({"subscriptions":[{"strm_id":"mic"}]}),
    });
    let parent = {
        let grant = store
            .admit_session_control_peer(&signed, &wait(), None)
            .unwrap()
            .unwrap();
        let plan = store.prepare_session_control(&grant).unwrap();
        let slot = plan.reserve(&store, &grant).unwrap();
        let mut user = Issued::new(&world, &db, &registry, plan, slot).await;
        user.active.committing().unwrap();
        assert!(user.active.await_parameters().is_err());
        let row = user
            .open
            .selection(store.clone(), &user.plan, &user.outcome(false))
            .unwrap()
            .wait()
            .await
            .unwrap()
            .value;
        user.active
            .publish_control(row, &user.plan, &mut user.slot)
            .unwrap();
        db.ids().encode(user.open.op())
    };

    for id in ["cancelled", "answered"] {
        let source = store
            .try_native_reconciliation_read(lease.origin())
            .unwrap();
        let (plan, slot) = store
            .prepare_session_reconciliation(
                lease.origin(),
                &source,
                id,
                json!({"streams":[],"sources":[],"resources_changed":true}),
            )
            .unwrap();
        let mut child = Issued::new(&world, &db, &registry, plan, slot).await;
        let gate = child.active.await_parameters().unwrap();
        let held = registry.observe(&child.key).unwrap().unwrap();
        let get = query(id);
        let first = held.respond(&get).unwrap();
        assert_eq!(first.state, OperationState::Preparing);
        assert_eq!(
            first.subscription_record_id.as_deref(),
            Some(parent.as_str())
        );
        assert_eq!(first.expected_revision, Some(2));
        assert!(gate.answered("other", 2).is_err());
        assert!(gate.answered(id, 3).is_err());
        assert!(child
            .open
            .selection(store.clone(), &child.plan, &child.outcome(true))
            .is_err());
        assert_eq!(held.respond(&get).unwrap().state, OperationState::Preparing);
        if id == "cancelled" {
            let cancel = PeerOperationClaim {
                action: OperationAction::Cancel {
                    operation_id: "stop".into(),
                    target_operation_id: id.into(),
                    reason: None,
                },
                ..query(id)
            };
            let (_, committed) = held.prepare_cancel(&cancel).unwrap();
            assert!(!child.stop.is_cancelled());
            assert!((committed.valid)());
            committed.publish();
            assert!(child.stop.is_cancelled());
            assert!(gate.answered(id, 2).is_err());
            let row = child
                .open
                .settle(store.clone(), OfferOutcome::Cancelled)
                .unwrap()
                .wait()
                .await
                .unwrap()
                .value;
            child
                .active
                .publish_control(row, &child.plan, &mut child.slot)
                .unwrap();
            child.slot.no_effect();
            assert_eq!(held.respond(&get).unwrap().state, OperationState::Cancelled);
            continue;
        }
        gate.answered(id, 2).unwrap();
        assert!(gate.answered(id, 2).is_err());
        let before = held.respond(&get).unwrap();
        assert_eq!(before.state, OperationState::Committing);
        let outcome = child.outcome(true);
        let failed = Arc::new(FailAfterInsert(store.clone()));
        assert!(matches!(
            child
                .open
                .selection(failed, &child.plan, &outcome)
                .unwrap()
                .wait()
                .await,
            Err(durable::Error::Storage)
        ));
        assert_eq!(
            held.respond(&get).unwrap().state,
            OperationState::Committing
        );
        child
            .open
            .attempt
            .lose_finish
            .store(true, std::sync::atomic::Ordering::Release);
        let row = child
            .open
            .retry_selected(store.clone())
            .unwrap()
            .wait()
            .await
            .unwrap()
            .value;
        assert_eq!(
            held.respond(&get).unwrap().state,
            OperationState::Committing
        );
        child
            .active
            .publish_control(row.clone(), &child.plan, &mut child.slot)
            .unwrap();
        let saved = held.respond(&get).unwrap();
        assert_eq!(saved.state, OperationState::Completed);
        assert_eq!(saved.record_id, first.record_id);
        assert_eq!(saved.subscription_record_id, first.subscription_record_id);
        let result = saved.result.as_ref().unwrap();
        assert_eq!(result["server_reconciliation"], true);
        assert_eq!(result["subscription_record_id"], parent);
        assert_eq!(result["stream_revision"], 3);
        let key = child.key.clone();
        drop((source, child, held));
        assert!(gate.answered(id, 2).is_err());
        let cold = registry
            .after_read(&key, saved.record_id.clone(), row, db.ids())
            .unwrap();
        signed.command = PeerCommand::Operation(get.clone());
        let proof = store
            .admit_runtime_offer_peer(&signed, &wait(), &cold.scope)
            .unwrap();
        assert_eq!(proof.offer_record(), Some(saved.record_id.as_str()));
        let replayed = cold.respond(&get).unwrap();
        assert_eq!(replayed.result, saved.result);
        assert_eq!(
            replayed.subscription_record_id,
            saved.subscription_record_id
        );
    }
}
