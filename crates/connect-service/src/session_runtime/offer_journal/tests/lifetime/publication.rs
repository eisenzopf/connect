//! An actual signed preparation, writer and retained reader. Only the
//! adapter observations are supplied by this test.
use super::*;
mod reconciliation;
use crate::session_runtime::durable_sink::{DurableKeys, OperationKey};
use connect_protocol::{
    native_streams::{Command, Intent, SelectionObservation},
    transitions::{OperationAction, OperationState},
};
use connect_store::PeerOperationClaim;
use tokio_util::sync::CancellationToken;

pub(super) async fn activate(
    world: &TestStore,
    db: &Arc<durable::Durable>,
) -> (connect_store::SessionOfferLease, PeerAuthorityRequest) {
    let journal = world.store.clone();
    let (prepared, proof, _, request) = planned(world, db).await;
    let admission = Admission::from_signed(&prepared, proof.expires_at()).unwrap();
    let Reservation::New(open) = admission.reserve(db, journal.clone()).await.unwrap().value else {
        panic!("new offer")
    };
    let live = readiness::register_for(&open, prepared.session_tenant().unwrap());
    open.begin().wait().await.unwrap();
    let (handle, signal) = open.begun().unwrap();
    let lease = journal
        .session_offer_lease(&prepared, &proof, db.claim_offer(handle, signal).unwrap())
        .unwrap();
    drop(proof);
    open.registered(&lease).unwrap();
    live.committing().unwrap();
    let mut observed = readiness::observation(&open);
    observed.runtime_connection_id = prepared.view().runtime_connection_id.clone();
    observed.endpoint_id = prepared.view().connection.endpoint_id.clone();
    let row = open
        .ready(journal, &observed, &readiness::bindings())
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    lease.publish_ready(&row).unwrap();
    live.publish(row).unwrap();
    (lease, request)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_observation_sees_success_only_after_the_stream_or_quality_receipt_is_published() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("publications.sqlite"));
    let store = world.store.clone();
    let db = Arc::new(durable_open::open_for_store(&store, true).unwrap());
    store.bind_session_writer(&db).unwrap();
    crate::session_runtime::durable_keys::provision(&store, &db, &world.owner)
        .await
        .unwrap();
    let (lease, mut signed) = activate(&world, &db).await;
    let registry = Operations::default();
    for (name, command, rev, body) in [
        (
            "quality",
            Command::Update,
            2,
            json!({"action":"quality","quality_interval_ms":900}),
        ),
        (
            "select",
            Command::Subscribe,
            2,
            json!({"subscriptions":[{"strm_id":"mic"}]}),
        ),
        (
            "unselect",
            Command::Unsubscribe,
            3,
            json!({"strm_ids":["mic"]}),
        ),
        (
            "unknown",
            Command::Update,
            4,
            json!({"action":"quality","quality_interval_ms":700}),
        ),
    ] {
        let wire = Intent {
            command,
            operation_id: name.into(),
            conversation_id: world.conversation.clone(),
            session_id: "session".into(),
            connection_id: lease.origin().connection_id().into(),
            by_participant: None,
            expected_revision: Some(rev),
            payload: body,
        };
        signed.command = PeerCommand::NativeStream(wire.clone());
        let wait = || AuthorityWait::new(std::time::Duration::from_secs(2));
        let proof = store
            .admit_session_control_peer(&signed, &wait(), None)
            .unwrap()
            .unwrap();
        let plan = store.prepare_session_control(&proof).unwrap();
        assert_eq!(plan.stream_revision(), rev);
        let mut slot = plan.reserve(&store, &proof).unwrap();
        let admission = Admission::control(&plan).unwrap();
        let key = OperationKey {
            tenant: plan.tenant().into(),
            owner: plan.owner().into(),
            operation: name.into(),
            keys: DurableKeys {
                tenant: plan.keys().0,
                principal: plan.keys().1,
            },
        };
        let Reservation::New(open) = admission
            .clone()
            .reserve(&db, store.clone())
            .await
            .unwrap()
            .value
        else {
            panic!("new control")
        };
        // Pause the first lookup immediately after its memory miss.
        assert!(registry.observe(&key).unwrap().is_none());
        let active = registry
            .register(key.clone(), &open, CancellationToken::new())
            .unwrap();
        let held = registry.observe(&key).unwrap().unwrap();
        let query = PeerOperationClaim {
            action: OperationAction::Get {
                operation_id: name.into(),
            },
            conversation_id: None,
            session_id: None,
            connection_id: None,
        };
        open.begin().wait().await.unwrap();
        let (handle, effect) = open.begun().unwrap();
        slot.dispatch(&plan, handle, effect).unwrap();
        active.committing().unwrap();
        use connect_session_runtime::connection::ControlIntent;
        super::super::controls::bind_turn(
            &open,
            match command {
                Command::Update => ControlIntent::Quality,
                Command::Subscribe => ControlIntent::Subscribe,
                Command::Unsubscribe => ControlIntent::Unsubscribe,
                _ => unreachable!(),
            },
        );
        let failed = Arc::new(FailAfterInsert(store.clone()));
        let pending = match name {
            "unknown" => open.settle(failed, OfferOutcome::Unknown),
            "quality" => {
                assert!(open.quality(store.clone(), &plan, 701).is_err());
                open.quality(failed, &plan, 900)
            }
            _ => {
                let mut result = SelectionObservation {
                    connection_id: wire.connection_id.clone(),
                    command_type: command,
                    connection_generation: 2,
                    expected_revision: rev,
                    stream_revision: rev + 1,
                    resources_changed: false,
                    stream_bindings: None,
                };
                assert!(open.selection(store.clone(), &plan, &result).is_err());
                result.connection_generation = 1;
                open.selection(failed, &plan, &result)
            }
        };
        assert!(matches!(
            pending.unwrap().wait().await,
            Err(durable::Error::Storage)
        ));
        assert_eq!(
            held.respond(&query).unwrap().state,
            OperationState::Committing
        );
        open.attempt
            .lose_finish
            .store(true, std::sync::atomic::Ordering::Release);
        let (send, notices) = std::sync::mpsc::sync_channel(2);
        let listener: Arc<dyn connect_store::StoreChangeSignal> =
            Arc::new(super::super::Notices(send));
        store.register_store_changes(&listener).unwrap();
        let row = open
            .retry_selected(store.clone())
            .unwrap()
            .wait()
            .await
            .unwrap()
            .value;
        let id = db.ids().encode(open.op());
        let historical = Observation::stored(&key, id.clone(), row.clone(), &db).unwrap();
        assert_ne!(
            historical.respond(&query).unwrap().state,
            OperationState::Committing
        );
        let racing = registry
            .after_read(&key, id.clone(), row.clone(), &db)
            .unwrap();
        assert_eq!(
            racing.respond(&query).unwrap().state,
            OperationState::Committing
        );
        assert!(registry
            .after_read(&key, "other".into(), row.clone(), &db)
            .is_err());
        for field in 0..4 {
            let mut changed = row.clone();
            match field {
                0 => changed.digest[0] ^= 1,
                1 => changed.accepted_revision += 1,
                2 => changed.owner_epoch += 1,
                _ => changed.command = durable::Command::ConnectionEnd,
            }
            assert!(registry.after_read(&key, id.clone(), changed, &db).is_err());
        }
        assert_eq!(
            held.respond(&query).unwrap().state,
            OperationState::Committing
        );
        assert!(plan.check(&store, &proof).is_ok());
        if name != "unknown" {
            assert!(
                active.publish(row.clone()).is_err(),
                "generic status cannot bypass the physical slot"
            );
            let other = store.prepare_session_control(&proof).unwrap();
            assert!(active
                .publish_control(row.clone(), &other, &mut slot)
                .is_err());
            let mut changed = row.clone();
            changed.revision += 1;
            assert!(active.publish_control(changed, &plan, &mut slot).is_err());
            assert_eq!(
                held.respond(&query).unwrap().state,
                OperationState::Committing
            );
        }
        assert!(notices.try_recv().is_err(), "no wake before publication");
        active
            .publish_control(row.clone(), &plan, &mut slot)
            .unwrap();
        assert!(active
            .publish_control(row.clone(), &plan, &mut slot)
            .is_err());
        let seen = held.respond(&query).unwrap();
        let notice = notices
            .try_recv()
            .expect("one wake after exact publication");
        assert_eq!(notice.owner_id, key.owner);
        assert_eq!(notice.operation_id, name);
        assert_eq!(notice.record_id, id);
        assert_eq!(notice.state, seen.state.as_str());
        assert_eq!(notice.revision, seen.revision);
        assert!(!notice.progress);
        assert!(
            notices.try_recv().is_err(),
            "a replay cannot emit a second wake"
        );
        assert_eq!(racing.respond(&query).unwrap().state, seen.state);
        drop(active);
        assert_eq!(held.respond(&query).unwrap().state, seen.state);
        drop(slot);
        if name == "unknown" {
            assert_eq!(seen.state, OperationState::Unknown);
            assert!(
                plan.reserve(&store, &proof).is_err(),
                "uncertain slot stays closed"
            );
        } else {
            assert_eq!(seen.state, OperationState::Completed);
            let observed = seen.result.unwrap();
            let expected = if command == Command::Update {
                rev
            } else {
                rev + 1
            };
            assert_eq!(observed["stream_revision"], expected);
            assert_eq!(
                store
                    .prepare_session_control(&proof)
                    .unwrap()
                    .stream_revision(),
                expected
            );
        }
        drop(proof);
        let replay = admission.reserve(&db, store.clone()).await.unwrap().value;
        assert!(matches!(replay,Reservation::Replay(ref prior) if prior==&row));
        let cold = registry.after_read(&key, id, row, &db).unwrap();
        let historical = store
            .admit_session_control_peer(&signed, &wait(), Some(&cold.scope))
            .unwrap()
            .unwrap();
        assert!(store.prepare_session_control(&historical).is_err());
        assert_eq!(cold.respond(&query).unwrap().state, seen.state);
        if name == "quality" {
            // The caller may learn that the ID was used, but the denial
            // must never authorize End or expose the original record.
            for original in [&held.scope, &cold.scope] {
                let mut ending = Intent {
                    command: Command::End,
                    expected_revision: None,
                    payload: json!({"reason":"finished","reason_code":1000}),
                    ..wire.clone()
                };
                let mut request = signed.clone();
                request.command = PeerCommand::NativeStream(ending.clone());
                let denial = store
                    .admit_session_control_conflict(&request, &wait(), original)
                    .unwrap();
                assert!(denial.current() && denial.rejected_session_control());
                assert!(denial.offer_record().is_none());
                assert!(store.prepare_session_control(&denial).is_err());
                drop(denial);
                ending.connection_id = "not-the-authorized-connection".into();
                request.command = PeerCommand::NativeStream(ending);
                assert!(store
                    .admit_session_control_conflict(&request, &wait(), original)
                    .is_err_and(|e| e.code == "forbidden"));
            }
        }
        if command == Command::Update {
            let mut other = wire;
            other.payload["quality_interval_ms"] = json!(500);
            signed.command = PeerCommand::NativeStream(other);
            assert!(
                matches!(store.admit_session_control_peer(&signed,&wait(),Some(&cold.scope)),Err(error) if error.code=="conflict")
            );
            let denial = store
                .admit_session_control_conflict(&signed, &wait(), &cold.scope)
                .unwrap();
            assert!(denial.rejected_session_control());
            assert!(denial.offer_record().is_none());
            assert!(store.prepare_session_control(&denial).is_err());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn purge_vetoes_held_live_and_cold_answers_under_current_http_and_signed_grants() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("held-result.sqlite"));
    let store = world.store.clone();
    let db = Arc::new(durable_open::open_for_store(&store, true).unwrap());
    store.bind_session_writer(&db).unwrap();
    crate::session_runtime::durable_keys::provision(&store, &db, &world.owner)
        .await
        .unwrap();
    let (lease, mut signed) = activate(&world, &db).await;
    let wait = || AuthorityWait::new(std::time::Duration::from_secs(2));
    signed.command = PeerCommand::NativeStream(Intent {
        command: Command::Update,
        operation_id: "retained-quality".into(),
        conversation_id: world.conversation.clone(),
        session_id: "session".into(),
        connection_id: lease.origin().connection_id().into(),
        by_participant: None,
        expected_revision: Some(2),
        payload: json!({"action":"quality","quality_interval_ms":900}),
    });
    let proof = store
        .admit_session_control_peer(&signed, &wait(), None)
        .unwrap()
        .unwrap();
    let plan = store.prepare_session_control(&proof).unwrap();
    let key = OperationKey {
        tenant: plan.tenant().into(),
        owner: plan.owner().into(),
        operation: "retained-quality".into(),
        keys: DurableKeys {
            tenant: plan.keys().0,
            principal: plan.keys().1,
        },
    };
    let query = PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: key.operation.clone(),
        },
        conversation_id: Some(world.conversation.clone()),
        session_id: Some("session".into()),
        connection_id: Some(lease.origin().connection_id().into()),
    };
    let Reservation::New(open) = Admission::control(&plan)
        .unwrap()
        .reserve(&db, store.clone())
        .await
        .unwrap()
        .value
    else {
        panic!("expected new control")
    };
    drop(proof);
    let registry = Operations::default();
    let active = registry
        .register(key.clone(), &open, CancellationToken::new())
        .unwrap();
    let held = registry.observe(&key).unwrap().unwrap();
    // A pre-dispatch cancellation is terminal and has no outstanding effect.
    // The parent offer remains live and must not be retired by this sweep.
    let row = open
        .finish(&db, store.clone(), finish::Answer::Cancelled)
        .await
        .unwrap()
        .value;
    active.publish(row.clone()).unwrap();
    drop(active);
    let cold = registry
        .after_read(&key, db.ids().encode(row.op), row, &db)
        .unwrap();
    let http = store
        .admit_runtime_offer_operation(
            &world.key,
            chrono::Utc::now().timestamp() + 60,
            &query,
            &held.scope,
            &wait(),
        )
        .unwrap();
    let replay = store
        .admit_session_control_peer(&signed, &wait(), Some(&cold.scope))
        .unwrap()
        .unwrap();
    assert_eq!(http.offer_record(), Some(held.scope.record.as_str()));
    assert_eq!(replay.offer_record(), http.offer_record());
    for prior in [&held, &cold] {
        assert_eq!(
            prior.respond(&query).unwrap().state,
            OperationState::Cancelled
        );
    }
    db.close_period().await.unwrap();
    let before = db.counters().live_operations;
    assert_eq!(db.purge_operations(i64::MAX, 32).await.unwrap().removed, 1);
    assert!(http.current() && replay.current());
    for prior in [&held, &cold] {
        let mut crossed = query.clone();
        crossed.connection_id = Some("other".into());
        assert_eq!(prior.respond(&crossed).unwrap_err().code, "forbidden");
        assert_eq!(prior.respond(&query).unwrap_err().code, "gone");
        let mut late = query.clone();
        late.action = OperationAction::Cancel {
            operation_id: "too-late".into(),
            target_operation_id: key.operation.clone(),
            reason: None,
        };
        assert!(matches!(prior.prepare_cancel(&late), Err(e) if e.code == "gone"));
    }
    assert_eq!(db.counters().live_operations, before - 1);
}
