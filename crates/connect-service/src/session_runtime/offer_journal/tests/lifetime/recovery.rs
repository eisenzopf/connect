//! Forget the entire physical worker after its result commit, before the
//! final release. Replay must retire its precise frozen addresses once.
use super::*;
use durable::device_ledger::Retirement;

async fn lose_registration(world: &TestStore, outcome: OfferOutcome) -> durable::OperationRecord {
    let store = &world.store;
    let db = Arc::new(durable_open::open_for_store(store, true).unwrap());
    store.bind_session_writer(&db).unwrap();
    crate::session_runtime::durable_keys::provision(store, &db, &world.owner)
        .await
        .unwrap();
    let row = {
        let (prepared, proof, _, _) = planned(world, &db).await;
        let request = Admission::from_signed(&prepared, proof.expires_at()).unwrap();
        let Reservation::New(open) = request.reserve(&db, store.clone()).await.unwrap().value
        else {
            panic!("expected a new signed offer")
        };
        let live = readiness::register_for(&open, prepared.session_tenant().unwrap());
        open.begin().wait().await.unwrap();
        let (handle, effect) = open.begun().unwrap();
        let lease = store
            .session_offer_lease(&prepared, &proof, db.claim_offer(handle, effect).unwrap())
            .unwrap();
        drop(proof);
        open.registered(&lease).unwrap();
        let mut pending = if outcome == OfferOutcome::Completed {
            live.committing().unwrap();
            let mut observed = readiness::observation(&open);
            observed.runtime_connection_id = prepared.view().runtime_connection_id.clone();
            observed.endpoint_id = prepared.view().connection.endpoint_id.clone();
            open.ready(store.clone(), &observed, &readiness::bindings())
                .unwrap()
        } else {
            open.settle(store.clone(), outcome).unwrap()
        };
        let row = pending.wait().await.unwrap().value;
        live.publish(row.clone()).unwrap();
        // A cutover before the old route's actual release is not a restart.
        let page = db.prior_device_lifetimes(None).await.unwrap();
        assert!(page.value.is_empty());
        assert_eq!(page.cost.data_statements(), 0);
        row
    };
    world.release_view();
    Arc::try_unwrap(db).ok().unwrap().close();
    row
}

async fn history(
    writer: &durable::Durable,
    row: &durable::OperationRecord,
) -> Vec<durable::session_journal::Entry> {
    let op = row.op;
    let tenant = row.owner.tenant().get();
    writer
        .read(move |r| {
            r.session_subject(
                tenant,
                durable::session_journal::SUBJECT_DEVICE,
                op.get(),
                0,
                8,
            )
        })
        .await
        .unwrap()
        .value
}

async fn exercise_restart(outcome: OfferOutcome) {
    let dir = tempfile::tempdir().unwrap();
    let mut world = TestStore::create(&dir.path().join("lost-registration.sqlite"));
    let row = lose_registration(&world, outcome).await;
    world = world.reopen();
    let writer = durable_open::open_for_store(&world.store, true).unwrap();
    let before = history(&writer, &row).await;
    let mut prior = writer.prior_device_lifetimes(None).await.unwrap().value;
    assert_eq!(prior.len(), 1);
    let stale = prior.pop().unwrap();
    assert_eq!(stale.record(), &row);
    let expected: Vec<_> = stale
        .recipients()
        .map(|(who, pid, epoch)| (who.to_owned(), pid.to_owned(), epoch))
        .collect();
    let now = chrono::Utc::now().timestamp_millis() as u64;
    let refusal = Arc::new(FailAfterInsert(world.store.clone()));
    assert!(matches!(
        recover_unfinished(&writer, refusal, now).await,
        Err(durable::Error::Storage)
    ));
    assert_eq!(history(&writer, &row).await, before);
    let mut restored = writer.prior_device_lifetimes(None).await.unwrap().value;
    assert_eq!(restored.len(), 1);
    let retry = restored.pop().unwrap();
    let recovered = recover_unfinished(&writer, world.store.clone(), now)
        .await
        .unwrap();
    assert!(recovered.closed.is_empty());
    let after = history(&writer, &row).await;
    assert_eq!(after.len(), before.len() + 1);
    assert_eq!(&after[..before.len()], before.as_slice());
    let release = &after.last().unwrap().fact;
    assert_eq!(release.deliveries.len(), expected.len());
    for delivery in &release.deliveries {
        let event = durable::device_ledger::projection(&release.body, delivery.recipient_k)
            .unwrap()
            .unwrap();
        assert!(expected.contains(&(
            event.recipient.clone(),
            event.participant.clone(),
            event.epoch
        )));
        let body: serde_json::Value = serde_json::from_str(&event.data_json).unwrap();
        assert_eq!(event.kind, "connection_retired");
        assert_eq!(event.revision, 2);
        assert_eq!(body["connection"]["generation"], 2);
        assert_eq!(body["connection"]["connection_id"], "connection-1");
        assert_eq!(
            body.get("operation_id").is_some(),
            delivery.recipient_k == row.owner.get()
        );
    }
    // Lose the recovery ACK. An exact retry is a zero-write observation.
    let count = expected.len();
    let repeated = writer
        .write(move |tx| retry.stage(tx, count))
        .await
        .unwrap();
    assert_eq!(repeated.value, Retirement::Replay);
    assert_eq!(repeated.cost.data_statements(), 0);
    assert!(writer
        .prior_device_lifetimes(None)
        .await
        .unwrap()
        .value
        .is_empty());
    writer.close();

    // A second actual activation must preserve both the operation outcome
    // and registration history, including the unresolved attempt.
    world = world.reopen();
    let service = crate::Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let writer = &service.canonical_runtime.get().unwrap().durable;
    assert!(writer
        .write(move |tx| stale.stage(tx, count))
        .await
        .is_err());
    assert_eq!(history(writer, &row).await, after);
    let op = row.op;
    let observed = writer
        .read(move |read| read.operation_by_key(op))
        .await
        .unwrap()
        .value;
    assert_eq!(observed.as_ref(), Some(&row));
    let unresolved = writer
        .read(move |read| {
            Ok(read
                .unfinished_effects()?
                .into_iter()
                .any(|effect| effect.op == op && effect.state == durable::EffectState::Unknown))
        })
        .await
        .unwrap()
        .value;
    assert_eq!(unresolved, outcome == OfferOutcome::Unknown);
    writer.close_period().await.unwrap();
    assert_eq!(
        writer.purge_operations(i64::MAX, 32).await.unwrap().removed,
        0
    );
    service
        .execute(
            world.key.clone(),
            Operation::Close {
                request_id: "close-after-loss".into(),
                conversation_id: world.conversation.clone(),
                options: connect_protocol::conversations::CloseOptions {
                    expected_revision: None,
                    reason_code: Some(200),
                    reason: Some("finished".into()),
                },
            },
        )
        .await
        .unwrap();
    writer.close_period().await.unwrap();
    let purge = writer.purge_operations(i64::MAX, 32).await.unwrap();
    assert_eq!(
        purge.removed,
        if outcome == OfferOutcome::Completed {
            1
        } else {
            0
        }
    );
    assert_eq!(
        writer
            .expired_device(row.owner, &row.operation_id)
            .unwrap()
            .is_some(),
        outcome == OfferOutcome::Completed
    );
    service.drain_canonical_runtime().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_retires_lost_ready_once_and_only_close_allows_purge() {
    exercise_restart(OfferOutcome::Completed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_retires_lost_registered_unknown_without_settling_the_attempt() {
    exercise_restart(OfferOutcome::Unknown).await;
}
