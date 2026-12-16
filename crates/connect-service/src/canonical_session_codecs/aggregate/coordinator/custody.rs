//! The Session owner publishes one private policy fact. Its ready channel
//! is distinct from notification fanout and cannot be replayed by a reader.
use super::*;
use crate::session_runtime::durable_open::TestStore;
use connect_durable::{OpKey, ServerKey};
use std::time::Duration;

struct Scene {
    service: Arc<crate::Service>,
    runtime: Arc<Runtime>,
    plan: Plan,
    _dir: tempfile::TempDir,
}

impl Scene {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let world = TestStore::create(&dir.path().join("codec.sqlite"));
        let service = crate::Service::new(world.store.clone());
        service.install_canonical_runtime().unwrap();
        service.activate_session_journal().await.unwrap();
        let runtime = service.canonical_runtime.get().unwrap().clone();
        // The journal shares Store's operation namespace. Bind both the
        // policy and its simulated child to the actual provisioned owner.
        let keys = crate::session_runtime::durable_keys::provision(
            &world.store,
            &runtime.durable,
            &world.owner,
        )
        .await
        .unwrap();
        let mut plan = super::super::tests::plan();
        plan.owner = world.owner;
        plan.conversation = world.conversation;
        plan.actor = keys.principal;
        plan.tenant = keys.tenant;
        plan.targets.truncate(1);
        plan.targets[0].keys = (keys.tenant, keys.principal);
        assert!(plan.valid_targets());
        Self {
            service,
            runtime,
            plan,
            _dir: dir,
        }
    }

    async fn enqueue(&self, name: &str, changed: bool) -> (Arc<Batch>, Route) {
        let mut plan = self.plan.clone();
        plan.policy = name.into();
        plan.targets[0].changed = changed;
        plan.targets[0].child = format!("scodec_child_{name}");
        plan.created_ms = chrono::Utc::now().timestamp_millis();
        plan.expires_at = plan.created_ms / 1000 + 30;
        let reference = plan.reference();
        let plan = Arc::new(plan);
        let (ready, mut waiter) = oneshot::channel();
        let scheduled = Scheduled {
            plan: plan.clone(),
            ready,
        };
        assert!(matches!(
            waiter.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(self
            .runtime
            .codec_book
            .route(&plan.owner, &reference.operation_id)
            .unwrap()
            .is_none());
        let fact = plan.admission().unwrap();
        let commit = self
            .runtime
            .durable
            .write_retained(move |tx| tx.append_session_facts(&[fact]))
            .await
            .unwrap();
        assert_eq!(commit.value.len(), 1);
        let seq = commit.value[0];
        assert!(matches!(
            waiter.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        self.runtime.issue_codec_jobs(scheduled, seq - 1).unwrap();
        let batch = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap();
        let route = self
            .runtime
            .codec_book
            .route(&plan.owner, &reference.operation_id)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&route.batch, &batch));
        assert_eq!(batch.seq, seq);
        assert!(self
            .runtime
            .codec_book
            .route("foreign", &reference.operation_id)
            .unwrap()
            .is_none());
        let original = route.record().unwrap();
        assert_eq!(original.state, State::Accepted);
        assert_eq!(original.record_id, reference.record_id);
        assert!(original.result.is_none());
        assert!(!serde_json::to_string(&original)
            .unwrap()
            .contains(&plan.targets[0].connection));
        (batch, route)
    }

    async fn restore(&self, batch: &Batch) -> Book {
        let plan = batch.plan.clone();
        let scope = plan.clone();
        let history = self
            .runtime
            .durable
            .read(move |r| {
                r.session_subject(
                    scope.tenant,
                    connect_durable::session_journal::SUBJECT_CODEC,
                    scope.subject,
                    0,
                    64,
                )
            })
            .await
            .unwrap()
            .value;
        let mut snapshot = Snapshot::default();
        for entry in history {
            if entry.seq == batch.seq {
                snapshot
                    .restore(&entry, Some((*plan).clone()), self.runtime.durable.ids())
                    .unwrap();
            } else if matches!(entry.fact.phase,Phase::Final{original_seq}|Phase::Observation{original_seq} if original_seq==batch.seq)
            {
                snapshot
                    .restore(&entry, None, self.runtime.durable.ids())
                    .unwrap();
            }
        }
        let ids = self.runtime.durable.ids().clone();
        let snapshot = self
            .runtime
            .durable
            .read(move |reader| {
                snapshot.recover_children(reader, &ids)?;
                Ok(snapshot)
            })
            .await
            .unwrap()
            .value;
        Book::restore(&snapshot).unwrap()
    }

    async fn close(self) {
        self.service.drain_canonical_runtime().await.unwrap();
    }
}

fn counts(row: &OperationRecord) -> Counts {
    serde_json::from_value::<Outcome>(row.result.clone().unwrap())
        .unwrap()
        .counts
}

async fn rollback_and_retry(updated: bool) {
    let scene = Scene::new().await;
    let runtime = &scene.runtime;
    let (batch, route) = scene.enqueue("record-once", true).await;
    batch.issued(runtime);
    let original = route.record().unwrap();
    assert_eq!(original.state, State::Preparing);
    let captured = if updated {
        batch
            .plan
            .applied(
                runtime.durable.ids(),
                &batch.plan.targets[0],
                &runtime.durable.ids().encode(OpKey::from_raw(7)),
            )
            .unwrap()
    } else {
        Disposition::Refused
    };
    let done = Settlement {
        issued: true,
        at: chrono::Utc::now().timestamp(),
        outcomes: vec![captured.clone()],
    };
    let proposed = batch.plan.settlement(batch.seq, &done).unwrap();
    let result = runtime
        .durable
        .write_retained(move |tx| {
            tx.append_session_facts(&[proposed])?;
            Err::<(), _>(Storage::Busy)
        })
        .await;
    assert!(matches!(result, Err(Storage::Busy)));
    assert_eq!(route.record().unwrap(), original);
    let key = original.operation_id.clone();
    let (tenant, actor) = (scene.plan.tenant, scene.plan.actor);
    let latest = runtime
        .durable
        .read(move |r| r.session_result(tenant, actor, &key))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(latest.seq, batch.seq);
    assert_eq!(latest.fact, batch.plan.admission().unwrap());
    // An unresolved writer reply is never a license for a second submission.
    batch.unresolved.store(true, Ordering::Release);
    assert!(route.record().is_err());
    assert!(batch.settle(runtime, vec![captured.clone()]).await.is_err());
    batch.unresolved.store(false, Ordering::Release);
    batch.settle(runtime, vec![captured.clone()]).await.unwrap();
    assert!(batch.settle(runtime, vec![captured]).await.is_err());
    let completed = route.record().unwrap();
    assert_eq!(completed.record_id, original.record_id);
    assert_eq!(completed.state, State::Completed);
    let outcome = counts(&completed);
    assert_eq!(outcome.targets, 1);
    assert_eq!(outcome.updated, u64::from(updated));
    assert_eq!(outcome.refused, u64::from(!updated));
    assert_eq!(completed.effects, original.effects);
    let reopened = scene.restore(&batch).await;
    assert_eq!(
        reopened
            .route(&scene.plan.owner, &original.operation_id)
            .unwrap()
            .unwrap()
            .record()
            .unwrap(),
        completed
    );
    scene.close().await;
}

#[tokio::test]
async fn session_codec_captured_success_survives_recording_failure_and_uncertainty_without_another_attempt(
) {
    rollback_and_retry(true).await
}

#[tokio::test]
async fn session_codec_no_effect_capture_retries_recording_without_another_native_attempt() {
    rollback_and_retry(false).await
}

#[tokio::test]
async fn session_codec_no_change_is_recorded_without_advancing_the_native_revision() {
    let scene = Scene::new().await;
    let (batch, route) = scene.enqueue("unchanged", false).await;
    let target = &batch.plan.targets[0];
    assert!(batch.selection(&target.child).is_err());
    let before = target.revision;
    assert!(batch
        .settle(&scene.runtime, vec![Disposition::Refused])
        .await
        .is_err());
    batch
        .settle(&scene.runtime, vec![Disposition::Unchanged])
        .await
        .unwrap();
    let done = route.record().unwrap();
    assert_eq!(done.state, State::Completed);
    assert_eq!(counts(&done).unchanged, 1);
    assert_eq!(counts(&done).updated, 0);
    assert_eq!(target.revision, before);
    assert!(!batch.progress.read().unwrap().issued);
    let reopened = scene.restore(&batch).await;
    assert_eq!(
        reopened
            .route(&scene.plan.owner, &done.operation_id)
            .unwrap()
            .unwrap()
            .record()
            .unwrap(),
        done
    );
    scene.close().await;
}

#[tokio::test]
async fn session_codec_restart_cannot_reconstruct_old_queued_or_submitted_native_attempts() {
    let scene = Scene::new().await;
    for submitted in [false, true] {
        let (batch, route) = scene
            .enqueue(if submitted { "submitted" } else { "queued" }, true)
            .await;
        if submitted {
            batch.issued(&scene.runtime);
            batch
                .settle(&scene.runtime, vec![Disposition::Unknown])
                .await
                .unwrap();
        }
        let original = route.record().unwrap();
        let reopened = scene.restore(&batch).await;
        reopened
            .finish_recovery(&scene.runtime.durable)
            .await
            .unwrap();
        reopened
            .finish_recovery(&scene.runtime.durable)
            .await
            .unwrap();
        let saved = reopened
            .route(&scene.plan.owner, &original.operation_id)
            .unwrap()
            .unwrap();
        let row = saved.record().unwrap();
        assert_eq!(row.record_id, original.record_id);
        assert!(!Arc::ptr_eq(&batch, &saved.batch));
        assert_eq!(
            row.state,
            if submitted {
                State::Unknown
            } else {
                State::Completed
            }
        );
        if submitted {
            assert!(row.result.is_none())
        } else {
            assert_eq!(counts(&row).unavailable, 1)
        }
        assert!(saved
            .batch
            .settle(&scene.runtime, vec![Disposition::Refused])
            .await
            .is_err());
        let again = scene.restore(&batch).await;
        assert_eq!(
            again
                .route(&scene.plan.owner, &row.operation_id)
                .unwrap()
                .unwrap()
                .record()
                .unwrap(),
            row
        );
    }
    scene.close().await;
}

#[tokio::test]
async fn session_codec_cancel_stops_queued_work_and_retains_submitted_uncertainty_until_capture() {
    for issued in [false, true] {
        let plan = super::super::tests::plan();
        let ids = connect_durable::IdCodec::new(&[23; 32]).unwrap();
        let mut snapshot = Snapshot::default();
        let original = Entry {
            seq: 7,
            fact: plan.admission().unwrap(),
        };
        snapshot
            .restore(&original, Some(plan.clone()), &ids)
            .unwrap();
        let cancel = Cancellation {
            original_seq: original.seq,
            operation: "cancel".into(),
            digest: [9; 32],
            state: if issued {
                State::Preparing
            } else {
                State::Accepted
            },
            at: plan.created_ms / 1000 + 1,
        };
        snapshot
            .restore(
                &Entry {
                    seq: 8,
                    fact: plan.cancel_fact(&cancel).unwrap(),
                },
                None,
                &ids,
            )
            .unwrap();
        for uncertain in [true, false] {
            let mut fold = snapshot.clone();
            let result = if !issued {
                Disposition::Cancelled
            } else if uncertain {
                Disposition::Unknown
            } else {
                plan.applied(&ids, &plan.targets[0], &ids.encode(OpKey::from_raw(7)))
                    .unwrap()
            };
            let done = Settlement {
                issued,
                at: plan.created_ms / 1000 + 2,
                outcomes: vec![result, Disposition::Cancelled],
            };
            fold.restore(
                &Entry {
                    seq: 9,
                    fact: plan.settlement(7, &done).unwrap(),
                },
                None,
                &ids,
            )
            .unwrap();
            let restored = Book::restore(&fold).unwrap();
            let route = restored
                .route("id1", &plan.reference().operation_id)
                .unwrap()
                .unwrap();
            let receipt = restored
                .route("id1", "cancel")
                .unwrap()
                .unwrap()
                .record()
                .unwrap();
            assert!(receipt.result.is_some());
            assert_eq!(route.batch.interruption(), Some(Disposition::Cancelled));
            let row = route.record().unwrap();
            assert!(row.cancel_requested);
            assert_eq!(
                row.state,
                if issued && uncertain {
                    State::Unknown
                } else {
                    State::Cancelled
                }
            );
            assert!(row.result.is_none());
            assert_eq!(
                route.batch.progress.read().unwrap().settlement.as_ref(),
                Some(&done)
            );
        }
    }
}

#[tokio::test]
async fn session_codec_bounded_reconciliation_prioritizes_pending_work_over_older_unknown_batches()
{
    let scene = Scene::new().await;
    let (older, previous) = scene.enqueue("older", true).await;
    older.issued(&scene.runtime);
    older
        .settle(&scene.runtime, vec![Disposition::Unknown])
        .await
        .unwrap();
    let unknown = previous.record().unwrap();
    assert_eq!(unknown.state, State::Unknown);
    let jobs = &scene.runtime.codec_book.jobs;
    let _busy = jobs
        .clone()
        .try_acquire_many_owned(jobs.available_permits() as u32 - 1)
        .unwrap();
    let _last = jobs.clone().try_acquire_owned().unwrap();
    assert!(jobs.clone().try_acquire_owned().is_err());
    let (later, route) = scene.enqueue("later", true).await;
    later
        .settle(&scene.runtime, vec![Disposition::Unavailable])
        .await
        .unwrap();
    assert_eq!(counts(&route.record().unwrap()).unavailable, 1);
    assert_eq!(previous.record().unwrap(), unknown);
    assert!(older
        .settle(&scene.runtime, vec![Disposition::Unknown])
        .await
        .is_err());
    scene.close().await;
}

#[tokio::test]
async fn empty_codec_reconciliation_skips_external_writer_then_settles_later_batch_once() {
    let scene = Scene::new().await;
    let db = &scene.runtime.durable;
    let book = Book::restore(&Snapshot::default()).unwrap();
    let (entered, ready) = oneshot::channel();
    let (resume, hold) = std::sync::mpsc::channel();
    let external = db
        .try_write(move |_| {
            entered.send(()).unwrap();
            hold.recv_timeout(Duration::from_secs(3)).unwrap();
            Ok(())
        })
        .unwrap();
    ready.await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), book.finish_recovery(db))
        .await
        .unwrap()
        .unwrap();
    resume.send(()).unwrap();
    external.wait().await.unwrap();
    let (batch, route) = scene.enqueue("after-idle", true).await;
    let original = route.record().unwrap();
    let restored = scene.restore(&batch).await;
    assert_eq!(restored.recovered.lock().await.len(), 1);
    restored.finish_recovery(db).await.unwrap();
    restored.finish_recovery(db).await.unwrap();
    assert!(restored.recovered.lock().await.is_empty());
    let done = restored
        .route(&scene.plan.owner, &original.operation_id)
        .unwrap()
        .unwrap()
        .record()
        .unwrap();
    assert_eq!(done.record_id, original.record_id);
    assert_eq!(done.state, State::Completed);
    assert_eq!(counts(&done).unavailable, 1);
    assert_eq!(done.effects, original.effects);
    scene.close().await;
}

#[tokio::test]
async fn a_full_notification_pool_cannot_hide_committed_legacy_codec_work() {
    struct Ignore;
    impl connect_store::StoreChangeSignal for Ignore {
        fn changed(&self, _: &connect_store::StoreChange) {}
    }
    let scene = Scene::new().await;
    let store = &scene.runtime.media.store;
    let listener: Arc<dyn connect_store::StoreChangeSignal> = Arc::new(Ignore);
    for _ in 0..64 {
        if store.register_store_changes(&listener).is_err() {
            break;
        }
    }
    assert_eq!(
        store.register_store_changes(&listener).unwrap_err().code,
        "capacity-exceeded"
    );
    let (batch, route) = scene.enqueue("lost-notification", true).await;
    let operation = route.record().unwrap().operation_id;
    let reopened = scene.restore(&batch).await;
    assert_eq!(reopened.recovered.lock().await.len(), 1);
    reopened
        .finish_recovery(&scene.runtime.durable)
        .await
        .unwrap();
    let done = reopened
        .route(&scene.plan.owner, &operation)
        .unwrap()
        .unwrap()
        .record()
        .unwrap();
    assert_eq!(counts(&done).unavailable, 1);
    let replay = scene.restore(&batch).await;
    assert!(replay.recovered.lock().await.is_empty());
    assert_eq!(
        replay
            .route(&scene.plan.owner, &operation)
            .unwrap()
            .unwrap()
            .record()
            .unwrap(),
        done
    );
    scene.close().await;
}

#[tokio::test]
async fn a_batch_after_idle_wakes_the_parked_reader_and_settles_only_its_original() {
    let scene = Scene::new().await;
    let (old, previous) = scene.enqueue("before-idle", true).await;
    old.settle(&scene.runtime, vec![Disposition::Superseded])
        .await
        .unwrap();
    let superseded = previous.record().unwrap();
    assert_eq!(counts(&superseded).superseded, 1);
    let (batch, route) = scene.enqueue("now-active", true).await;
    assert!(batch.available());
    assert!(batch.deadline() > tokio::time::Instant::now());
    batch.issued(&scene.runtime);
    let preparing = route.record().unwrap();
    assert_eq!(preparing.state, State::Preparing);
    let held = batch.boundary.lock().await;
    let evidence = batch
        .plan
        .applied(
            scene.runtime.durable.ids(),
            &batch.plan.targets[0],
            &scene.runtime.durable.ids().encode(OpKey::from_raw(7)),
        )
        .unwrap();
    {
        let pending = batch.settle(&scene.runtime, vec![evidence]);
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _=&mut pending=>panic!("unreleased reservation"),
            _=std::future::ready(())=>{}
        }
        assert_eq!(route.record().unwrap(), preparing);
        drop(held);
        tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap()
            .unwrap();
    }
    let done = route.record().unwrap();
    assert_eq!(done.record_id, preparing.record_id);
    assert_eq!(done.state, State::Completed);
    assert_eq!(counts(&done).updated, 1);
    assert_eq!(previous.record().unwrap(), superseded);
    let replay = scene.restore(&batch).await;
    assert!(replay.recovered.lock().await.is_empty());
    assert_eq!(
        replay
            .route(&scene.plan.owner, &done.operation_id)
            .unwrap()
            .unwrap()
            .record()
            .unwrap(),
        done
    );
    scene.close().await;
}
