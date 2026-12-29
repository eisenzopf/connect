use super::{Error, Job, Runtime};
use std::sync::Arc;

fn fixture(capacity: usize) -> (tempfile::TempDir, Arc<Runtime>) {
    let directory = tempfile::tempdir().unwrap();
    let limits = connect_protocol::Limits {
        connections: capacity,
        ..Default::default()
    };
    let store =
        connect_store::Store::initialize(&directory.path().join("state.sqlite3"), limits).unwrap();
    let runtime = Runtime::new(Arc::new(store)).unwrap();
    (directory, runtime)
}

#[tokio::test]
async fn candidate_ready_between_missing_result_and_release_replans_the_same_original() {
    let (_directory, runtime) = fixture(1);
    let record = "original";
    let mut job = Job::claim(&runtime, record).unwrap();
    let mut checks = 0;
    let selected = job
        .plan_candidate(&runtime, || {
            checks += 1;
            if checks == 1 {
                // This lookup has observed no candidate. Schedule its ready wake
                // before the worker can release the slot, at full queue capacity.
                assert!(Job::claim(&runtime, "other-original").is_none());
                assert!(Job::claim(&runtime, record).is_none());
                assert!(Job::claim(&runtime, record).is_none());
                return Ok(None);
            }
            assert_eq!(runtime.consultation_jobs.lock().unwrap().len(), 1);
            Ok(Some("selected-candidate"))
        })
        .await
        .unwrap();
    assert_eq!(checks, 2);
    assert_eq!(selected, Some("selected-candidate"));
    drop(job);
    assert_eq!(runtime.consultation_jobs.lock().unwrap().len(), 0);
}

#[tokio::test]
async fn duplicate_wakes_coalesce_and_an_exiting_worker_cannot_unlink_its_successor() {
    let (_directory, runtime) = fixture(2);
    let record = "original";
    let mut job = Job::claim(&runtime, record).unwrap();
    let other = Job::claim(&runtime, "unrelated").unwrap();
    let mut checks = 0;
    let selected = job
        .plan_candidate(&runtime, || {
            checks += 1;
            if checks == 1 {
                for _ in 0..8 {
                    assert!(Job::claim(&runtime, record).is_none());
                }
            }
            Ok(None::<()>)
        })
        .await
        .unwrap();
    assert_eq!(checks, 2);
    assert!(selected.is_none());
    // This wake arrives after the empty decision but before Job::drop.
    let mut successor = Job::claim(&runtime, record).unwrap();
    drop(job);
    assert_eq!(runtime.consultation_jobs.lock().unwrap().len(), 2);
    let selected = successor
        .plan_candidate(&runtime, || Ok(Some(1)))
        .await
        .unwrap();
    assert_eq!(selected, Some(1));
    drop(successor);
    drop(other);
    assert_eq!(runtime.consultation_jobs.lock().unwrap().len(), 0);
}

#[tokio::test]
async fn a_wake_never_overrides_a_current_refusal_or_repeats_a_selected_candidate() {
    let (_directory, runtime) = fixture(2);
    for refused in [true, false] {
        let record = "original";
        let mut job = Job::claim(&runtime, record).unwrap();
        let mut checks = 0;
        let result = job
            .plan_candidate(&runtime, || {
                checks += 1;
                assert_eq!(checks, 1);
                assert!(Job::claim(&runtime, record).is_none());
                if refused {
                    Err(Error::forbidden())
                } else {
                    Ok(Some("selected-candidate"))
                }
            })
            .await;
        if refused {
            assert_eq!(result.unwrap_err().code, "forbidden");
        } else {
            assert_eq!(result.unwrap(), Some("selected-candidate"));
        }
        drop(job);
        assert_eq!(runtime.consultation_jobs.lock().unwrap().len(), 0);
    }
}

#[tokio::test]
async fn successor_consultation_defers_busy_receipt_lookup_and_refuses_a_missing_original() {
    let (_directory, runtime) = fixture(2);
    {
        let _writer = runtime.handoffs.lock().unwrap();
        let error = runtime
            .committed_handoff_handle("session", "previous")
            .err()
            .unwrap();
        assert_eq!(error.code, "authority-busy");
    }
    let error = runtime
        .committed_handoff_handle("session", "previous")
        .err()
        .unwrap();
    assert_eq!(error.code, "forbidden");
}

#[test]
fn a_consultation_that_never_started_names_one_public_reason() {
    use super::{preflight_timeout, refusal_code, scene_moved};
    for busy in ["authority-busy", "storage-unavailable"] {
        assert_eq!(refusal_code(&Error::new(busy, "")), "preflight-timeout");
    }
    assert_eq!(refusal_code(&preflight_timeout()), "preflight-timeout");
    for decided in ["forbidden", "conflict", "unsupported-media-profile"] {
        assert_eq!(refusal_code(&Error::new(decided, "")), decided);
        assert_eq!(scene_moved(Error::new(decided, "")).code, decided);
    }
    // A changed scene is read again until the scheduling deadline.
    let moved = scene_moved(Error::new("authority-unavailable", ""));
    assert_eq!(moved.code, "authority-busy");
}

#[tokio::test]
async fn only_a_lost_switch_answer_reports_uncertainty_and_never_retries() {
    use super::observe_switch;
    use std::sync::atomic::{AtomicUsize, Ordering};
    for result in [Ok(()), Err("refused")] {
        let observed = observe_switch(std::future::ready(result), || panic!("known answer")).await;
        assert_eq!(observed, result);
    }
    let mut waiting = Box::pin(observe_switch(
        std::future::pending::<Result<(), ()>>(),
        || panic!("a dropped inline wait is not a lost answer"),
    ));
    tokio::select! { biased;
        _ = &mut waiting => panic!("not ready"),
        _ = std::future::ready(()) => (),
    }
    drop(waiting);
    let reports = Arc::new(AtomicUsize::new(0));
    let observed = reports.clone();
    let task = tokio::spawn(observe_switch::<(), ()>(
        async {
            tokio::task::yield_now().await;
            panic!("original switch")
        },
        move || {
            observed.fetch_add(1, Ordering::SeqCst);
        },
    ));
    let panic = task.await.unwrap_err().into_panic();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"original switch"));
    assert_eq!(reports.load(Ordering::SeqCst), 1);
}
