use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

mod capacity;

impl Runtime {
    /// A completed worker can already have left the live set when the
    /// requester receives its reply. Count issued polls on this owner only.
    pub(crate) fn issued_control_polls_for_test(&self) -> u64 {
        self.control_polls.jobs.lock().unwrap().next
    }
}

#[tokio::test]
async fn owned_control_result_releases_pending_poll_and_preserves_original_result() {
    let (_directory, store, runtime) = fixture();
    let identity = store.create_identity("original-control-result").unwrap();
    let credential = store
        .issue(
            &identity.id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 60,
        )
        .unwrap();
    let original = Arc::new(identity.id);
    let expected = original.clone();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed_calls = calls.clone();
    let (sql_held, held) = tokio::sync::oneshot::channel();
    let (release_sql, released) = std::sync::mpsc::channel();
    let db = store.clone();
    let sql_owner = tokio::task::spawn_blocking(move || {
        db.with_primary_sql_held_for_test(|| {
            let _ = sql_held.send(());
            released.recv_timeout(Duration::from_secs(2)).is_ok()
        })
    });
    held.await.unwrap();
    let (resolving, entered) = tokio::sync::oneshot::channel();
    let (waiting, idle) = tokio::sync::oneshot::channel();
    let (answer, answered) = tokio::sync::oneshot::channel();
    let owner = runtime.clone();
    let control = tokio::spawn(async move {
        owner
            .owned_control_call(async move {
                let _ = resolving.send(());
                let first = store.revalidate(&credential.id)?;
                calls.fetch_add(1, Ordering::AcqRel);
                if first.identity_id != *original {
                    return Err(Error::forbidden());
                }
                let _ = waiting.send(());
                answered.await.map_err(|_| Error::storage())?;
                let second = store.revalidate(&credential.id)?;
                calls.fetch_add(1, Ordering::AcqRel);
                if second.identity_id != *original {
                    return Err(Error::forbidden());
                }
                Ok(original)
            })
            .await
    });
    entered.await.unwrap();
    // Only the sole async executor can release the real SQL owner. An inline
    // synchronous poll would prevent this until the fixture fuse expired.
    let released_by_executor = release_sql.send(()).is_ok();
    let natural_release = sql_owner.await.unwrap().unwrap();
    idle.await.unwrap();
    let pending_released = tokio::time::timeout(Duration::from_secs(1), async {
        while runtime.control_polls.len() != Some(0) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    // The pending original future must release the single available poll slot,
    // allowing another control to run without answering or restarting it.
    let probe = runtime.control_polls.submit(1, || Poll::Ready(()));
    let probe_completed = match probe {
        Ok(probe) => matches!(probe.await, Ok(Poll::Ready(()))),
        Err(_) => false,
    };
    let answer_sent = answer.send(()).is_ok();
    let result = control.await.unwrap();
    runtime.stop.cancel();
    let joined = runtime
        .drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(1))
        .await;
    assert!(released_by_executor && natural_release);
    assert!(pending_released && probe_completed && answer_sent && joined);
    assert!(Arc::ptr_eq(&result.unwrap(), &expected));
    assert_eq!(observed_calls.load(Ordering::Acquire), 2);
}

// A single async worker makes executor exclusion observable without load
// tuning. The production launcher and real Store mutex/query are used;
// this is scheduler/custody coverage, not a signed or decoded-media pass.
#[tokio::test]
async fn native_control_sql_wait_preserves_executor_progress_and_original_join() {
    let directory = tempfile::tempdir().expect("isolated fixture");
    let store = Arc::new(
        connect_store::Store::initialize(
            &directory.path().join("state.sqlite3"),
            Default::default(),
        )
        .expect("store"),
    );
    let identity = store
        .create_identity("control-scheduler")
        .expect("identity");
    let credential = store
        .issue(
            &identity.id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 60,
        )
        .expect("credential");
    let runtime = Runtime::new(store.clone()).expect("production runtime");
    let entered = Arc::new(AtomicBool::new(false));
    let heartbeat = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicBool::new(false));
    let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
    let held_store = store.clone();
    let held_entered = entered.clone();
    let held_heartbeat = heartbeat.clone();
    let held_released = released.clone();
    // This independent owner always releases SQL, even if the async
    // executor cannot poll its timer or observe cancellation.
    let holder = std::thread::spawn(move || {
        held_store
            .with_primary_sql_held_for_test(|| {
                let _ = locked_tx.send(());
                let until = Instant::now() + Duration::from_secs(2);
                while !held_entered.load(Ordering::Acquire) && Instant::now() < until {
                    std::thread::sleep(Duration::from_millis(1));
                }
                let saw_query = held_entered.load(Ordering::Acquire);
                let until = Instant::now() + Duration::from_millis(300);
                while Instant::now() < until {
                    std::thread::sleep(Duration::from_millis(1));
                }
                let progressed = held_heartbeat.load(Ordering::Acquire);
                held_released.store(true, Ordering::Release);
                (saw_query, progressed)
            })
            .expect("original SQL owner")
    });
    locked_rx.await.expect("SQL held before dispatch");
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let marked = completed.clone();
    runtime
        .spawn_native_control(async move {
            entered.store(true, Ordering::Release);
            let _ = started_tx.send(());
            // Credential metadata is answered from memory. This read always
            // takes the primary SQL connection.
            let result = store
                .revalidate(&credential.id)
                .map(|actor| actor.identity_id == identity.id);
            marked.store(true, Ordering::Release);
            let _ = result_tx.send(result);
        })
        .expect("one original control owner");
    started_rx.await.expect("original metadata query entered");
    tokio::time::sleep(Duration::from_millis(10)).await;
    let progressed_while_held = !released.load(Ordering::Acquire);
    let original_pending = !completed.load(Ordering::Acquire);
    let retained_owner = runtime.work.lock().expect("owned work").len() == 1;
    heartbeat.store(progressed_while_held, Ordering::Release);
    runtime.stop.cancel();
    let stop_preserved_owner = runtime.work.lock().expect("stopped owned work").len() == 1;
    let result = result_rx.await.expect("original read result");
    let (saw_query, timer_observed) = holder.join().expect("SQL owner joined");
    let mut work = std::mem::take(&mut *runtime.work.lock().expect("join original work"));
    let mut joined = 0;
    let mut normal = true;
    while let Some(result) = work.join_next().await {
        joined += 1;
        normal &= result.is_ok();
    }
    let polls_joined = runtime
        .drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(2))
        .await;
    eprintln!("native control scheduler probe: query_entered={saw_query} timer_while_sql_held={timer_observed} original_pending={original_pending} retained_owner={retained_owner} stop_preserved_owner={stop_preserved_owner} joined={joined}");
    assert!(
        saw_query && matches!(result, Ok(true)),
        "actual original Store read succeeded"
    );
    assert!(
        normal && joined == 1 && retained_owner && stop_preserved_owner && polls_joined,
        "same original worker remained owned through stop and joined normally"
    );
    assert!(
        progressed_while_held && timer_observed && original_pending,
        "native control SQL wait occupied the async executor"
    );
}

fn fixture() -> (tempfile::TempDir, Arc<connect_store::Store>, Arc<Runtime>) {
    let directory = tempfile::tempdir().expect("isolated control fixture");
    let store = Arc::new(
        connect_store::Store::initialize(
            &directory.path().join("state.sqlite3"),
            Default::default(),
        )
        .expect("store"),
    );
    let runtime = Runtime::new(store.clone()).expect("production runtime");
    (directory, store, runtime)
}
async fn join_controls(runtime: &Runtime) -> bool {
    let mut work = std::mem::take(&mut *runtime.work.lock().expect("owned work"));
    let mut normal = true;
    while let Some(result) = work.join_next().await {
        normal &= result.is_ok();
    }
    normal
}

#[test]
fn native_control_preserves_wakeups_deadline_and_nested_blocking_progress() {
    // A whole-future block_on in the only blocking thread would strand the
    // nested job. Each synchronous poll must release its thread on Pending.
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .expect("one blocking worker");
    executor.block_on(async {
        let (_directory, _store, runtime) = fixture();
        let (sent, result) = tokio::sync::oneshot::channel();
        let untouched = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let released = Arc::new(AtomicBool::new(false));
        let wake = Arc::new(Mutex::new(None::<Waker>));
        let (parked, parked_rx) = tokio::sync::oneshot::channel();
        let calls = untouched.clone();
        let release = released.clone();
        let original_wake = wake.clone();
        runtime
            .spawn_native_control(async move {
                let mut parked = Some(parked);
                std::future::poll_fn(|cx| {
                    calls.fetch_add(1, Ordering::AcqRel);
                    if release.load(Ordering::Acquire) {
                        return Poll::Ready(());
                    }
                    *original_wake.lock().expect("original waker") = Some(cx.waker().clone());
                    if let Some(parked) = parked.take() {
                        let _ = parked.send(());
                    }
                    Poll::Pending
                })
                .await;
                let mut polls = 0;
                std::future::poll_fn(|cx| {
                    polls += 1;
                    if polls <= 16 {
                        // Both wakes happen before this poll returns.
                        cx.waker().wake_by_ref();
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
                let nested = tokio::task::spawn_blocking(|| 17u32).await;
                let deadline = tokio::time::Instant::now() + Duration::from_millis(30);
                let expired = tokio::time::timeout_at(deadline, std::future::pending::<()>())
                    .await
                    .is_err();
                let _ = sent.send((
                    polls,
                    nested,
                    expired,
                    tokio::time::Instant::now() >= deadline,
                ));
            })
            .expect("original worker");
        parked_rx.await.expect("original future parked");
        tokio::time::sleep(Duration::from_millis(20)).await;
        let polls_without_wake = untouched.load(Ordering::Acquire);
        released.store(true, Ordering::Release);
        wake.lock()
            .expect("original waker")
            .take()
            .expect("registered wake")
            .wake();
        let result = tokio::time::timeout(Duration::from_secs(2), result).await;
        runtime.stop.cancel();
        let parents = join_controls(&runtime).await;
        let children = runtime
            .drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(2))
            .await;
        assert!(parents && children && !runtime.retirement_failed.load(Ordering::Acquire));
        let (polls, nested, expired, original_deadline) = result
            .expect("no pool starvation")
            .expect("original result");
        assert_eq!(polls, 17);
        assert_eq!(
            polls_without_wake, 1,
            "no polling without the original future's wake"
        );
        assert_eq!(nested.expect("nested blocking job joined"), 17);
        assert!(
            expired && original_deadline,
            "original timeout remains live"
        );
    });
}

#[tokio::test]
async fn cancelled_native_control_retains_running_sql_poll_through_drain() {
    let (_directory, store, runtime) = fixture();
    let identity = store
        .create_identity("cancelled-sql-owner")
        .expect("identity");
    let credential = store
        .issue(
            &identity.id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 60,
        )
        .expect("credential");
    let (locked, ready) = tokio::sync::oneshot::channel();
    let entered = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicBool::new(false));
    let holder_store = store.clone();
    let holder_entered = entered.clone();
    let holder = std::thread::spawn(move || {
        holder_store
            .with_primary_sql_held_for_test(|| {
                let _ = locked.send(());
                let cutoff = Instant::now() + Duration::from_secs(2);
                while !holder_entered.load(Ordering::Acquire) && Instant::now() < cutoff {
                    std::thread::sleep(Duration::from_millis(1));
                }
                let original_started = holder_entered.load(Ordering::Acquire);
                std::thread::sleep(Duration::from_millis(300));
                original_started
            })
            .expect("original SQL holder")
    });
    ready.await.expect("SQL held");
    let (sent, started) = tokio::sync::oneshot::channel();
    let finished = completed.clone();
    runtime
        .spawn_native_control(async move {
            entered.store(true, Ordering::Release);
            let _ = sent.send(());
            let observed = store
                .revalidate(&credential.id)
                .expect("original credential read");
            assert_eq!(observed.identity_id, identity.id);
            finished.store(true, Ordering::Release);
        })
        .expect("original control");
    started.await.expect("real query entered");
    assert_eq!(runtime.control_polls.len(), Some(1));
    let extra = Arc::new(AtomicBool::new(false));
    let marked = extra.clone();
    assert!(
        runtime
            .control_polls
            .submit(1, move || {
                marked.store(true, Ordering::Release);
                Poll::Ready(())
            })
            .is_err(),
        "running original consumes capacity"
    );
    runtime.stop.cancel();
    runtime.work.lock().expect("cancel parent only").abort_all();
    assert!(
        !join_controls(&runtime).await,
        "parent cancellation is observed"
    );
    assert!(!completed.load(Ordering::Acquire));
    assert_eq!(
        runtime.control_polls.len(),
        Some(1),
        "running SQL still owned after parent joins"
    );
    let drain = runtime.drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(2));
    tokio::pin!(drain);
    let premature = tokio::select! {
        result = &mut drain => Some(result),
        _ = tokio::time::sleep(Duration::from_millis(10)) => None,
    };
    let joined = match premature {
        Some(result) => result,
        None => drain.await,
    };
    let original_started = holder.join().expect("SQL holder joined");
    assert!(
        premature.is_none(),
        "drain cannot finish before original SQL returns"
    );
    assert!(joined && original_started && completed.load(Ordering::Acquire));
    assert_eq!(runtime.control_polls.len(), Some(0));
    assert!(
        !extra.load(Ordering::Acquire),
        "refused capacity has no execution"
    );
    assert!(
        runtime.control_polls.submit(1, || Poll::Ready(())).is_err(),
        "drained registry stays closed"
    );
    assert!(
        runtime.spawn_native_control(async {}).is_err(),
        "stopped runtime cannot dispatch"
    );
}

#[tokio::test]
async fn native_control_poll_panic_remains_a_failed_drain() {
    let (_directory, _store, runtime) = fixture();
    runtime
        .spawn_native_control(async { panic!("synthetic original control poll failure") })
        .expect("original worker");
    assert!(
        join_controls(&runtime).await,
        "outer custodian records the child failure"
    );
    runtime.stop.cancel();
    assert!(runtime.retirement_failed.load(Ordering::Acquire));
    assert!(
        !runtime
            .drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(2))
            .await,
        "panic cannot become a clean shutdown"
    );
    assert_eq!(runtime.control_polls.len(), Some(0));
}

#[tokio::test]
async fn completion_signal_joins_completed_controls_without_new_submission_or_cancelling_pending() {
    let (_directory, _store, runtime) = fixture();
    let completed = runtime.control_completions();
    let barrier = Arc::new(tokio::sync::Barrier::new(9));
    let (release, pending) = tokio::sync::oneshot::channel::<()>();
    runtime
        .spawn_native_control(async move { pending.await.expect("original pending release") })
        .expect("original pending control");
    for _ in 0..8 {
        let ready = barrier.clone();
        runtime
            .spawn_native_control(async move {
                ready.wait().await;
            })
            .expect("original completed batch");
    }
    barrier.wait().await;
    {
        let held = runtime.work.lock().expect("contended control registry");
        assert!(!runtime.reap_control_polls());
        assert_eq!(held.len(), 9, "contention preserves every original owner");
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            completed.notified().await;
            runtime.reap_control_polls();
            if runtime
                .operational_resources()
                .is_some_and(|v| v.owned_tasks == 1)
            {
                break;
            }
        }
    })
    .await
    .expect("notified join of completed outer tasks");
    assert!(
        !release.is_closed(),
        "reaping cannot cancel original pending work"
    );
    release.send(()).expect("release same original control");
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            completed.notified().await;
            runtime.reap_control_polls();
            if runtime
                .operational_resources()
                .is_some_and(|v| v.owned_tasks == 0)
            {
                break;
            }
        }
    })
    .await
    .expect("idle without another command submission");
    assert!(!runtime.retirement_failed.load(Ordering::Acquire));
    runtime.stop.cancel();
    assert!(
        runtime
            .drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(2))
            .await
    );
}

#[tokio::test]
async fn original_store_call_keeps_typed_writer_until_caller_releases_it() {
    let (_directory, store, runtime) = fixture();
    let identity = store
        .create_identity("owned-store-value")
        .expect("identity");
    let write =
        connect_store::AuthorityScope::identity(&identity.id, connect_store::AuthorityMode::Write)
            .unwrap();
    let read =
        connect_store::AuthorityScope::identity(&identity.id, connect_store::AuthorityMode::Read)
            .unwrap();
    let actual = store.clone();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let writer = runtime
        .owned_store_call(move || {
            observed.fetch_add(1, Ordering::AcqRel);
            actual.acquire_authority(
                &[write],
                &connect_store::AuthorityWait::new(Duration::from_secs(1)),
            )
        })
        .await
        .expect("same original typed writer");
    let excluded = store.try_acquire_authority(&[read.clone()]).is_err();
    drop(writer);
    let released = store.try_acquire_authority(&[read]).is_ok();
    let joined = runtime
        .drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(2))
        .await;
    assert!(excluded && released && joined);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(runtime.control_polls.len(), Some(0));
}

#[tokio::test]
async fn cancelled_original_store_waiter_retains_and_joins_actual_write_acquisition() {
    let (_directory, store, runtime) = fixture();
    let identity = store
        .create_identity("owned-store-cancel")
        .expect("identity");
    let read =
        connect_store::AuthorityScope::identity(&identity.id, connect_store::AuthorityMode::Read)
            .unwrap();
    let write =
        connect_store::AuthorityScope::identity(&identity.id, connect_store::AuthorityMode::Write)
            .unwrap();
    let reader = store
        .try_acquire_authority(&[read.clone()])
        .expect("original reader");
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (acquired_tx, acquired_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let actual = store.clone();
    let owner = runtime.clone();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = calls.clone();
    let parent = tokio::spawn(async move {
        owner
            .owned_store_call(move || {
                observed.fetch_add(1, Ordering::AcqRel);
                let _ = entered_tx.send(());
                let writer = actual.acquire_authority(
                    &[write],
                    &connect_store::AuthorityWait::new(Duration::from_secs(2)),
                )?;
                let _ = acquired_tx.send(());
                // Bounded independent release, so every test outcome permits the
                // same original closure to exit and release its real file writer.
                let _ = release_rx.recv_timeout(Duration::from_secs(2));
                Ok(writer)
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .expect("original call entered")
        .expect("entry signal");
    parent.abort();
    let cancelled = parent.await.is_err_and(|error| error.is_cancelled());
    let retained_after_parent = runtime.control_polls.len() == Some(1);
    drop(reader);
    let acquired = tokio::time::timeout(Duration::from_secs(2), acquired_rx)
        .await
        .is_ok_and(|result| result.is_ok());
    let actual_writer_held = store.try_acquire_authority(&[read.clone()]).is_err();
    let drain = runtime.drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(2));
    tokio::pin!(drain);
    let premature = tokio::select! {
        result = &mut drain => Some(result),
        _ = tokio::time::sleep(Duration::from_millis(10)) => None,
    };
    let _ = release_tx.send(());
    let joined = match premature {
        Some(value) => value,
        None => drain.await,
    };
    let no_late_writer = store.try_acquire_authority(&[read]).is_ok();
    assert!(cancelled && retained_after_parent && acquired && actual_writer_held);
    assert!(
        premature.is_none(),
        "drain abandoned the original blocking acquisition"
    );
    assert!(
        joined && no_late_writer,
        "returned Write must drop before original closure joins"
    );
    assert_eq!(
        calls.load(Ordering::Acquire),
        1,
        "no authority acquisition replay"
    );
    assert_eq!(runtime.control_polls.len(), Some(0));
}

#[tokio::test]
async fn owned_store_call_yields_current_thread_for_reserved_resolution_sql_release() {
    let (_directory, store, runtime) = fixture();
    let identity = store
        .create_identity("reserved-resolution")
        .expect("identity");
    let credential = store
        .issue(
            &identity.id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 60,
        )
        .expect("original credential");
    let expected = identity.id;
    let (sql_held, held) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let db = store.clone();
    let owner = tokio::task::spawn_blocking(move || {
        db.with_primary_sql_held_for_test(|| {
            let _ = sql_held.send(());
            // A bounded test fuse, not an admission budget. A synchronous
            // resolver on the sole async thread strands the original releaser;
            // the fuse then exits false, so it cannot qualify as async progress.
            released.recv_timeout(Duration::from_secs(1)).is_ok()
        })
    });
    held.await
        .expect("actual original primary SQL owner entered");
    let (resolving, entered) = tokio::sync::oneshot::channel();
    let release_owner = tokio::spawn(async move {
        if entered.await.is_err() {
            return false;
        }
        release.send(()).is_ok()
    });
    let db = store.clone();
    let outcome = runtime
        .owned_store_call(move || {
            let _ = resolving.send(());
            // These are the actual ordinary credential/principal methods used by
            // reserved replacement resolution, including primary SQL admission.
            let actor = db.revalidate(&credential.id)?;
            let principal = crate::authentication::StoreValidator::canonical(db)
                .principal(actor)
                .map_err(|_| Error::forbidden())?;
            Ok(principal.subject)
        })
        .await;
    let sent_by_async_owner = release_owner.await.expect("original async releaser joined");
    let released_by_original_signal = owner
        .await
        .expect("original blocking SQL owner joined")
        .expect("SQL fixture");
    runtime.stop.cancel();
    let joined = runtime
        .drain_control_polls(tokio::time::Instant::now() + Duration::from_secs(1))
        .await;
    assert!(joined, "actual original resolver handle naturally joined");
    assert!(sent_by_async_owner && released_by_original_signal,
        "reserved resolution parked the current-thread executor and prevented original SQL-owner release");
    assert_eq!(
        outcome.expect("original fresh credential resolution"),
        expected
    );
}

#[tokio::test]
async fn another_admission_cannot_consume_a_failed_offer_and_report_a_clean_drain() {
    let (_directory, _store, runtime) = fixture();
    let finished = runtime.work.lock().unwrap().spawn(async {});
    while !finished.is_finished() {
        tokio::task::yield_now().await;
    }
    assert!(runtime.native_offer_intake().unwrap().is_empty());
    assert!(!runtime.retirement_failed.load(Ordering::Acquire));

    let registration = runtime
        .native_workers
        .register("offer", 1, &runtime.stop)
        .unwrap()
        .unwrap();
    let abandoned = runtime.work.lock().unwrap().spawn(async move {
        let _guard = registration;
        std::future::pending::<()>().await;
    });
    abandoned.abort();
    while !abandoned.is_finished() {
        tokio::task::yield_now().await;
    }
    // Use the admission path that previously discarded a failed JoinError.
    // Check immediately before any other control or completion reaper can run.
    assert!(runtime.native_offer_intake().unwrap().is_empty());
    assert!(runtime.retirement_failed.load(Ordering::Acquire));
    assert!(
        runtime
            .native_workers
            .register("offer", 1, &runtime.stop)
            .unwrap()
            .is_none(),
        "abandoned custody must stay closed"
    );
    assert!(runtime.retirement_failed.load(Ordering::Acquire));
    assert!(join_controls(&runtime).await);
    assert!(runtime.retirement_failed.load(Ordering::Acquire));
}

#[tokio::test]
async fn abandoned_poll_wakes_both_slot_owner_and_reaper_after_actual_completion() {
    let polls = Arc::new(Polls::default());
    let (release, held) = std::sync::mpsc::channel();
    let (began, entered) = tokio::sync::oneshot::channel();
    let owner = polls
        .submit(1, move || {
            began.send(()).unwrap();
            held.recv_timeout(Duration::from_secs(2)).unwrap();
            Poll::Ready(())
        })
        .unwrap();
    entered.await.unwrap();
    drop(owner);
    assert_eq!(polls.len(), Some(1));
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        polls.completed.notified().await;
        polls.available.notified().await;
    })
    .await
    .expect("completion wakes both consumers, including a late listener");
    let mut jobs = polls.jobs.lock().unwrap();
    polls.reap(&mut jobs);
    assert!(jobs.active.is_empty() && jobs.abandoned.is_empty());
    assert!(!polls.failed.load(Ordering::Acquire));
}

// Store calls share the poll slots with workers. A full set must delay an
// admitted worker, not drop it unpolled and fail the host's retirement.
#[tokio::test]
async fn an_admitted_worker_waits_for_a_poll_slot_before_its_first_poll() {
    let (_directory, store, runtime) = fixture();
    let limit = store.limits().connections.saturating_mul(2);
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = Arc::new(Mutex::new(held));
    let occupied: Vec<_> = (0..limit)
        .map(|_| {
            let held = held.clone();
            runtime
                .control_polls
                .submit(limit, move || {
                    let _ = held.lock().unwrap().recv();
                    Poll::Ready(())
                })
                .unwrap()
        })
        .collect();
    let (sent, ran) = tokio::sync::oneshot::channel();
    runtime
        .spawn_native_control(async move {
            let _ = sent.send(());
        })
        .unwrap();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!runtime.retirement_failed.load(Ordering::Acquire));
    assert_eq!(runtime.work.lock().unwrap().len(), 1, "worker still owned");
    drop(release);
    for poll in occupied {
        assert!(matches!(poll.await, Ok(Poll::Ready(()))));
    }
    tokio::time::timeout(Duration::from_secs(5), ran)
        .await
        .expect("freed slot wakes the worker")
        .expect("original worker ran");
    assert!(join_controls(&runtime).await);
    assert!(!runtime.retirement_failed.load(Ordering::Acquire));
}
