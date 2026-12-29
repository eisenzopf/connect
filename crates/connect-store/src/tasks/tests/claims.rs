use super::{effect_helpers::send, fixture::Fixture};
use connect_protocol::tasks::*;

fn request(
    task: &TaskRecord,
    id: &str,
    step: &str,
    worker: &str,
    revision: Option<u64>,
) -> TaskRequest {
    TaskRequest::new(TaskCommand::Claim {
        request_id: id.into(),
        task_id: task.id.clone(),
        step_id: step.into(),
        worker_id: worker.into(),
        expected_revision: revision,
    })
}
fn claim(outcome: TaskOutcome) -> TaskStepClaim {
    let TaskOutcome::Claim(Some(claim)) = outcome else {
        panic!("claim")
    };
    claim
}
#[test]
fn renew_and_reclaim_require_current_revision_and_replay_does_not_extend_lifetime() {
    let f = Fixture::new();
    let task = f.task();
    let initial = request(&task, "claim", "step", "one", None);
    let first = claim(f.run(&initial).unwrap());
    assert_eq!(first.expires_at, f.now + TASK_CLAIM_SECONDS);
    assert_eq!(
        claim(
            f.store
                .execute_task_at(&f.key.id, &initial, f.now + 10)
                .unwrap()
        ),
        first
    );
    assert_eq!(
        f.run(&request(
            &task,
            "intruder",
            "step",
            "two",
            Some(first.revision)
        ))
        .unwrap_err()
        .code,
        "task-claim-conflict"
    );
    let renewed = claim(
        f.store
            .execute_task_at(
                &f.key.id,
                &request(&task, "renew", "step", "one", Some(first.revision)),
                f.now + 10,
            )
            .unwrap(),
    );
    assert_eq!(renewed.revision, 1);
    assert_eq!(renewed.expires_at, f.now + 40);
    let next = claim(
        f.store
            .execute_task_at(
                &f.key.id,
                &request(&task, "reclaim", "step", "two", Some(renewed.revision)),
                f.now + 40,
            )
            .unwrap(),
    );
    assert_eq!(next.worker_id, "two");
    assert_eq!(next.revision, 2);
    assert_eq!(
        f.store
            .execute_task_at(
                &f.key.id,
                &request(&task, "stale", "step", "one", Some(first.revision)),
                f.now + 41
            )
            .unwrap_err()
            .code,
        "task-claim-conflict"
    );
}
#[test]
fn global_sixteen_step_limit_allows_renewal_but_rejects_more_active_leases() {
    let f = Fixture::new();
    let task = f.task();
    for i in 0..MAX_RUNNING_TASKS {
        f.run(&request(
            &task,
            &format!("claim-{i}"),
            &format!("step-{i}"),
            "worker",
            None,
        ))
        .unwrap();
    }
    assert_eq!(
        f.run(&request(&task, "too-many", "excess", "worker", None))
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    let current = claim(
        f.run(&request(&task, "renew", "step-0", "worker", Some(0)))
            .unwrap(),
    );
    assert_eq!(current.revision, 1);
    let more = claim(
        f.store
            .execute_task_at(
                &f.key.id,
                &request(&task, "later", "excess", "worker", None),
                f.now + TASK_CLAIM_SECONDS,
            )
            .unwrap(),
    );
    assert_eq!(more.step_id, "excess");
}
#[test]
fn lease_expiry_cannot_reclaim_a_step_that_has_a_durable_effect() {
    let f = Fixture::new();
    let task = f.task();
    let first = claim(
        f.run(&request(&task, "claim", "step", "one", None))
            .unwrap(),
    );
    f.run(&send(&f, &task, "mutation", "one", false)).unwrap();
    assert_eq!(
        f.store
            .execute_task_at(
                &f.key.id,
                &request(&task, "reclaim", "step", "two", Some(first.revision)),
                f.now + TASK_CLAIM_SECONDS
            )
            .unwrap_err()
            .code,
        "effect-reconciliation-required"
    );
    let release = TaskRequest::new(TaskCommand::ReleaseClaim {
        request_id: "release".into(),
        task_id: task.id.clone(),
        step_id: "step".into(),
        worker_id: "one".into(),
        expected_revision: first.revision,
    });
    let released = claim(f.run(&release).unwrap());
    assert_eq!(released.expires_at, f.now);
    assert_eq!(released.revision, 1);
    assert_eq!(f.run(&release).unwrap(), TaskOutcome::Claim(Some(released)));
}
#[test]
fn two_competing_connections_cannot_both_claim_a_fresh_step() {
    let f = Fixture::new();
    let task = f.task();
    let a = request(&task, "a", "step", "one", None);
    let b = request(&task, "b", "step", "two", None);
    let other =
        crate::Store::open_owned_for_test(f.store.path(), connect_protocol::Limits::default())
            .unwrap();
    let key = f.key.id.clone();
    let now = f.now;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let start = barrier.clone();
    let worker = std::thread::spawn(move || {
        start.wait();
        other.execute_task_at(&key, &a, now)
    });
    barrier.wait();
    let mine = f.run(&b);
    let theirs = worker.join().unwrap();
    assert_ne!(mine.is_ok(), theirs.is_ok());
    assert_eq!(
        mine.err().or_else(|| theirs.err()).unwrap().code,
        "task-claim-conflict"
    );
}
#[test]
fn cancelled_task_and_narrow_invocation_cannot_acquire_worker_authority() {
    let f = Fixture::new();
    let task = f.task();
    let handle = super::effect_helpers::handle(&f, &task);
    let claim = request(&task, "claim", "step", "worker", None);
    assert_eq!(
        f.store
            .execute_task_invocation(&handle, &claim)
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.run(&TaskRequest::new(TaskCommand::Cancel {
        request_id: "cancel".into(),
        task_id: task.id,
        reason: None,
    }))
    .unwrap();
    assert_eq!(f.run(&claim).unwrap_err().code, "forbidden");
}

#[test]
fn installed_lease_has_one_private_append_and_does_not_extend_on_cold_replay() {
    use std::cell::Cell;
    thread_local! {static WRITES:Cell<(usize,usize)>=const{Cell::new((0,0))};}
    let f = Fixture::new();
    let writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let record = f.task();
    let req = request(&record, "first-lease", "step", "worker", None);
    f.store.connection().unwrap().trace(Some(|sql| {
        let sql = sql.trim_start();
        if matches!(
            sql.split_whitespace().next(),
            Some("INSERT" | "UPDATE" | "DELETE" | "REPLACE")
        ) {
            let (facts, other) = WRITES.get();
            if sql.starts_with("INSERT INTO durable_journal_facts") {
                WRITES.set((facts + 1, other))
            } else {
                WRITES.set((facts, other + 1))
            }
        }
    }));
    WRITES.set((0, 0));
    let lease = claim(f.run(&req).unwrap());
    assert_eq!(WRITES.get(), (1, 0));
    assert_eq!(claim(f.run(&req).unwrap()), lease);
    assert_eq!(WRITES.get(), (1, 0));
    let rows: i64 = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT (SELECT count(*) FROM task_claims)+(SELECT count(*) FROM tasks)+
                (SELECT count(*) FROM task_requests)+(SELECT count(*) FROM task_events)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 0);
    drop(writer);
    let Fixture {
        _dir,
        store,
        key,
        now,
        ..
    } = f;
    drop(store);
    // Measure pre-activation occupancy before replay binds the writer.
    let store = crate::Store::open(
        &_dir.path().join("state.sqlite3"),
        connect_protocol::Limits::default(),
    )
    .unwrap();
    let _capacity = store
        .session_capacity(crate::runtime_transition_journal())
        .unwrap();
    let before = store
        .require_runtime_owner()
        .unwrap()
        .facts()
        .session_budget()
        .occupancy()
        .unwrap()
        .unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    let after = store
        .require_runtime_owner()
        .unwrap()
        .facts()
        .session_budget()
        .occupancy()
        .unwrap()
        .unwrap();
    assert_eq!(after, (before.0 + 1, before.1 + 1));
    assert_eq!(
        claim(store.execute_task_at(&key.id, &req, now + 5).unwrap()),
        lease
    );
    let stale = request(
        &record,
        "new-lease",
        "step",
        "worker",
        Some(lease.revision + 1),
    );
    assert_eq!(
        store
            .execute_task_at(&key.id, &stale, now + 5)
            .unwrap_err()
            .code,
        "task-claim-conflict"
    );
}

#[test]
fn installed_renewal_and_release_replace_imported_slots_once_across_restart() {
    let f = Fixture::new();
    let task = f.task();
    for i in 0..MAX_RUNNING_TASKS {
        f.run(&request(
            &task,
            &format!("old-{i}"),
            &format!("s-{i}"),
            "worker",
            None,
        ))
        .unwrap();
    }
    let writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let renewed = claim(
        f.run(&request(&task, "renew", "s-0", "worker", Some(0)))
            .unwrap(),
    );
    assert_eq!(renewed.revision, 1);
    let fresh = request(&task, "new", "free", "worker", None);
    assert_eq!(f.run(&fresh).unwrap_err().code, "capacity-exceeded");
    let release = TaskRequest::new(TaskCommand::ReleaseClaim {
        request_id: "release".into(),
        task_id: task.id.clone(),
        step_id: "s-1".into(),
        worker_id: "worker".into(),
        expected_revision: 0,
    });
    let released = claim(f.run(&release).unwrap());
    assert_eq!(released.expires_at, f.now);
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM task_claims WHERE revision=0",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
        0,
        "mounted claims never backfill task_claims"
    );
    let installed = super::super::journal::installed(&f.store.connection().unwrap()).unwrap();
    assert_eq!(installed.running(f.now).unwrap(), MAX_RUNNING_TASKS - 1);
    drop(installed);
    drop(writer);
    let Fixture {
        _dir,
        store,
        key,
        now,
        ..
    } = f;
    drop(store);
    let store = crate::Store::open_owned_for_test(
        &_dir.path().join("state.sqlite3"),
        connect_protocol::Limits::default(),
    )
    .unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    assert_eq!(
        claim(store.execute_task_at(&key.id, &release, now).unwrap()),
        released
    );
    assert_eq!(
        claim(store.execute_task_at(&key.id, &fresh, now).unwrap()).revision,
        0
    );
    let overflow = request(&task, "another", "overflow", "worker", None);
    assert_eq!(
        store
            .execute_task_at(&key.id, &overflow, now)
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
}

/// ALIGN-026 K4: a lease never outlives the worker credential that took it.
/// Once that credential lapses the step is free for another worker at the
/// credential's expiry, not at the task's lease length.
#[test]
fn lease_expiry_is_capped_by_the_claiming_credential() {
    let f = Fixture::new();
    // The credential lives ten seconds. Hold the clock, so that a slow or
    // loaded machine cannot let it lapse before the claim is made.
    let _clock = crate::test_clock::Clock::at(f.now);
    let task = f.task();
    let short = f
        .store
        .issue(&f.owner, crate::Scope::operator(), f.now + 10)
        .unwrap();
    assert!(f.now + 10 < f.now + TASK_CLAIM_SECONDS);
    let first = claim(
        f.store
            .execute_task_at(
                &short.id,
                &request(&task, "short", "step", "one", None),
                f.now,
            )
            .unwrap(),
    );
    assert_eq!(first.expires_at, f.now + 10);
    // Before the credential lapses the lease is still exclusive.
    assert_eq!(
        f.store
            .execute_task_at(
                &f.key.id,
                &request(&task, "early", "step", "two", Some(first.revision)),
                f.now + 9,
            )
            .unwrap_err()
            .code,
        "task-claim-conflict"
    );
    let next = claim(
        f.store
            .execute_task_at(
                &f.key.id,
                &request(&task, "after", "step", "two", Some(first.revision)),
                f.now + 10,
            )
            .unwrap(),
    );
    assert_eq!((next.worker_id.as_str(), next.revision), ("two", 1));
}

/// ALIGN-026 K6: knowing the current revision does not let another worker
/// release a live lease; only its holder can.
#[test]
fn only_the_lease_holder_can_release_it() {
    let f = Fixture::new();
    let task = f.task();
    let held = claim(
        f.run(&request(&task, "claim", "step", "one", None))
            .unwrap(),
    );
    let release = |id: &str, worker: &str| {
        TaskRequest::new(TaskCommand::ReleaseClaim {
            request_id: id.into(),
            task_id: task.id.clone(),
            step_id: "step".into(),
            worker_id: worker.into(),
            expected_revision: held.revision,
        })
    };
    assert_eq!(
        f.run(&release("foreign", "two")).unwrap_err().code,
        "task-claim-conflict"
    );
    let get = TaskRequest::new(TaskCommand::ClaimGet {
        task_id: task.id.clone(),
        step_id: "step".into(),
    });
    assert_eq!(claim(f.run(&get).unwrap()), held);
    let released = claim(f.run(&release("own", "one")).unwrap());
    assert_eq!(released.worker_id, "one");
    assert_eq!(released.revision, held.revision + 1);
    assert_eq!(released.expires_at, f.now);
}
