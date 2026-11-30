//! Same real telephone resources and SQL authority; no SIP IO/readiness is fabricated here.
use super::*;
#[test]
fn telephone_commit_preparation_and_same_attempt_readmission_keep_no_idle_writer_and_never_renew() {
    for denied in [false, true] {
        let (f, origin, sources, _, key) = setup_runtime(true);
        let resources = prepared(&f, &origin, &sources, &key);
        let read = f
            .store
            .try_telephone_replacement_scene_read(resources.clone(), &sources)
            .unwrap();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let preparation = f.store.prepare_telephone_replacement_commit(&read).unwrap();
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(read);
        let scope =
            crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
        drop(
            f.store
                .try_acquire_authority(&[scope])
                .expect("no idle planning Reader hidden in preparation"),
        );
        let read = f
            .store
            .try_telephone_replacement_scene_read(resources, &sources)
            .unwrap();
        let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(100));
        // Exact immutable cutoff saved by the actual constructor below.
        let attempt_until = preparation.expires_at().min(read.expires_at());
        let (attempt, read) = f
            .store
            .try_begin_prepared_telephone_replacement_commit_with_wait(&preparation, read, &wait)
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::to_value(attempt.snapshot()).unwrap(),
            serde_json::to_value(preparation.snapshot()).unwrap()
        );
        drop(read);
        if denied {
            f.store
                .execute_operation_action(
                    &f.admin,
                    connect_protocol::transitions::OperationAction::Cancel {
                        operation_id: "cancel-prepared-phone-final".into(),
                        target_operation_id: origin.request().operation_id.clone(),
                        reason: None,
                    },
                )
                .unwrap();
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        // Each independent try-only admission gets its own bounded call wait.
        // The saved attempt/preparation expiry below remains immutable; snapshot
        // inspection and cancellation work must not consume this call's 100ms.
        let began = std::time::Instant::now();
        let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(100));
        let actual = f
            .store
            .try_telephone_replacement_commit_attempt_scene_write(&attempt, &wait);
        eprintln!("PHONE_FINAL_ADMISSION elapsed_us={} error={} denied={} now={} original_attempt_until={}",began.elapsed().as_micros(),actual.as_ref().err().map(|e|e.code.as_str()).unwrap_or("none"),denied,crate::now(),attempt_until);
        if denied {
            assert!(actual.is_err());
        } else {
            let actual = actual.unwrap();
            assert!(actual.current() && actual.expires_at() <= preparation.expires_at());
            drop(actual);
        }
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}

#[test]
fn telephone_cold_planning_recovers_from_actual_sql_busy_without_starting_a_second_attempt() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let resources = prepared(&f, &origin, &sources, &key);
    let read = f
        .store
        .try_telephone_replacement_scene_read(resources.clone(), &sources)
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    {
        let _sql = f.store.connection().unwrap();
        let error = f
            .store
            .prepare_telephone_replacement_commit(&read)
            .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        assert_eq!(error.message, "Current state is busy");
    }
    let preparation = f.store.prepare_telephone_replacement_commit(&read).unwrap();
    let binding = preparation.attempt_binding();
    drop(read);

    let read = f
        .store
        .try_telephone_replacement_scene_read(resources, &sources)
        .unwrap();
    {
        let _sql = f.store.connection().unwrap();
        let error = f
            .store
            .revalidate_prepared_telephone_replacement_commit(&preparation, &read)
            .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        assert_eq!(error.message, "Current state is busy");
    }
    f.store
        .revalidate_prepared_telephone_replacement_commit(&preparation, &read)
        .unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);

    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
    let (attempt, read) = f
        .store
        .try_begin_prepared_telephone_replacement_commit_with_wait(&preparation, read, &wait)
        .unwrap()
        .unwrap();
    drop(read);
    assert_eq!(
        serde_json::to_value(attempt.snapshot()).unwrap(),
        serde_json::to_value(preparation.snapshot()).unwrap()
    );
    let actual = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT s.attempt_id,s.effect_id,e.attempt FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id WHERE s.operation_record_id=?1 AND s.phase='commit'",
            [binding.0],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, u64>(2)?)),
        )
        .unwrap();
    assert_eq!(
        (actual.0.as_str(), actual.1.as_str(), actual.2),
        (binding.1, binding.2, 1)
    );
}

mod record_fence;
