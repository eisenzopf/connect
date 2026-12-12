//! Real Store custody and rollback; native absence is an explicit fixture fact.
use super::super::candidate::Absent;
use super::*;

#[test]
fn pre_core_refusal_retains_one_attempt_and_allows_only_exact_candidate_cleanup() {
    let m = fixture(true);
    let read =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let record_id = attempt.activation().origin().offer_record_id().to_owned();
    let gone = Absent(
        read.media().target().runtime_connection_id.clone(),
        read.media().target().connection.generation,
    );
    let refusal = attempt.not_submitted();
    drop(read);
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let effects = m.f.count("operation_effects");

    // The started reservation itself is never proof of non-submission.
    assert_eq!(
        m.f.store
            .record_native_replacement_started_candidate_stopped(&m.started, &gone)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    // The negative is recorded with the held commit, in memory: it takes no
    // Conversation custody, so a held writer does not defer it.
    let held =
        m.f.store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                m.sources[0].conversation_id(),
                crate::AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap();
    assert_eq!(
        m.f.store
            .record_native_replacement_commit_not_submitted(&refusal)
            .unwrap()
            .state,
        OperationState::Preparing
    );
    drop(held);
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    // The negative is held in memory with the commit: there is no SQL write
    // whose failure could roll back a first marker.

    let packet_reader =
        m.f.store
            .try_native_media_read(&m.sources[1], None)
            .unwrap();
    let metadata_deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    let recorded = loop {
        match m
            .f
            .store
            .record_native_replacement_commit_not_submitted(&refusal)
        {
            Ok(recorded) => break recorded,
            Err(error)
                if error.code == "authority-busy"
                    && std::time::Instant::now() < metadata_deadline =>
            {
                assert!(packet_reader.current());
                assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
                assert_eq!(m.f.count("operation_effects"), effects);
                std::thread::yield_now();
            }
            Err(error) => {
                panic!("same negative capture did not record within fixture budget: {error:?}")
            }
        }
    };
    assert!(
        packet_reader.current(),
        "historical refusal recording must not invalidate retained media"
    );
    drop(packet_reader);
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    assert_eq!(
        recorded.state,
        OperationState::Preparing,
        "cleanup still pending"
    );
    let failed = recorded
        .effects
        .iter()
        .filter(|e| e.provider == "native-replacement-commit")
        .collect::<Vec<_>>();
    // Held in memory with the commit: no failed effect row.
    assert!(failed.is_empty());
    assert_eq!(
        m.f.store.replacement_setup.held_for_test("commit")[0]
            .observation
            .is_some(),
        true
    );
    assert_eq!(m.f.count("operation_effects"), effects);
    let recorded_snapshot = Store::inspect_snapshot(m.f.store.path()).unwrap();
    assert_eq!(
        m.f.store
            .record_native_replacement_commit_not_submitted(&refusal)
            .unwrap(),
        recorded
    );
    assert_eq!(
        Store::inspect_snapshot(m.f.store.path()).unwrap(),
        recorded_snapshot
    );
    for wrong in [
        Absent("wrong-native".into(), gone.1),
        Absent(gone.0.clone(), gone.1 + 1),
    ] {
        assert_eq!(
            m.f.store
                .record_native_replacement_started_candidate_stopped(&m.started, &wrong)
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert_eq!(
            Store::inspect_snapshot(m.f.store.path()).unwrap(),
            recorded_snapshot
        );
    }
    let sibling_media =
        m.f.store
            .try_native_media_read(&m.sources[1], None)
            .unwrap();
    // The commit and its negative are held in memory, not rows an unplanned
    // effect delta could change during cleanup.
    assert!(sibling_media.current());
    let settled =
        m.f.store
            .record_native_replacement_started_candidate_stopped(&m.started, &gone)
            .unwrap();
    assert!(
        sibling_media.current(),
        "stopping a never-public candidate must preserve the retained media authority"
    );
    drop(sibling_media);
    assert_eq!(settled.state, OperationState::Failed);
    let final_snapshot = Store::inspect_snapshot(m.f.store.path()).unwrap();
    assert_eq!(
        m.f.store
            .record_native_replacement_started_candidate_stopped(&m.started, &gone)
            .unwrap(),
        settled
    );
    assert_eq!(
        m.f.store
            .record_native_replacement_commit_not_submitted(&refusal)
            .unwrap(),
        settled
    );
    assert!(m
        .f
        .store
        .claim_transition(&m.key, &m.command.operation_id, 60)
        .unwrap()
        .is_none());
    assert_eq!(
        Store::inspect_snapshot(m.f.store.path()).unwrap(),
        final_snapshot
    );
    for source in &m.sources {
        assert!(
            m.f.store
                .try_native_media_read(source, None)
                .unwrap()
                .current(),
            "original and retained programmes remain authorized"
        );
    }
    // The negative stays held with the commit, in memory, after cleanup.
    let held = m.f.store.replacement_setup.held_for_test("commit");
    assert_eq!(
        held.iter()
            .map(|step| step.observation.as_deref())
            .collect::<Vec<_>>(),
        vec![Some(r#"{"submission":"not-started"}"#)]
    );
    let c = m.f.store.connection().unwrap();
    let ready: u64 = c
        .query_row(
            "SELECT count(*) FROM journal WHERE operation_record_id=?1 AND kind='connection_ready'",
            [&record_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ready, 0);
}

#[test]
fn candidate_cleanup_still_records_an_actual_participant_departure() {
    let m = fixture(true);
    let read =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let gone = Absent(
        read.media().target().runtime_connection_id.clone(),
        read.media().target().connection.generation,
    );
    let refusal = attempt.not_submitted();
    drop(read);
    m.f.store
        .record_native_replacement_commit_not_submitted(&refusal)
        .unwrap();

    let departing = &m.sources[1];
    {
        // Model a real last-route departure awaiting its lifecycle projection.
        let writer = m.f.controlled_conversation_writer(0);
        let mut c = m.f.store.connection_with_authority(&writer).unwrap();
        let tx = c.transaction().unwrap();
        crate::session_participant_lifecycle::observed_join(
            &tx,
            &m.f.store,
            departing.conversation_id(),
            departing.session_id(),
            departing.participant_id(),
            departing.membership_epoch(),
            departing.connection_id(),
            crate::now() * 1000,
        )
        .unwrap();
        assert_eq!(
            tx.execute(
                "UPDATE connections SET state='retired' WHERE id=?1",
                [departing.connection_id()],
            )
            .unwrap(),
            1
        );
        assert!(
            !crate::session_participant_lifecycle::reconcile_is_unchanged(
                &tx,
                &m.f.store,
                departing.session_id(),
            )
            .unwrap()
        );
        tx.commit().unwrap();
    }

    let read =
        m.f.store
            .try_native_media_read(&m.sources[0], None)
            .unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    assert_eq!(
        m.f.store
            .record_native_replacement_started_candidate_stopped(&m.started, &gone)
            .unwrap_err()
            .code,
        "authority-busy",
        "a real departure must retain its Conversation writer"
    );
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    assert!(read.current());
    drop(read);

    let settled =
        m.f.store
            .record_native_replacement_started_candidate_stopped(&m.started, &gone)
            .unwrap();
    assert_eq!(settled.state, OperationState::Failed);
    let c = m.f.store.connection().unwrap();
    let state: String = c
        .query_row(
            "SELECT state FROM session_connected_presence
             WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3",
            rusqlite::params![
                departing.session_id(),
                departing.participant_id(),
                departing.membership_epoch()
            ],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(state, "left");
}

#[test]
fn pre_core_cleanup_exception_never_settles_unknown_or_confirmed_movement() {
    for known in [false, true] {
        let m = fixture(true);
        let read =
            m.f.store
                .try_native_replacement_scene_write(&m.origin, &m.sources)
                .unwrap();
        let attempt =
            m.f.store
                .begin_native_replacement_commit(m.origin.clone(), &read)
                .unwrap();
        let gone = Absent(
            read.media().target().runtime_connection_id.clone(),
            read.media().target().connection.generation,
        );
        if known {
            let expected = attempt.expected().unwrap();
            let observed = ready(&read, &expected);
            let capture = attempt.committed(expected, &observed).unwrap();
            drop(read);
            m.f.store
                .record_native_replacement_committed(&capture)
                .unwrap();
        } else {
            let capture = attempt.uncertain();
            drop(read);
            m.f.store
                .native_replacement_commit_uncertain(&capture)
                .unwrap();
        }
        let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
        assert_eq!(
            m.f.store
                .record_native_replacement_started_candidate_stopped(&m.started, &gone)
                .unwrap_err()
                .code,
            "reconciliation-required"
        );
        assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    }
}

#[test]
fn live_negative_capture_resolves_unknown_metadata_without_crossing_runtime_ownership() {
    let m = fixture(true);
    let read =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let record_id = attempt.activation().origin().offer_record_id().to_owned();
    let gone = Absent(
        read.media().target().runtime_connection_id.clone(),
        read.media().target().connection.generation,
    );
    let refusal = attempt.not_submitted();
    drop(read);
    // Model the metadata state after a generic timeout/recovery sweep. The
    // original process still owns its definite negative capture. This is not
    // a captured Core error and does not simulate a physical process crash.
    {
        let mut c = m.f.change_fixture();
        let tx = c.transaction().unwrap();
        tx.execute("UPDATE operation_effects SET state='unknown' WHERE operation_record_id=?1 AND provider='native-replacement-commit'",[&record_id]).unwrap();
        tx.execute(
            "UPDATE operations SET state='unknown' WHERE record_id=?1",
            [&record_id],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(
        m.f.store
            .record_native_replacement_started_candidate_stopped(&m.started, &gone)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    let captured =
        m.f.store
            .record_native_replacement_commit_not_submitted(&refusal)
            .unwrap();
    assert_eq!(
        captured.state,
        OperationState::Unknown,
        "cleanup remains pending"
    );
    assert_eq!(
        m.f.store
            .record_native_replacement_started_candidate_stopped(&m.started, &gone)
            .unwrap()
            .state,
        OperationState::Failed
    );
    let path = m.f.store.path().to_owned();
    drop(m.f.store);
    let successor = Store::open(&path, connect_protocol::Limits::default()).unwrap();
    let before = Store::inspect_snapshot(&path).unwrap();
    assert_eq!(
        successor
            .record_native_replacement_commit_not_submitted(&refusal)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(&path).unwrap(), before);
}

#[test]
fn original_not_submitted_scoped_metadata_refuses_wrong_row_deltas_while_retained_media_remains_live(
) {
    let m = fixture(true);
    let read =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let record = attempt.activation().origin().offer_record_id().to_owned();
    let refusal = attempt.not_submitted();
    drop(read);
    let packet =
        m.f.store
            .try_native_media_read(&m.sources[1], None)
            .unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let observed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
    let recorded = loop {
        let called = observed.clone();
        let root = record.clone();
        let credential = m.f.keys[1].clone();
        let result = Store::with_native_replacement_not_submitted_probe_for_test(
            move |c| {
                assert_eq!(called.fetch_add(1, std::sync::atomic::Ordering::SeqCst), 0);
                // The actual permit is live, but only its three exact OLD/NEW tuples
                // may cross the boundary. It cannot cancel, confirm, change intent,
                // revoke a source or write another original resource/phase.
                for (sql, id) in [
                ("UPDATE credentials SET revoked=1 WHERE id=?1", credential.as_str()),
                ("UPDATE operations SET cancel_requested=1 WHERE record_id=?1", root.as_str()),
                ("UPDATE operations SET revision=revision+2 WHERE record_id=?1", root.as_str()),
                ("UPDATE operation_effects SET state='confirmed' WHERE operation_record_id=?1 AND provider='native-replacement-commit'", root.as_str()),
                ("UPDATE operation_effects SET state='failed' WHERE operation_record_id=?1 AND provider='native-replacement-start'", root.as_str()),
                ("UPDATE native_replacement_steps SET observation_json='{}' WHERE operation_record_id=?1 AND phase='commit'", root.as_str()),
            ] {
                assert!(c.execute(sql, [id]).is_err(), "scoped negative capture admitted {sql}");
            }
            },
            || {
                m.f.store
                    .record_native_replacement_commit_not_submitted(&refusal)
            },
        );
        match result {
            Ok(record) => break record,
            Err(error) if error.code == "authority-busy" && std::time::Instant::now() < until => {
                assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
                assert!(packet.current());
                std::thread::yield_now();
            }
            Err(error) => panic!("original scoped refusal did not record: {error:?}"),
        }
    };
    // The negative is recorded with the held commit, in memory: no scoped
    // permit is opened and no row changes, so no wrong delta can cross.
    assert_eq!(observed.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(recorded.state, OperationState::Preparing);
    assert!(packet.current());
    assert!(m.f.store.revalidate(&m.f.keys[1]).is_ok());
    let after = Store::inspect_snapshot(m.f.store.path()).unwrap();
    assert_eq!(after, before);
    let replay_until = std::time::Instant::now() + std::time::Duration::from_secs(1);
    let replayed = loop {
        match m
            .f
            .store
            .record_native_replacement_commit_not_submitted(&refusal)
        {
            Ok(replayed) => break replayed,
            Err(error)
                if error.code == "authority-busy" && std::time::Instant::now() < replay_until =>
            {
                assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), after);
                assert!(packet.current());
                std::thread::yield_now();
            }
            Err(error) => panic!("original negative metadata replay failed: {error:?}"),
        }
    };
    assert_eq!(replayed, recorded);
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), after);
}

#[test]
fn original_not_submitted_requires_its_own_record_writer_without_fencing_unrelated_media() {
    let m = fixture(true);
    let read =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let record = attempt.activation().origin().offer_record_id().to_owned();
    let refusal = attempt.not_submitted();
    drop(read);
    let packet =
        m.f.store
            .try_native_media_read(&m.sources[1], None)
            .unwrap();
    let record_reader =
        m.f.store
            .try_acquire_authority(&[crate::AuthorityScope::record(
                &record,
                crate::AuthorityMode::Read,
            )
            .unwrap()])
            .unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    // Recorded with the held commit in memory: it needs no record writer,
    // so a record Reader does not defer it, and nothing is written.
    assert_eq!(
        m.f.store
            .record_native_replacement_commit_not_submitted(&refusal)
            .unwrap()
            .state,
        OperationState::Preparing
    );
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    assert!(packet.current());
    drop(record_reader);
    let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
    loop {
        match m
            .f
            .store
            .record_native_replacement_commit_not_submitted(&refusal)
        {
            Ok(recorded) => {
                assert_eq!(recorded.state, OperationState::Preparing);
                break;
            }
            Err(error) if error.code == "authority-busy" && std::time::Instant::now() < until => {
                assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
                assert!(packet.current());
                std::thread::yield_now();
            }
            Err(error) => panic!(
                "same original refusal could not proceed after its record Reader left: {error:?}"
            ),
        }
    }
    assert!(packet.current());
}
