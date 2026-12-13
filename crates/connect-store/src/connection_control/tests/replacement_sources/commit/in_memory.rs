//! The commit step is held in memory with the setup: admission and capture
//! write nothing, and the switch-over writes allocate, start and commit once.
use super::*;

fn setup_rows(m: &Movement) -> (u64, u64) {
    let c = m.f.store.connection().unwrap();
    let record: String = c
        .query_row(
            "SELECT operation_record_id FROM native_replacements",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let count = |sql: &str| -> u64 { c.query_row(sql, [&record], |r| r.get(0)).unwrap() };
    (
        count("SELECT COUNT(*) FROM native_replacement_steps WHERE operation_record_id=?1 AND phase IN ('allocate','start','commit')"),
        count("SELECT COUNT(*) FROM operation_effects WHERE operation_record_id=?1 AND provider IN ('native-replacement-allocate','native-replacement-start','native-replacement-commit')"),
    )
}

fn captured(m: &Movement) -> crate::NativeReplacementCommitted {
    let read =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let expected = attempt.expected().unwrap();
    let observed = ready(&read, &expected);
    let capture = attempt.committed(expected, &observed).unwrap();
    drop(read);
    capture
}

#[test]
fn admission_and_capture_write_nothing_and_the_switch_over_writes_the_setup_once() {
    let m = fixture(true);
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let capture = captured(&m);
    let record =
        m.f.store
            .record_native_replacement_committed(&capture)
            .unwrap();
    assert_eq!(record.state, OperationState::Preparing);
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    assert_eq!(setup_rows(&m), (0, 0));
    // A late capture replays in memory without a write.
    m.f.store
        .record_native_replacement_committed(&capture)
        .unwrap();
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    m.f.store
        .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
        .unwrap();
    assert_eq!(setup_rows(&m), (3, 3));
    let c = m.f.store.connection().unwrap();
    let confirmed: bool = c
        .query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM native_replacement_steps s JOIN operation_effects e ON e.id=s.effect_id WHERE s.phase IN ('allocate','start','commit') AND (s.observation_json IS NULL OR e.state!='confirmed' OR e.attempt!=1))",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(confirmed);
    drop(c);
    // After the switch-over the capture replays from its rows, idempotently.
    let journal = m.f.count("journal");
    let replayed =
        m.f.store
            .record_native_replacement_committed(&capture)
            .unwrap();
    assert_eq!(replayed.state, OperationState::Completed);
    assert_eq!(m.f.count("journal"), journal);
    assert_eq!(setup_rows(&m), (3, 3));
}

#[test]
fn a_stop_during_setup_loses_the_replace_and_the_same_operation_id_retries() {
    let m = fixture(true);
    let capture = captured(&m);
    m.f.store
        .record_native_replacement_committed(&capture)
        .unwrap();
    let Movement {
        f, key, command, ..
    } = m;
    let path = f.store.path().to_path_buf();
    let Fixture { _dir, store, .. } = f;
    drop(store);
    let successor = Store::open(&path, connect_protocol::Limits::default()).unwrap();
    let c = successor.connection().unwrap();
    let (steps, effects, state): (u64, u64, String) = c
        .query_row(
            "SELECT (SELECT COUNT(*) FROM native_replacement_steps WHERE phase IN ('allocate','start','commit')),(SELECT COUNT(*) FROM operation_effects WHERE provider IN ('native-replacement-allocate','native-replacement-start','native-replacement-commit')),(SELECT state FROM operations WHERE command_type='connection.replace')",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    drop(c);
    assert_eq!((steps, effects), (0, 0), "nothing held reached the disk");
    assert_ne!(state, "completed");
    // The capture cannot be projected by the successor: its setup is gone.
    assert!(successor
        .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
        .is_err());
    // The client retries the same operation ID: the same operation answers.
    let first = successor
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let again = successor.admit_transition_command(&key, command).unwrap();
    assert_eq!(first.record_id, again.record_id);
    drop(successor);
    drop(_dir);
}

#[test]
fn revocation_before_the_cut_is_refused_at_commit_admission() {
    let m = fixture(true);
    let admin = m.f.store.revalidate(&m.f.admin).unwrap();
    m.f.store.revoke(&admin, &m.key).unwrap();
    // Either the fresh scene read or the commit admission refuses.
    let admitted =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .and_then(|read| {
                m.f.store
                    .begin_native_replacement_commit(m.origin.clone(), &read)
            });
    assert!(admitted.is_err());
    assert!(m
        .f
        .store
        .replacement_setup
        .held_for_test("commit")
        .is_empty());
    assert_eq!(setup_rows(&m), (0, 0));
    let state: String =
        m.f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT state FROM operations WHERE command_type='connection.replace'",
                [],
                |r| r.get(0),
            )
            .unwrap();
    assert_ne!(state, "completed");
}

#[test]
fn revocation_between_admission_and_projection_is_refused_at_the_switch_over() {
    for revoked in ["operator", "device"] {
        let m = fixture(true);
        let capture = captured(&m);
        m.f.store
            .record_native_replacement_committed(&capture)
            .unwrap();
        let admin = m.f.store.revalidate(&m.f.admin).unwrap();
        let credential = if revoked == "operator" {
            m.key.clone()
        } else {
            m.target_request.credentials[0].clone()
        };
        m.f.store.revoke(&admin, &credential).unwrap();
        assert!(
            m.f.store
                .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
                .is_err(),
            "{revoked} revocation must refuse the switch-over"
        );
        assert_eq!(setup_rows(&m), (0, 0), "{revoked}");
        let state: String =
            m.f.store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT state FROM operations WHERE command_type='connection.replace'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
        assert_ne!(state, "completed", "{revoked}");
    }
}

#[test]
fn revocation_after_the_switch_over_ends_the_moved_connection() {
    let m = fixture(true);
    let capture = captured(&m);
    m.f.store
        .record_native_replacement_committed(&capture)
        .unwrap();
    let origin =
        m.f.store
            .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
            .unwrap();
    assert!(m
        .f
        .store
        .try_native_media_read(&origin, None)
        .unwrap()
        .current());
    // The completed switch-over replays the same projection.
    let again =
        m.f.store
            .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
            .unwrap();
    assert_eq!(
        again.runtime_connection_id(),
        origin.runtime_connection_id()
    );
    let admin = m.f.store.revalidate(&m.f.admin).unwrap();
    m.f.store
        .revoke(&admin, &m.target_request.credentials[0])
        .unwrap();
    assert!(m
        .f
        .store
        .try_native_media_read(&origin, None)
        .map_or(true, |read| !read.current()));
    assert_eq!(setup_rows(&m), (3, 3));
}

/// Ported from the removed positive-capture test
/// existing_or_claimed_dormant_candidate_cannot_enter_positive_commit_reader_path:
/// the commit capture no longer writes, so the collision is now caught where
/// the candidate is first written, at the switch-over. A row already holding
/// the candidate's id (live or retired) refuses it with nothing written, and
/// the held setup stays in memory.
#[test]
fn a_candidate_id_already_in_use_is_refused_at_the_switch_over() {
    for state in ["preparing", "retired"] {
        let m = fixture(true);
        let capture = captured(&m);
        m.f.store
            .record_native_replacement_committed(&capture)
            .unwrap();
        let target = capture.activation().target();
        {
            let writer = m.f.controlled_conversation_writer(0);
            let c = m.f.store.connection_with_authority(&writer).unwrap();
            c.execute("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,revision) SELECT ?1,session_id,participant_id,membership_epoch,identity_id,tenant_id,?2,1,'preparing',0 FROM connections WHERE id=?3",params![target.connection.connection_id,target.connection.endpoint_id,m.sources[0].connection_id()]).unwrap();
            if state == "retired" {
                c.execute(
                    "UPDATE connections SET state='retired',generation=generation+1 WHERE id=?1",
                    [&target.connection.connection_id],
                )
                .unwrap();
            }
        }
        let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
        assert!(
            m.f.store
                .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
                .is_err(),
            "{state} candidate id was published over"
        );
        assert_eq!(
            Store::inspect_snapshot(m.f.store.path()).unwrap(),
            before,
            "{state}"
        );
        assert_eq!(setup_rows(&m), (0, 0), "{state}");
        assert!(
            m.f.store
                .try_native_media_read(capture.activation().origin(), None)
                .is_err(),
            "{state}"
        );
    }
}
