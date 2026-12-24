//! Exact owned started-attempt projection, with ordinary pending refusal unchanged.
use super::*;
#[test]
fn handoff_same_started_attempt_purpose_writer_preserves_modes_currentness_and_original_cutoff() {
    // An actually cancelled original waiter never reserves Started or an
    // effect submission, and owns no SQL/file fence after refusal.
    {
        let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
        let selected = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
        let read = f.store.native_handoff_attempt_read(&selected).unwrap();
        let cutoff = read.expires_at();
        let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(100));
        wait.cancel();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert!(f
            .store
            .try_begin_native_handoff_with_wait(&selected, read, cutoff, &wait)
            .is_err());
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
    for disposition in [OutgoingDisposition::Observe, OutgoingDisposition::Leave] {
        for denial in ["none", "cancel", "observed"] {
            let (f, sources, origin) = fixture(disposition.clone());
            let selected = prepare(&f, &sources, &origin, disposition);
            assert_eq!(
                selected.has_prepared_writer_scopes(),
                disposition == OutgoingDisposition::Observe
            );

            let planning = f.store.native_handoff_attempt_read(&selected).unwrap();
            let original_until = planning.expires_at();
            let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(100));
            let (attempt, cut) = f
                .store
                .try_begin_native_handoff_with_wait(&selected, planning, original_until, &wait)
                .unwrap()
                .unwrap();
            drop(cut);
            assert!(attempt.expires_at() <= original_until);
            assert!(
                f.store.try_native_media_read(&sources[0], None).is_err(),
                "ordinary packet cannot borrow pending handoff authority"
            );
            let admission = attempt.admission();
            let binding = attempt.attempt_binding().1.to_owned();
            match denial {
                "cancel" => cancel(&f, &origin),
                // The attempt's own signed observation is its only legal
                // attribution. A row edit finds nothing to change.
                "observed" => {
                    let plan = attempt.plan().unwrap();
                    let observed = observation(&sources, &origin, &plan);
                    let metadata =
                        crate::native_stream_projection::unchanged_audience_metadata_for_test(
                            &observed,
                        );
                    assert_eq!(
                        f.change_fixture()
                            .execute(
                                "UPDATE operation_effects SET observation_json='{}' WHERE id=?1",
                                [attempt.attempt_binding().2],
                            )
                            .unwrap(),
                        0
                    );
                    let receipt = attempt.applied(observed, metadata).unwrap();
                    f.store.record_native_handoff_applied(&receipt).unwrap();
                }
                _ => {}
            }
            let (foreign, foreign_sources, foreign_origin) = fixture(OutgoingDisposition::Observe);
            let foreign_lease = prepare(
                &foreign,
                &foreign_sources,
                &foreign_origin,
                OutgoingDisposition::Observe,
            );
            let foreign_attempt = begin(&foreign, foreign_lease);
            assert_ne!(binding, foreign_attempt.attempt_binding().1);
            let before = Store::inspect_snapshot(f.store.path()).unwrap();
            assert!(
                f.store
                    .try_native_handoff_started_scene_write(
                        &foreign_attempt.admission(),
                        &crate::AuthorityWait::new(std::time::Duration::from_millis(100))
                    )
                    .is_err(),
                "foreign opaque handle cannot adopt this Store's authority"
            );
            let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(100));
            let (read, resolutions) = crate::NativeHandoffSelection::count_resolutions(|| {
                f.store
                    .try_native_handoff_started_scene_write(&admission, &wait)
            });
            if denial != "none" {
                assert!(read.is_err(), "{denial}");
            } else {
                let read = read.unwrap();
                assert_eq!(
                    resolutions, 2,
                    "derive once and validate once under the original Writer"
                );
                assert!(read.current() && read.expires_at() <= original_until);
                drop(read);
            }
            assert_eq!(
                Store::inspect_snapshot(f.store.path()).unwrap(),
                before,
                "no new attempt/effect/lease mutation"
            );
        }
    }
}

#[test]
fn handoff_begin_marks_only_first_dml_and_preserves_original_unknown() {
    use std::{cell::Cell, time::Duration};

    let disposition = OutgoingDisposition::Observe;
    let (f, sources, origin) = fixture(disposition.clone());
    let lease = prepare(&f, &sources, &origin, disposition);
    let store = &f.store;
    let before = Store::inspect_snapshot(store.path()).unwrap();
    let entered = Cell::new(0);
    let issue = || {
        entered.set(entered.get() + 1);
        Ok(())
    };

    let read = store.native_handoff_attempt_read(&lease).unwrap();
    let until = read.expires_at();
    let wait = crate::AuthorityWait::new(Duration::from_secs(2));
    let cancel = wait.clone();
    let held_sql = store.connection().unwrap();
    let refused = crate::authority_admission::with_primary_sql_wait_probe(
        move || cancel.cancel(),
        || store.try_begin_native_handoff_with_dispatch(&lease, read, until, &wait, issue),
    );
    assert_eq!(refused.err().unwrap().code, "cancelled");
    assert_eq!(entered.get(), 0, "waiting for SQL cannot issue Begin");
    drop(held_sql);
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), before);

    let read = store.native_handoff_attempt_read(&lease).unwrap();
    let wait = crate::AuthorityWait::new(Duration::from_secs(2));
    let closed = store.try_begin_native_handoff_with_dispatch(&lease, read, until, &wait, || {
        Err(connect_protocol::Error::forbidden())
    });
    assert_eq!(closed.err().unwrap().code, "forbidden");
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), before);

    let read = store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, writer) = store
        .try_begin_native_handoff_with_dispatch(&lease, read, until, &wait, issue)
        .unwrap()
        .unwrap();
    assert_eq!(entered.get(), 1);
    assert_eq!(attempt.attempt_binding(), lease.attempt_binding());
    drop(writer);
    store.native_handoff_uncertain(attempt).unwrap();
    let recorded = status(&f, &origin);
    assert_eq!(recorded.record_id, lease.attempt_binding().0);
    assert_eq!(recorded.state, OperationState::Unknown);
    assert_eq!(recorded.effects.len(), 1);
    assert_eq!(recorded.effects[0].id, lease.attempt_binding().2);
    assert_eq!(recorded.effects[0].state, EffectState::Unknown);
    assert_eq!(recorded.effects[0].attempt, 1);
    assert!(store.try_native_handoff_read(&origin, &sources).is_err());
}

#[test]
fn pilot_begin_revalidates_one_scene_and_preserves_the_original_attempt() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let intent = plan(&f, &sources, &origin, OutgoingDisposition::Observe);
    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    let lease = f
        .store
        .prepare_native_handoff(read, intent)
        .unwrap()
        .unwrap();
    let until = (crate::now() + 5).min(lease.expires_at());
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(3));
    let issued = std::cell::Cell::new(0);
    let (begin, resolutions) = crate::NativeHandoffSelection::count_resolutions(|| {
        f.store
            .try_begin_prepared_native_handoff(&lease, until, &wait, || {
                issued.set(issued.get() + 1);
                Ok(())
            })
    });
    let (attempt, current) = begin.unwrap().unwrap();
    assert!(current.current());
    assert_eq!(resolutions, 1);
    assert_eq!(issued.get(), 1);
    assert_eq!(attempt.attempt_binding(), lease.attempt_binding());
    assert!(current.expires_at() <= until);
    drop(current);
    f.store.native_handoff_uncertain(attempt).unwrap();
    let record = status(&f, &origin);
    assert_eq!(record.state, OperationState::Unknown);
    assert_eq!(record.effects.len(), 1);
    assert_eq!(record.effects[0].attempt, 1);
    assert!(f
        .store
        .try_begin_prepared_native_handoff(&lease, until, &wait, || {
            panic!("an uncertain original cannot dispatch again")
        })
        .is_err());
}

#[test]
fn pilot_prepared_scope_names_cannot_authorize_a_revoked_candidate() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let intent = plan(&f, &sources, &origin, OutgoingDisposition::Observe);
    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    let lease = f
        .store
        .prepare_native_handoff(read, intent)
        .unwrap()
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(3));
    // `None` means that a reader was still leaving, so nothing was decided yet.
    let decided = std::iter::repeat_with(|| {
        f.store
            .try_begin_prepared_native_handoff(&lease, lease.expires_at(), &wait, || {
                panic!("a stale preparation must never reach the first effect write")
            })
            .inspect(|begun| println!("begin gave an attempt: {}", begun.is_some()))
            .transpose()
    })
    .find_map(|decided| decided);
    let refused = decided.unwrap().map(drop).unwrap_err();
    assert_eq!(refused.code, "unauthorized");
    assert_eq!(before, Store::inspect_snapshot(f.store.path()).unwrap());
}

#[cfg(feature = "test-support")]
#[test]
fn pilot_begin_sql_compares_equivalent_current_and_prepared_originals() {
    use crate::native_handoff_pilot_for_test::{exclusive_unit_test, scope, PilotRun};
    let _exclusive = exclusive_unit_test();
    let run = PilotRun::start();
    let setups = [false, true].map(|candidate| {
        let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
        let intent = plan(&f, &sources, &origin, OutgoingDisposition::Observe);
        (candidate, f, sources, origin, intent)
    });
    setups[0]
        .1
        .store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    run.reset_after_calibration();
    for (candidate, f, sources, origin, intent) in setups {
        let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
        let (reservation, resolutions) = crate::NativeHandoffSelection::count_resolutions(|| {
            if candidate {
                scope("candidate_prepare", || {
                    f.store.prepare_native_handoff(read, intent)
                })
            } else {
                scope("current_prepare", || {
                    f.store
                        .prepare_native_handoff_unoptimized_for_test(read, intent)
                })
            }
        });
        // The unprepared path admits twice. Its second resolution is skipped
        // while nothing was committed and the clock second has not passed.
        assert!(if candidate {
            resolutions == 1
        } else {
            (2..=4).contains(&resolutions)
        });
        let lease = reservation.unwrap().unwrap();
        let until = (crate::now() + 5).min(lease.expires_at());
        let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(3));
        let (attempt, view) = if candidate {
            scope("candidate_begin", || {
                f.store
                    .try_begin_prepared_native_handoff(&lease, until, &wait, || Ok(()))
            })
        } else {
            scope("current_begin", || {
                let read = f.store.native_handoff_attempt_read_until(&lease, until)?;
                f.store.try_begin_native_handoff_with_dispatch(
                    &lease,
                    read,
                    until,
                    &wait,
                    || Ok(()),
                )
            })
        }
        .unwrap()
        .unwrap();
        assert_eq!(attempt.attempt_binding(), lease.attempt_binding());
        assert!(view.current());
        drop(view);
        f.store.native_handoff_uncertain(attempt).unwrap();
        assert_eq!(status(&f, &origin).effects[0].attempt, 1);
    }
    let report = run.report();
    let statements = |phase| report.scopes.get(phase).unwrap().sql.top_level();
    assert!(statements("candidate_prepare") < statements("current_prepare"));
    assert!(statements("candidate_begin") < statements("current_begin"));
    eprintln!("Matched original reservation and Begin: prepare_current={} prepare_candidate={} begin_current={} begin_candidate={}",
        statements("current_prepare"), statements("candidate_prepare"),
        statements("current_begin"), statements("candidate_begin"));
}

#[test]
fn prepared_reservation_rejects_a_stale_candidate_revision_without_creating_an_attempt() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let intent = plan(&f, &sources, &origin, OutgoingDisposition::Observe);
    let mut stale = intent.clone();
    let revision = &mut stale["expected_receiver_revisions"][sources[2].runtime_connection_id()];
    *revision = serde_json::json!(revision.as_u64().unwrap() + 1);
    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    assert!(read.supports_prepared_sql_handoff());
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let (refused, resolutions) = crate::NativeHandoffSelection::count_resolutions(|| {
        f.store.prepare_native_handoff(read, stale)
    });
    assert_eq!(refused.unwrap_err().code, "forbidden");
    assert_eq!(resolutions, 1);
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);

    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    let lease = f
        .store
        .prepare_native_handoff(read, intent)
        .unwrap()
        .unwrap();
    let record = status(&f, &origin);
    assert_eq!(lease.record_id(), origin.record_id());
    assert_eq!(record.state, OperationState::Preparing);
    assert_eq!(record.effects.len(), 1);
    assert_eq!(record.effects[0].attempt, 0);
}

/// A handoff that met a busy Session model reads its own ports again. On
/// Session-held ports the live owner supplies the grants, so the handoff cut
/// itself must refuse while another started handoff has no recorded outcome.
#[tokio::test]
async fn a_started_handoff_on_session_held_ports_waits_only_for_another_unrecorded_handoff() {
    use native_wire::session_dispatch as held;
    let mut f = Fixture::new();
    let writer = held::open(&f);
    let _ = f.store.bind_session_writer(&writer);
    let _ = f.store.load_runtime_memberships();
    let _ = f.store.endpoint_directory();
    let mut leases = Vec::new();
    for member in 0..3 {
        leases.push(held::session_ready(&mut f, &writer, member, false).await);
    }
    let sources = leases
        .iter()
        .map(|lease| lease.origin().clone())
        .collect::<Vec<_>>();
    f.engage_session();
    let revision = f.runtime_session().session.topology_revision;
    let command = |operation: &str| {
        let mut command =
            handoff_reads::command(&f, &sources, OutgoingDisposition::Observe, revision);
        command.operation_id = operation.into();
        command
    };
    f.store
        .admit_transition_command(&f.keys[0], command("handoff-a"))
        .unwrap();
    let origin = f
        .store
        .native_handoff_origin(&f.keys[0], command("handoff-a"))
        .unwrap();
    // Each port reported stream revision 1 when it became ready.
    let revisions = sources
        .iter()
        .map(|s| (s.runtime_connection_id().to_owned(), 1))
        .collect();
    let observe = OutgoingDisposition::Observe;
    let plan = plan_with(&f, &sources, &origin, observe, revisions, false);
    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    let lease = f.store.prepare_native_handoff(read, plan).unwrap().unwrap();
    // The ports as handoff `own` reads them again at its cut.
    let ports = |own: &str| {
        let c = f.store.connection().unwrap();
        sources
            .iter()
            .map(|port| {
                f.store
                    .handoff_cut_port_for_test(&c, port, own)
                    .map_err(|e| e.code)
            })
            .collect::<Vec<_>>()
    };
    let open = vec![Ok(()); 3];
    let pending = vec![Err("handoff-pending".to_owned()); 3];
    assert_eq!(ports("handoff-b"), open, "nothing has started");

    let first = begin(&f, lease);
    for _ in 0..2 {
        let again = f.store.try_native_handoff_started_scene_write(
            &first.admission(),
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        );
        assert_eq!(again.map(drop).map_err(|e| e.code), Ok(()));
    }
    assert_eq!(ports(origin.record_id()), open, "its own start");
    assert_eq!(ports("handoff-b"), pending);
    // Admission is the first guard: it keeps the Session for handoff A.
    let refused = f
        .store
        .admit_transition_command(&f.keys[0], command("handoff-b"));
    assert_eq!(refused.unwrap_err().code, "conflict");

    let observed = observation(&sources, &origin, &first.plan().unwrap());
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = first.applied(observed, metadata).unwrap();
    f.store.record_native_handoff_applied(&receipt).unwrap();
    assert_eq!(ports("handoff-b"), open, "its outcome is recorded");
}
