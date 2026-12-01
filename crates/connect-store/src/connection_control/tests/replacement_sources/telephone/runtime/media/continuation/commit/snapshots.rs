use super::*;
use crate::{
    AuthorityMode, AuthorityScope, AuthorityWait, TelephoneMediaSnapshot,
    TelephoneMediaSnapshotLease,
};
use std::{
    sync::{mpsc, Arc},
    time::{Duration, Instant},
};
// Cold enrollment may contend with the shared watcher before inserting any slot.
// Retry only that effect-free refusal, retaining the exact original origins and
// a fixed setup cutoff. Packet admission assertions never use this helper.
fn enroll<T>(until: Instant, mut register: impl FnMut() -> connect_protocol::Result<T>) -> T {
    loop {
        assert!(Instant::now() < until, "snapshot enrollment deadline");
        match register() {
            Ok(snapshot) => return snapshot,
            Err(error) if error.code == "authority-busy" => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("snapshot enrollment refused: {}", error.code),
        }
    }
}
fn admit(snapshot: &TelephoneMediaSnapshot) -> TelephoneMediaSnapshotLease {
    let until = Instant::now() + Duration::from_secs(2);
    loop {
        match snapshot.admit() {
            Ok(read) => return read,
            Err(e) if e.code == "authority-busy" => {}
            Err(e) => panic!("snapshot refused: {}", e.code),
        }
        assert!(Instant::now() < until, "snapshot did not publish");
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn fixture(
    run: impl FnOnce(&Arc<Store>, Arc<crate::TelephoneMediaOrigin>, Arc<crate::NativeMediaOrigin>),
) {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let (_, capture) = attempt(&f, &origin, &sources, &key);
    f.store
        .record_telephone_replacement_committed(&capture)
        .unwrap();
    let phone = f
        .store
        .project_telephone_replacement_committed(&capture)
        .unwrap();
    let store = Arc::new(f.store);
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run(&store, phone, sources[1].clone())
    }));
    watcher.shutdown().unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[test]
fn installed_replacement_sip_packets_survive_held_control_until_exact_cleanup() {
    fixture(|store, phone, _| {
        let until = Instant::now() + Duration::from_secs(2);
        let installed = enroll(until, || {
            store.try_install_replacement_sip_established(phone.clone(), None, |read, native| {
                assert!(native.is_none());
                Ok(read.snapshot().runtime_connection_id.clone())
            })
        });
        let epoch = installed.packet_epoch();
        assert!(installed.expires_at() > crate::now() + 5);
        let held = store
            .acquire_authority(
                &[AuthorityScope::conversation(
                    &phone.snapshot().conversation_id,
                    AuthorityMode::Write,
                )
                .unwrap()],
                &AuthorityWait::new(Duration::from_secs(2)),
            )
            .unwrap();
        {
            let _sql = store.connection().unwrap();
            for _ in 0..32 {
                assert!(epoch.current());
                assert_eq!(
                    installed.admit().unwrap(),
                    &phone.snapshot().runtime_connection_id
                );
            }
        }
        drop(held);
        let absent = Absent {
            id: phone.snapshot().runtime_connection_id.clone(),
            generation: phone.snapshot().generation,
        };
        store
            .settle_telephone_connection_cleanup(&phone, &absent)
            .unwrap();
        assert!(!epoch.current() && installed.admit().is_err());
    });
}
#[test]
fn established_sip_unary_and_pair_delivery_do_not_reenter_sql() {
    fixture(|store, phone, native| {
        let setup_until = Instant::now() + Duration::from_secs(2);
        let unary = enroll(setup_until, || {
            store.try_register_telephone_media_snapshot(phone.clone(), None)
        });
        let pair = enroll(setup_until, || {
            store.try_register_telephone_media_snapshot(phone.clone(), Some(native.clone()))
        });
        let original = admit(&unary);
        let original_pair = admit(&pair);
        let _sql = store.connection().unwrap();
        let observation = store.packet_connections.observe().unwrap();
        let _observers = (0..crate::packet_observation::OBSERVERS)
            .map(|_| store.try_packet_connection(&observation).unwrap())
            .collect::<Vec<_>>();
        for _ in 0..32 {
            let read = unary.admit().unwrap();
            assert!(read.current() && read.native().is_none());
            assert!(read.stamp() == original.stamp());
            assert_eq!(
                read.telephone().snapshot().generation,
                phone.snapshot().generation
            );
            assert_eq!(
                read.telephone().expires_at(),
                original.telephone().expires_at()
            );
            let read = pair.admit().unwrap();
            assert!(read.current() && read.stamp() == original_pair.stamp());
            assert_eq!(
                read.native().unwrap().target().runtime_connection_id,
                native.runtime_connection_id()
            );
            assert_eq!(
                read.permits_native_receive(),
                original_pair.permits_native_receive()
            );
            assert_eq!(
                read.permits_telephone_receive(),
                original_pair.permits_telephone_receive()
            );
        }
    });
}
#[test]
fn established_sip_snapshot_io_drains_but_queued_epoch_never_reauthorizes() {
    fixture(|store, phone, native| {
        let setup_until = Instant::now() + Duration::from_secs(2);
        let snapshot = enroll(setup_until, || {
            store.try_register_telephone_media_snapshot(phone.clone(), Some(native.clone()))
        });
        let read = admit(&snapshot);
        let epoch = read.packet_epoch();
        let cid = phone.snapshot().conversation_id.clone();
        let other = store.clone();
        let (waited_tx, waited_rx) = mpsc::channel();
        let (acquired_tx, acquired_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            let held = crate::authority_fences::with_waited_lock_probe(
                move || {
                    let _ = waited_tx.send(());
                },
                || {
                    other.acquire_authority(
                        &[AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap()],
                        &AuthorityWait::new(Duration::from_secs(2)),
                    )
                },
            );
            let _ = acquired_tx.send(held.is_ok());
            let _ = release_rx.recv_timeout(Duration::from_secs(2));
            drop(held);
        });
        let actually_waited = waited_rx.recv_timeout(Duration::from_secs(1)).is_ok();
        let old_revoked = !epoch.current() && !read.current() && snapshot.admit().is_err();
        let held_io_excludes = acquired_rx.try_recv().is_err();
        drop(read);
        let acquired = acquired_rx.recv_timeout(Duration::from_secs(1)) == Ok(true);
        let _ = release_tx.send(());
        writer.join().unwrap();
        assert!(actually_waited && old_revoked && held_io_excludes && acquired);
        let fresh = admit(&snapshot);
        assert!(
            fresh.current() && !epoch.current(),
            "same logical pair must not renew old queued epoch"
        );
    });
}
#[test]
fn established_sip_snapshot_route_revocation_refuses_without_reborrowing_retired_source() {
    fixture(|store, phone, _| {
        let setup_until = Instant::now() + Duration::from_secs(2);
        let snapshot = enroll(setup_until, || {
            store.try_register_telephone_media_snapshot(phone.clone(), None)
        });
        let read = admit(&snapshot);
        let epoch = read.packet_epoch();
        let credential = read.telephone().route_actor().credential_id.clone();
        let identity = read.telephone().route_actor().identity_id.clone();
        drop(read);
        let held = store
            .acquire_authority(
                &[AuthorityScope::identity(&identity, AuthorityMode::Write).unwrap()],
                &AuthorityWait::new(Duration::from_secs(2)),
            )
            .unwrap();
        let c = store.connection_with_authority(&held).unwrap();
        assert_eq!(
            c.execute(
                "UPDATE credentials SET revoked=1 WHERE id=?1",
                [&credential]
            )
            .unwrap(),
            1
        );
        drop(c);
        drop(held);
        assert!(!epoch.current());
        let until = Instant::now() + Duration::from_secs(2);
        loop {
            let e = snapshot
                .admit()
                .err()
                .expect("revoked route must not authorize old phone");
            if e.code == "unauthorized" {
                break;
            }
            assert_eq!(e.code, "authority-busy");
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(1));
        }
    });
}

#[derive(Default)]
struct ControlledProgrammeCut(std::sync::atomic::AtomicBool);

impl crate::TelephoneProgrammeCut for ControlledProgrammeCut {
    fn committed(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

#[test]
fn staged_sip_programme_uses_exact_retained_scope_and_remains_dormant_before_cut() {
    for native_receives in [false, true] {
        let (f, origin, sources, _, key) = setup_runtime(true);
        let mut native_actor = f
            .store
            .native_media_route_actor(&f.store.connection().unwrap(), &sources[1])
            .unwrap();
        native_actor
            .scope
            .operations
            .retain(|permission| permission != "stream.subscribe");
        // Keep the native offer and other setup rights from the existing fixture.
        if native_receives {
            native_actor
                .scope
                .operations
                .push("stream.subscribe".into());
        }
        fixture_change(&f, &[&native_actor.credential_id])
            .execute(
                "UPDATE credentials SET operations=?2 WHERE id=?1",
                rusqlite::params![
                    native_actor.credential_id,
                    serde_json::to_string(&native_actor.scope.operations).unwrap()
                ],
            )
            .unwrap();
        {
            // Some calls have program audio before the first public appearance.
            // Exercise that path and an already observed appearance separately.
            let writer = f.controlled_conversation_writer(0);
            let mut c = f.store.connection_with_authority(&writer).unwrap();
            let tx = c.transaction().unwrap();
            tx.execute(
                "UPDATE sessions SET state=?2 WHERE id=?1",
                rusqlite::params![
                    sources[0].session_id(),
                    if native_receives {
                        "active"
                    } else {
                        "accepted"
                    }
                ],
            )
            .unwrap();
            if native_receives {
                crate::session_participant_lifecycle::observed_join(
                    &tx,
                    &f.store,
                    &f.cid,
                    sources[0].session_id(),
                    sources[0].participant_id(),
                    sources[0].membership_epoch(),
                    sources[0].connection_id(),
                    crate::now() * 1000,
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        let (attempt, captured) = attempt(&f, &origin, &sources, &key);
        let appearance = |store: &Store| {
            store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT count(*) FROM session_connected_presence WHERE session_id=?1
                 AND participant_id=?2 AND membership_epoch=?3 AND state='joined'",
                    rusqlite::params![
                        sources[0].session_id(),
                        sources[0].participant_id(),
                        sources[0].membership_epoch(),
                    ],
                    |row| row.get::<_, usize>(0),
                )
                .unwrap()
        };
        assert_eq!(appearance(&f.store), usize::from(native_receives));
        let store = Arc::new(f.store);
        let mut watcher = store.start_media_authorization_watcher().unwrap();
        let cut = Arc::new(ControlledProgrammeCut::default());
        let programme = enroll(Instant::now() + Duration::from_secs(2), || {
            store.stage_telephone_programme(
                &attempt,
                &[crate::TelephoneProgrammePeer {
                    origin: &sources[1],
                    native_receives,
                    telephone_receives: true,
                    native_audio: [crate::EstablishedRtpFormat::new("audio", "opus").unwrap()].into(),
                }],
                &AuthorityWait::new(Duration::from_secs(2)),
                cut.clone(),
            )
        });
        assert_eq!(programme.attempt_binding(), attempt.attempt_binding());
        assert!(programme.ready_for_cut());
        assert!(programme.admit(None).is_err());
        assert!(programme.admit(Some(&sources[1])).is_err());
        assert!(store
            .record_telephone_programme_committed(&captured, &programme)
            .is_err());
        let epoch = {
            let _sql = store.connection().unwrap();
            let observation = store.packet_connections.observe().unwrap();
            let _observers = (0..crate::packet_observation::OBSERVERS)
                .map(|_| store.try_packet_connection(&observation).unwrap())
                .collect::<Vec<_>>();
            cut.0.store(true, std::sync::atomic::Ordering::Release);
            assert!(programme.admit(Some(&sources[0])).is_err());
            assert!(programme.admit(None).unwrap().may_publish());
            let pair = programme.admit(Some(&sources[1])).unwrap();
            assert_eq!(pair.permits_native_receive(), native_receives);
            assert!(pair.permits_telephone_receive());
            assert_eq!(
                pair.native_target().unwrap().runtime_connection_id,
                sources[1].runtime_connection_id(),
            );
            assert!(pair.expires_at() > crate::now() + 6);
            pair.packet_epoch()
        };
        assert!(epoch.current());
        let required = {
            let c = store.connection().unwrap();
            crate::authority_admission::conversation_scopes(
                &c,
                &attempt.snapshot().conversation_id,
                crate::AuthorityMode::Write,
            )
            .unwrap()
        };
        if native_receives {
            let (record, _, _) = attempt.attempt_binding();
            let exact = crate::AuthorityScope::record(record, crate::AuthorityMode::Write).unwrap();
            let receipt_writer = store.try_acquire_authority(&[exact]).unwrap();
            let metadata = store
                .acquire_authority(&required, &AuthorityWait::new(Duration::from_secs(2)))
                .unwrap();
            // The original Native application's independent cleanup may persist
            // before the SIP route. Its old generation is no longer readable.
            let old = sources[0].connection_id();
            let mut c = store.connection_with_authority(&metadata).unwrap();
            let tx = c.transaction().unwrap();
            tx.execute(
                "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
                [old],
            )
            .unwrap();
            tx.execute(
                "UPDATE connections SET state='retired',generation=generation+1,revision=revision+1,
                 observed_at=NULL,observed_runtime_id=NULL,readiness_json=NULL WHERE id=?1",
                [old],
            ).unwrap();
            tx.commit().unwrap();
            drop(c);
            drop(metadata);
            assert!(epoch.current(), "retiring the actual incumbent stopped its selected successor");
            let unchanged = programme.admit(Some(&sources[1])).unwrap();
            assert!(unchanged.permits_native_receive() && unchanged.permits_telephone_receive());
            let observation_missing: bool = store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT observation_json IS NULL FROM telephone_replacement_commits
                  WHERE operation_record_id=?1",
                    [record],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(observation_missing);
            drop(receipt_writer);
        }
        if !native_receives {
            // The active watcher can hold the same scopes during setup. An
            // uncertain receipt remains tied to this one signed attempt.
            let uncertain = attempt.uncertain();
            let unresolved = enroll(Instant::now() + Duration::from_secs(2), || {
                store.record_telephone_replacement_commit_uncertain(&uncertain)
            });
            assert_eq!(unresolved.state, OperationState::Unknown);
        }
        let active_reader = enroll(Instant::now() + Duration::from_secs(2), || {
            programme.admit(Some(&sources[1]))
        });
        let epoch = active_reader.packet_epoch();
        let recorded = store
            .record_telephone_programme_committed(&captured, &programme)
            .unwrap();
        assert!(active_reader.current() && epoch.current());
        assert_eq!(
            store
                .record_telephone_programme_committed(&captured, &programme)
                .unwrap()
                .revision,
            recorded.revision,
            "same observation does not re-run the cut"
        );
        // The matching Writer may own control while this exact selected
        // binding still authorizes media. No fresh packet check can take SQL.
        drop(active_reader);
        let metadata = store
            .acquire_authority(&required, &AuthorityWait::new(Duration::from_secs(2)))
            .unwrap();
        let sql = store.connection_with_authority(&metadata).unwrap();
        sql.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(epoch.current());
        assert!(programme.admit(Some(&sources[1])).unwrap().current());
        sql.execute_batch("ROLLBACK").unwrap();
        drop(sql);
        drop(metadata);
        let active_reader = enroll(Instant::now() + Duration::from_secs(2), || {
            programme.admit(Some(&sources[1]))
        });
        let epoch = active_reader.packet_epoch();
        assert!(epoch.current());
        {
            let _projection_sql = store.connection().unwrap();
            let error = store
                .prepare_telephone_programme_publication(&captured, &programme)
                .unwrap_err();
            assert_eq!(error.code, "authority-busy");
            for _ in 0..32 {
                assert!(programme.admit(Some(&sources[1])).unwrap().current());
                assert!(active_reader.current() && epoch.current());
            }
        }
        let projected = store
            .prepare_telephone_programme_publication(&captured, &programme)
            .unwrap();
        assert_eq!(appearance(&store), 1);
        assert_eq!(
            projected.snapshot().connection_id,
            attempt.snapshot().connection_id
        );
        assert!(active_reader.current() && epoch.current());
        assert_eq!(
            store
                .prepare_telephone_programme_publication(&captured, &programme)
                .unwrap()
                .record_id(),
            projected.record_id()
        );
        assert!(active_reader.current() && epoch.current());
        drop(active_reader);
        let installed_writer = store
            .acquire_authority(&required, &AuthorityWait::new(Duration::from_secs(2)))
            .unwrap();
        assert!(epoch.current());
        drop(installed_writer);
        let epoch = enroll(Instant::now() + Duration::from_secs(2), || {
            programme.admit(Some(&sources[1]))
        })
        .packet_epoch();
        assert!(epoch.current());

        store
            .revoke(&store.revalidate(&f.admin).unwrap(), &key)
            .unwrap();
        assert!(!epoch.current());
        assert!(programme.admit(Some(&sources[1])).is_err());
        assert!(programme.admit(None).is_err());
        watcher.shutdown().unwrap();
    }
}

#[test]
fn staged_sip_control_distinguishes_record_contention_from_revoked_unprojected_route() {
    for receipt_recorded in [false, true] {
        let (f, origin, sources, _, key) = setup_runtime(true);
        let (attempt, capture) = attempt(&f, &origin, &sources, &key);
        let store = Arc::new(f.store);
        let mut watcher = store.start_media_authorization_watcher().unwrap();
        let cut = Arc::new(ControlledProgrammeCut::default());
        let programme = enroll(Instant::now() + Duration::from_secs(2), || {
            store.stage_telephone_programme(
                &attempt, &[], &AuthorityWait::new(Duration::from_secs(2)), cut.clone(),
            )
        });
        cut.0.store(true, std::sync::atomic::Ordering::Release);
        let original = programme.admit(None).unwrap().packet_epoch();
        if receipt_recorded {
            store.record_telephone_programme_committed(&capture, &programme).unwrap();
        }
        let persist = || {
            if receipt_recorded {
                store.prepare_telephone_programme_publication(&capture, &programme).map(|_| ())
            } else {
                store.record_telephone_programme_committed(&capture, &programme).map(|_| ())
            }
        };
        let (record, _, _) = attempt.attempt_binding();
        let exact = crate::AuthorityScope::record(record, crate::AuthorityMode::Write).unwrap();
        let writer = store.acquire_authority(&[exact], &AuthorityWait::new(Duration::from_secs(2))).unwrap();
        assert_eq!(persist().unwrap_err().code, "authority-busy");
        assert!(original.current());
        drop(writer);
        // A different mutation is legitimate and keeps running for all of
        // revocation and journal reconciliation. It cannot own this cut.
        let other = crate::AuthorityScope::record("sibling-operation", crate::AuthorityMode::Write).unwrap();
        let _sibling = store.acquire_authority(&[other], &AuthorityWait::new(Duration::from_secs(2))).unwrap();
        store.revoke(&store.revalidate(&f.admin).unwrap(), &key).unwrap();
        assert!(!original.current());
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let error = persist().unwrap_err();
            match error.code.as_str() {
                "forbidden" | "unauthorized" => break,
                "authority-busy" if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                _ => panic!("recorded={receipt_recorded}, original revoked, control returned {error:?}"),
            }
        }
        assert_eq!(programme.admit(None).err().unwrap().code, "forbidden");
        let (observed, published): (bool, bool) = store.connection().unwrap().query_row(
            "SELECT t.observation_json IS NOT NULL, EXISTS(SELECT 1 FROM telephone_route_publications p
            WHERE p.operation_record_id=t.operation_record_id) FROM telephone_replacement_commits t
            WHERE t.operation_record_id=?1", [record], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!((observed,published),(receipt_recorded,false));
        watcher.shutdown().unwrap();
    }
}
