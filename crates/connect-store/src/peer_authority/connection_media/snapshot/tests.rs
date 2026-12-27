//! Controlled SQL races test capture invalidation, not physical media delivery.
use super::*;
use std::time::{Duration, Instant};
mod media_clock;
mod observer_cache;
mod observer_custody;
mod observer_retirement;
mod owned;
mod version_statements;

#[test]
fn repeated_projection_runs_the_actual_statement_and_releases_every_grant() {
    let f = Fixture::new();
    let _clock = crate::test_clock::Clock::at(crate::now());
    let sql = "SELECT value FROM packet_snapshot_test WHERE value > ?1";
    let mut previous = 0;
    // Pin the observer to prove that even a reused prepared statement
    // actually executes. A distinct closure result alone is insufficient.
    let _occupied = f
        .store
        .packet_connections
        .iter()
        .skip(1)
        .map(|slot| slot.lock().unwrap())
        .collect::<Vec<_>>();
    let mut finishes = Vec::new();
    let _primary = f.store.connection().unwrap();
    for _ in 0..3 {
        let (value, held) = f
            .store
            .try_packet_projection(
                |c| {
                    let mut query = c.prepare_cached(sql).unwrap();
                    let value = query.query_row([0], |row| row.get::<_, i64>(0)).unwrap();
                    let runs = query.get_status(rusqlite::StatementStatus::Run);
                    assert_eq!(runs, previous + 1);
                    previous = runs;
                    Ok((value, vec![f.read.clone()]))
                },
                |_, value| {
                    finishes.push(*value);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(value, 1);
        assert_eq!(
            f.store
                .try_acquire_authority(&[f.write.clone()])
                .unwrap_err()
                .code,
            "authority-busy"
        );
        drop(held);
        drop(f.store.try_acquire_authority(&[f.write.clone()]).unwrap());
    }
    assert_eq!(previous, 3);
    assert_eq!(finishes, vec![1, 1, 1]);
}

#[test]
fn alternating_original_sources_always_derive_current_metadata() {
    for _ in 0..8 {
        let f = Fixture::new();
        let calls = std::cell::Cell::new(0);
        let finishes = std::cell::Cell::new(0);
        let read = |index: i64, expected: i64| {
            f.store.try_packet_projection(
                |c| {
                    calls.set(calls.get() + 1);
                    let (value, scopes) = f.derive(c)?;
                    Ok((value * 100 + index, scopes))
                },
                |_, value| {
                    assert_eq!(
                        *value, expected,
                        "another original source cannot supply cached facts"
                    );
                    finishes.set(finishes.get() + 1);
                    Ok(())
                },
            )
        };
        let second = crate::now();
        for _ in 0..3 {
            for selected in 0..f.store.packet_connections.len() {
                let occupied: Vec<_> = f
                    .store
                    .packet_connections
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != selected)
                    .map(|(_, c)| c.lock().unwrap())
                    .collect();
                for index in 0..4 {
                    let (value, held) = read(index as i64, 100 + index as i64).unwrap();
                    assert_eq!(value, 100 + index as i64);
                    drop(held);
                }
                drop(occupied);
            }
        }
        if crate::now() != second {
            continue;
        }
        assert_eq!(
            calls.get(),
            3 * 4 * f.store.packet_connections.len(),
            "each original must supply its own current inputs"
        );
        assert_eq!(
            finishes.get(),
            3 * 4 * f.store.packet_connections.len(),
            "every observation still finishes a fresh complete file grant"
        );
        let writer = f.store.try_acquire_authority(&[f.write.clone()]).unwrap();
        for index in 0..4 {
            assert_eq!(
                read(index as i64, 100 + index as i64).unwrap_err().code,
                "authority-busy"
            );
        }
        drop(writer);
        let external = Connection::open(f.store.path()).unwrap();
        external
            .execute("UPDATE packet_snapshot_test SET value=2", [])
            .unwrap();
        for selected in 0..f.store.packet_connections.len() {
            let occupied: Vec<_> = f
                .store
                .packet_connections
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != selected)
                .map(|(_, c)| c.lock().unwrap())
                .collect();
            for index in 0..4 {
                let (value, held) = read(index as i64, 200 + index as i64).unwrap();
                assert_eq!(
                    value,
                    200 + index as i64,
                    "a commit invalidates every source/observer pair"
                );
                drop(held);
            }
            drop(occupied);
        }
        return;
    }
    panic!("No unchanged clock interval for the controlled alternating-source boundary");
}

#[test]
fn current_packet_metadata_survives_unrelated_sql_custody_but_observes_commits_and_authority() {
    let f = Fixture::new();
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 1);

    // An unrelated control reader can retain the primary SQL mutex while
    // media remains authorized. Packet policy must still derive current facts
    // and enter a fresh complete authority interval without borrowing SQL.
    let primary = f.store.connection().unwrap();
    let (value, held) = acquire(&f.store, |c| f.derive(c))
        .expect("unrelated primary SQL custody must not mute current packet reads");
    assert_eq!(value, 1);
    assert_eq!(
        f.store
            .try_acquire_authority(&[f.write.clone()])
            .unwrap_err()
            .code,
        "authority-busy",
        "independent SQL observation still owns fresh file custody"
    );
    drop(held);

    // A committed same-Store update invalidates old metadata even though its
    // read-only observer did not execute the write or change total_changes.
    primary
        .execute("UPDATE packet_snapshot_test SET value=2", [])
        .unwrap();
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 2);
    let writer = f.store.try_acquire_authority(&[f.write.clone()]).unwrap();
    assert_eq!(
        acquire(&f.store, |c| f.derive(c)).unwrap_err().code,
        "authority-busy",
        "an earlier observation never bypasses current exclusive authority"
    );
    drop(writer);
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 2);
    drop(primary);
}

#[test]
fn fresh_projection_resolves_once_when_sql_and_clock_are_unchanged() {
    let f = Fixture::new();
    for _ in 0..8 {
        let second = crate::now();
        let mut resolutions = 0;
        let (value, held) = acquire(&f.store, |c| {
            resolutions += 1;
            f.derive(c)
        })
        .unwrap();
        assert_eq!(value, 1);
        assert!(f.store.try_connection().is_ok(), "SQL ends before delivery");
        assert_eq!(
            f.store
                .try_acquire_authority(&[f.write.clone()])
                .unwrap_err()
                .code,
            "authority-busy",
            "fresh current file custody survives SQL release"
        );
        drop(held);
        if crate::now() == second {
            assert_eq!(
                resolutions, 1,
                "unchanged complete projection is not repeated"
            );
            return;
        }
    }
    panic!("No unchanged policy-clock interval available for the controlled read test");
}

#[test]
fn returning_a_projection_does_not_clone_prior_facts_or_hold_sql() {
    // A non-Clone result proves no retained copy is required.
    struct Projection(i64);
    let f = Fixture::new();
    for _ in 0..2 {
        let (value, guard) = f
            .store
            .try_packet_projection(
                |c| f.derive(c).map(|(n, scopes)| (Projection(n), scopes)),
                |_, _| Ok(()),
            )
            .unwrap();
        assert_eq!(value.0, 1);
        assert!(f.store.packet_connections[0].try_lock().is_ok());
        drop(guard);
    }
}

#[test]
fn packet_metadata_uses_only_fresh_scope_coverage_after_a_version_change() {
    let f = Fixture::new();
    let scopes = [
        f.read.clone(),
        AuthorityScope::identity("changed-packet", AuthorityMode::Read).unwrap(),
        AuthorityScope::identity("latest-packet", AuthorityMode::Read).unwrap(),
    ];
    let derive = |c: &Connection| {
        let (value, _) = f.derive(c)?;
        Ok((value, vec![scopes[(value - 1) as usize].clone()]))
    };
    drop(acquire(&f.store, derive).unwrap());
    f.store
        .connection()
        .unwrap()
        .execute("UPDATE packet_snapshot_test SET value=2", [])
        .unwrap();
    // Old metadata scope contention is not current authority. A changed SQL
    // version must derive and admit the new complete scope set instead.
    let old_writer = f.store.try_acquire_authority(&[f.write.clone()]).unwrap();
    let (value, current) = acquire(&f.store, derive).unwrap();
    assert_eq!(value, 2);
    drop(current);
    drop(old_writer);
    f.store
        .connection()
        .unwrap()
        .execute("UPDATE packet_snapshot_test SET value=3", [])
        .unwrap();
    let latest_writer = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::identity("latest-packet", AuthorityMode::Write).unwrap(),
        ])
        .unwrap();
    assert_eq!(
        acquire(&f.store, derive).unwrap_err().code,
        "authority-busy"
    );
    // The optimistic old reader is disposable, and cannot lend its different
    // file custody to the refusing current scope or survive failed admission.
    drop(
        f.store
            .try_acquire_authority(&[AuthorityScope::identity(
                "changed-packet",
                AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap(),
    );
    drop(latest_writer);
    assert_eq!(acquire(&f.store, derive).unwrap().0, 3);
}

struct Fixture {
    packet_scope: Option<crate::PacketObserverScope>,
    _dir: tempfile::TempDir,
    store: Arc<Store>,
    read: AuthorityScope,
    write: AuthorityScope,
}

#[test]
fn packet_metadata_is_rederived_for_each_bounded_sql_observer() {
    let f = Fixture::new();
    for _ in 0..8 {
        let second = crate::now();
        let mut resolutions = 0;
        for _ in 0..3 {
            for selected in 0..f.store.packet_connections.len() {
                // Force real independent SQL custody, without swapping or
                // pretending equal data_version values identify a connection.
                let occupied: Vec<_> = f
                    .store
                    .packet_connections
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != selected)
                    .map(|(_, connection)| connection.lock().unwrap())
                    .collect();
                let (value, held) = acquire(&f.store, |c| {
                    resolutions += 1;
                    f.derive(c)
                })
                .unwrap();
                assert_eq!(value, 1);
                drop(held);
                drop(occupied);
            }
        }
        if crate::now() != second {
            continue;
        }
        assert_eq!(
            resolutions,
            3 * f.store.packet_connections.len(),
            "each observer derives again even without a commit"
        );
        let writer = f.store.try_acquire_authority(&[f.write.clone()]).unwrap();
        assert_eq!(
            acquire(&f.store, |c| f.derive(c)).unwrap_err().code,
            "authority-busy",
            "every observation needs a fresh complete file interval"
        );
        drop(writer);
        let external = Connection::open(f.store.path()).unwrap();
        for value in 2..=12 {
            external
                .execute("UPDATE packet_snapshot_test SET value=?1", [value])
                .unwrap();
            for selected in 0..f.store.packet_connections.len() {
                let occupied: Vec<_> = f
                    .store
                    .packet_connections
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != selected)
                    .map(|(_, connection)| connection.lock().unwrap())
                    .collect();
                assert_eq!(
                    acquire(&f.store, |c| f.derive(c)).unwrap().0,
                    value,
                    "an external commit must invalidate every observer's old metadata"
                );
                drop(occupied);
            }
        }
        return;
    }
    panic!("No unchanged clock interval for the controlled observer test");
}
impl Fixture {
    fn new() -> Self {
        Self::with_store(|_| ()).0
    }

    fn with_second_connection() -> (Self, Store) {
        Self::with_store(|original| {
            // Opening a Store validates the committed schema. Open both handles
            // before adding the test table they will then observe independently.
            Store::open_administration(original.path(), connect_protocol::Limits::default())
                .unwrap()
        })
    }

    fn with_store<T>(additional: impl FnOnce(&Store) -> T) -> (Self, T) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize_owned_for_test(
                &dir.path().join("state.sqlite3"),
                connect_protocol::Limits::default(),
            )
            .unwrap(),
        );
        let additional = additional(&store);
        store
            .connection()
            .unwrap()
            .execute_batch(
                "CREATE TABLE packet_snapshot_test(value INTEGER NOT NULL);
                 INSERT INTO packet_snapshot_test VALUES(1);",
            )
            .unwrap();
        let packet_scope = Some(store.retain_packet_observers().unwrap());
        (
            Self {
                packet_scope,
                _dir: dir,
                store,
                read: AuthorityScope::identity("packet-test", AuthorityMode::Read).unwrap(),
                write: AuthorityScope::identity("packet-test", AuthorityMode::Write).unwrap(),
            },
            additional,
        )
    }
    fn derive(&self, c: &Connection) -> Result<(i64, Vec<AuthorityScope>)> {
        let value = c
            .query_row("SELECT value FROM packet_snapshot_test", [], |r| r.get(0))
            .map_err(|_| Error::storage())?;
        Ok((value, vec![self.read.clone()]))
    }
}

#[test]
fn compound_packet_projection_clock_edge_revalidates_under_original_interval_and_expiry() {
    let f = Fixture::new();
    let calls = std::cell::Cell::new(0);
    let mut writer = None;
    let mut original_interval = None;
    let expiries = std::cell::RefCell::new(Vec::new());
    let result = f.store.try_current_packet_projection(
        |c| {
            let (facts, scopes) = f.derive(c)?;
            let expiry = crate::now() + 5;
            expiries.borrow_mut().push(expiry);
            Ok((facts, scopes, expiry))
        },
        |_, facts, held, expiry| {
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                original_interval = Some(held.clone());
                let store = f.store.clone();
                let scope = f.write.clone();
                writer = Some(std::thread::spawn(move || {
                    store.acquire_authority(
                        &[scope],
                        &crate::AuthorityWait::new(Duration::from_secs(2)),
                    )
                }));
                let until = Instant::now() + Duration::from_millis(500);
                while f.store.try_acquire_authority(&[f.read.clone()]).is_ok() {
                    assert!(Instant::now() < until, "writer never queued");
                    std::thread::yield_now();
                }
                let second = crate::now();
                while crate::now() == second {
                    std::thread::sleep(Duration::from_millis(2));
                }
            }
            assert!(Arc::ptr_eq(original_interval.as_ref().unwrap(), &held));
            assert_eq!(expiry, expiries.borrow()[0], "original expiry cannot renew");
            Ok((*facts, held, expiry))
        },
    );
    // Release the extra test reference even when the old helper refuses, so
    // the negative test cannot strand its independently queued writer.
    drop(original_interval);
    let (value, held, expiry) = result.unwrap();
    assert_eq!(value, 1);
    assert!(calls.get() >= 2 && calls.get() <= 3);
    assert!(expiries.borrow().iter().any(|later| *later > expiry));
    assert!(!writer.as_ref().unwrap().is_finished());
    drop(held);
    drop(writer.unwrap().join().unwrap().unwrap());
}

#[test]
fn compound_packet_projection_releases_every_reader_when_final_construction_crosses_a_commit() {
    for refused in [false, true] {
        let f = Fixture::new();
        let external = Connection::open(f.store.path()).unwrap();
        let result = f.store.try_current_packet_projection(
            |c| {
                f.derive(c)
                    .map(|(facts, scopes)| (facts, scopes, crate::now() + 5))
            },
            |_, facts, held, _expiry| {
                assert_eq!(*facts, 1);
                assert!(f.store.authority_covers(&held, &[f.read.clone()]));
                external
                    .execute("UPDATE packet_snapshot_test SET value=2", [])
                    .unwrap();
                if refused {
                    Err(Error::forbidden())
                } else {
                    Ok((*facts, held))
                }
            },
        );
        assert_eq!(result.err().unwrap().code, "authority-busy");
        drop(f.store.try_acquire_authority(&[f.write.clone()]).unwrap());
        let command_sql = f.store.connection().unwrap();
        let (value, held) = f
            .store
            .try_current_packet_projection(
                |c| {
                    f.derive(c)
                        .map(|(facts, scopes)| (facts, scopes, crate::now() + 5))
                },
                |_, value, held, _expiry| Ok((*value, held)),
            )
            .unwrap();
        assert_eq!(value, 2);
        assert!(f.store.try_acquire_authority(&[f.write.clone()]).is_err());
        drop(command_sql);
        drop(held);
        drop(f.store.try_acquire_authority(&[f.write.clone()]).unwrap());
    }
}

#[test]
fn packet_snapshot_external_commit_refuses_stale_facts_releases_reader_and_recovers() {
    let f = Fixture::new();
    let external = Connection::open(f.store.path()).unwrap();
    let result = acquire(&f.store, |c| {
        let facts = f.derive(c)?;
        // A different process/Store can commit despite this Store's SQL mutex.
        // Model a completed mutation between fact resolution and file admission.
        external
            .execute("UPDATE packet_snapshot_test SET value=2", [])
            .unwrap();
        Ok(facts)
    });
    assert_eq!(result.unwrap_err().code, "authority-busy");
    // No stale reader survives the failed capture to obstruct a current writer.
    drop(f.store.try_acquire_authority(&[f.write.clone()]).unwrap());
    let (value, held) = acquire(&f.store, |c| f.derive(c)).unwrap();
    assert_eq!(value, 2);
    assert!(f.store.try_connection().is_ok(), "SQL ends before IO");
    assert_eq!(
        f.store
            .try_acquire_authority(&[f.write.clone()])
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(held);
    assert!(f.store.try_acquire_authority(&[f.write]).is_ok());
}

#[test]
fn packet_snapshot_refusal_after_a_commit_is_unavailable_not_definite_retirement() {
    for borrowed in [false, true] {
        let f = Fixture::new();
        let external = Connection::open(f.store.path()).unwrap();
        let held = borrowed.then(|| f.store.try_acquire_authority(&[f.read.clone()]).unwrap());
        let derive = |c: &Connection| -> Result<(i64, Vec<AuthorityScope>)> {
            assert_eq!(f.derive(c)?.0, 1);
            // A multi-query policy resolver can observe preparation before a
            // commit and terminal execution afterwards. That mixed refusal is
            // not proof that the physical source lost current authority.
            external
                .execute("UPDATE packet_snapshot_test SET value=2", [])
                .unwrap();
            Err(Error::forbidden())
        };
        let result = if let Some(held) = &held {
            current_under(&f.store, held, derive)
        } else {
            acquire(&f.store, derive).map(|(value, _)| value)
        };
        assert_eq!(
            result.unwrap_err().code,
            "authority-busy",
            "borrowed={borrowed}"
        );
        drop(held);
        assert!(f.store.try_acquire_authority(&[f.write.clone()]).is_ok());
        assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 2);
        let refusal = acquire::<i64>(&f.store, |_| Err(Error::forbidden()));
        assert_eq!(refusal.unwrap_err().code, "forbidden");
    }
}

#[test]
fn packet_snapshot_primary_connection_write_also_invalidates_capture() {
    let f = Fixture::new();
    let result = acquire(&f.store, |c| {
        let facts = f.derive(c)?;
        f.store
            .connection()
            .unwrap()
            .execute("UPDATE packet_snapshot_test SET value=3", [])
            .unwrap();
        Ok(facts)
    });
    assert_eq!(result.unwrap_err().code, "authority-busy");
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 3);
}

#[test]
fn packet_snapshot_refuses_queued_writer_without_waiting_under_sql_and_recovers() {
    let f = Fixture::new();
    let held = f.store.try_acquire_authority(&[f.read.clone()]).unwrap();
    let store = f.store.clone();
    let write = f.write.clone();
    let writer = std::thread::spawn(move || {
        store.acquire_authority(&[write], &crate::AuthorityWait::new(Duration::from_secs(3)))
    });
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match f.store.try_acquire_authority(&[f.read.clone()]) {
            Err(error) => {
                assert_eq!(error.code, "authority-busy");
                break;
            }
            Ok(read) => drop(read),
        }
        assert!(Instant::now() < deadline, "writer never queued");
        std::thread::yield_now();
    }
    let start = Instant::now();
    assert_eq!(
        acquire(&f.store, |c| f.derive(c)).unwrap_err().code,
        "authority-busy"
    );
    assert!(start.elapsed() < Duration::from_millis(500));
    drop(held);
    let exclusive = writer.join().unwrap().unwrap();
    assert_eq!(
        acquire(&f.store, |c| f.derive(c)).unwrap_err().code,
        "authority-busy"
    );
    drop(exclusive);
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 1);
}

#[test]
fn packet_metadata_repeated_reads_have_independent_file_custody() {
    let f = Fixture::new();
    let _clock = crate::test_clock::Clock::at(crate::now());
    let count = std::cell::Cell::new(0);
    let derive = |c: &Connection| {
        count.set(count.get() + 1);
        f.derive(c)
    };
    let (one, first) = acquire(&f.store, derive).unwrap();
    let (two, second) = acquire(&f.store, derive).unwrap();
    assert_eq!((one, two), (1, 1));
    assert!(!Arc::ptr_eq(&first, &second));
    assert_eq!(count.get(), 2);
    drop(first);
    assert_eq!(
        f.store
            .try_acquire_authority(&[f.write.clone()])
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(second);
    let writer = f.store.try_acquire_authority(&[f.write.clone()]).unwrap();
    assert_eq!(
        acquire(&f.store, derive).unwrap_err().code,
        "authority-busy"
    );
    drop(writer);
    assert_eq!(acquire(&f.store, derive).unwrap().0, 1);
    assert_eq!(count.get(), 4);
}

#[test]
fn current_packet_reads_observe_external_own_schema_and_connection_changes() {
    let (f, other) = Fixture::with_second_connection();
    let _other_packet_scope = other.retain_packet_observers().unwrap();
    let clock = crate::test_clock::Clock::at(crate::now());
    let calls = std::cell::Cell::new(0);
    let derive = |c: &Connection| {
        calls.set(calls.get() + 1);
        f.derive(c)
    };
    assert_eq!(acquire(&f.store, derive).unwrap().0, 1);
    let external = Connection::open(f.store.path()).unwrap();
    external
        .execute("UPDATE packet_snapshot_test SET value=2", [])
        .unwrap();
    assert_eq!(acquire(&f.store, derive).unwrap().0, 2);
    f.store
        .connection()
        .unwrap()
        .execute("UPDATE packet_snapshot_test SET value=3", [])
        .unwrap();
    assert_eq!(acquire(&f.store, derive).unwrap().0, 3);
    clock.set(crate::now() + 1);
    assert_eq!(acquire(&f.store, derive).unwrap().0, 3);
    f.store
        .connection()
        .unwrap()
        .execute_batch("ALTER TABLE packet_snapshot_test ADD COLUMN marker INTEGER")
        .unwrap();
    assert_eq!(acquire(&f.store, derive).unwrap().0, 3);
    assert_eq!(acquire(&other, derive).unwrap().0, 3);
    assert_eq!(calls.get(), 6);
}

#[test]
fn failed_capture_retains_no_grant_or_result() {
    let f = Fixture::new();
    let external = Connection::open(f.store.path()).unwrap();
    let err = acquire(&f.store, |c| {
        let facts = f.derive(c)?;
        external
            .execute("UPDATE packet_snapshot_test SET value=9", [])
            .unwrap();
        Ok(facts)
    })
    .unwrap_err();
    assert_eq!(err.code, "authority-busy");
    drop(f.store.try_acquire_authority(&[f.write.clone()]).unwrap());
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 9);
}

#[test]
fn packet_snapshot_clock_boundary_rechecks_with_owned_reader_behind_queued_writer() {
    let f = Fixture::new();
    let mut calls = 0;
    let mut writer = None;
    let (value, held) = acquire_at(
        &f.store,
        |c, stamp| {
            calls += 1;
            if calls == 1 {
                // Actual policy-clock crossing, without changing the system clock.
                while crate::now() == stamp.second {
                    std::thread::sleep(Duration::from_millis(2));
                }
            } else {
                let store = f.store.clone();
                let scope = f.write.clone();
                writer = Some(std::thread::spawn(move || {
                    store.acquire_authority(
                        &[scope],
                        &crate::AuthorityWait::new(Duration::from_secs(2)),
                    )
                }));
                let deadline = Instant::now() + Duration::from_millis(500);
                loop {
                    if f.store.try_acquire_authority(&[f.read.clone()]).is_err() {
                        break;
                    }
                    assert!(Instant::now() < deadline, "writer never queued");
                    std::thread::yield_now();
                }
            }
            f.derive(c)
        },
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!((value, calls), (1, 2));
    assert!(!writer.as_ref().unwrap().is_finished());
    drop(held);
    drop(writer.unwrap().join().unwrap().unwrap());
}

#[test]
fn packet_snapshot_releases_sql_during_actual_admission_and_refuses_reacquire_contention() {
    let f = Fixture::new();
    let mut occupied = None;
    let result = acquire_with(
        &f.store,
        |c, _| f.derive(c),
        |_| Ok(()),
        |scopes| {
            // This is the actual admission boundary after capture, not a sleep.
            // A competing Store read can own SQL while every original file scope is
            // freshly admitted. Failure to reacquire SQL must drop that whole guard.
            occupied = Some(occupy_packet_sql(&f.store));
            f.store.try_acquire_authority(scopes)
        },
    );
    assert_eq!(result.unwrap_err().code, "authority-busy");
    drop(f.store.try_acquire_authority(&[f.write.clone()]).unwrap());
    drop(occupied);
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 1);
}

#[test]
fn packet_snapshot_releases_sql_for_current_mutation_and_rejects_mixed_capture() {
    let f = Fixture::new();
    let result = acquire_with(
        &f.store,
        |c, _| f.derive(c),
        |_| Ok(()),
        |scopes| {
            let c = f.store.try_connection().unwrap();
            c.execute("UPDATE packet_snapshot_test SET value=7", [])
                .unwrap();
            drop(c);
            f.store.try_acquire_authority(scopes)
        },
    );
    assert_eq!(result.unwrap_err().code, "authority-busy");
    drop(f.store.try_acquire_authority(&[f.write.clone()]).unwrap());
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 7);
}

fn occupy_packet_sql(
    store: &Store,
) -> Vec<std::sync::MutexGuard<'_, crate::packet_observation::Slot>> {
    let held: Vec<_> = store
        .packet_connections
        .iter()
        .map(|slot| slot.try_lock().unwrap())
        .collect();
    assert_eq!(held.len(), 4, "all original bounded slots are occupied");
    held
}

#[test]
fn packet_sql_observers_are_read_only_and_release_after_saturation() {
    let f = Fixture::new();
    let held = occupy_packet_sql(&f.store);
    let error = acquire(&f.store, |c| f.derive(c)).unwrap_err();
    assert_eq!(error.code, "authority-busy");
    assert_eq!(error.message, "All current packet observers are busy");
    assert!(held[0]
        .execute("UPDATE packet_snapshot_test SET value=9", [])
        .is_err());
    assert!(f.store.try_acquire_authority(&[f.write.clone()]).is_ok());
    drop(held);
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 1);
}

#[tokio::test]
async fn compound_projection_waits_for_the_exact_observer_reservation_before_any_sql() {
    let f = Fixture::new();
    let pool = &f.store.packet_connections;
    let observer = pool.observe().unwrap();
    let mut held = pool
        .iter()
        .map(|_| pool.reserve(&observer).unwrap())
        .collect::<Vec<_>>();
    let mut reads = 0;
    let (result, mut busy) = Store::contended_attempt(|| {
        acquire(&f.store, |c| {
            reads += 1;
            f.derive(c)
        })
    });
    assert_eq!(result.unwrap_err().code, "authority-busy");
    assert_eq!(reads, 0);
    assert!(busy.blocked());
    drop(pool.connection_reserved(&observer, &held[0]).unwrap());
    drop(pool.observe().unwrap());
    tokio::select! { biased;
        _ = busy.released() => panic!("no observer was released"),
        _ = std::future::ready(()) => {},
    }
    drop(held.pop().unwrap());
    tokio::time::timeout(Duration::from_secs(5), busy.released())
        .await
        .unwrap();
    assert_eq!(acquire(&f.store, |c| f.derive(c)).unwrap().0, 1);
}

mod full_custody;

mod slot_reservation;

#[test]
fn repeated_compound_projection_reseals_after_finish_and_never_publishes_a_cross_commit() {
    for refused in [false, true] {
        let f = Fixture::new();
        let _occupied = f
            .store
            .packet_connections
            .iter()
            .skip(1)
            .map(|slot| slot.lock().unwrap())
            .collect::<Vec<_>>();
        let external = Connection::open(f.store.path()).unwrap();
        let derive = |c: &Connection| f.derive(c).map(|(v, s)| (v, s, crate::now() + 5));
        f.store
            .try_current_packet_projection(derive, |_, _, _, _| Ok(()))
            .unwrap();
        let result = f
            .store
            .try_current_packet_projection(derive, |_, facts, held, _| {
                assert_eq!(*facts, 1);
                assert!(f.store.authority_covers(&held, &[f.read.clone()]));
                external
                    .execute("UPDATE packet_snapshot_test SET value=2", [])
                    .unwrap();
                if refused {
                    return Err(Error::forbidden());
                }
                Ok(())
            });
        assert_eq!(result.unwrap_err().code, "authority-busy");
        drop(f.store.try_acquire_authority(&[f.write.clone()]).unwrap());
        let value = f
            .store
            .try_current_packet_projection(derive, |_, facts, _, _| Ok(*facts))
            .unwrap();
        assert_eq!(value, 2, "external commit reused stale positive metadata");
    }
}

#[test]
fn repeated_compound_projection_clock_reconstruction_keeps_original_interval_expiry_and_writer_fence(
) {
    let f = Fixture::new();
    let _occupied = f
        .store
        .packet_connections
        .iter()
        .skip(1)
        .map(|slot| slot.lock().unwrap())
        .collect::<Vec<_>>();
    let expiries = std::cell::RefCell::new(Vec::new());
    let derive = |c: &Connection| {
        let (facts, scopes) = f.derive(c)?;
        let expiry = crate::now() + 5;
        expiries.borrow_mut().push(expiry);
        Ok((facts, scopes, expiry))
    };
    f.store
        .try_current_packet_projection(derive, |_, _, _, _| Ok(()))
        .unwrap();
    // Declared before all retained interval/result references: unwind releases
    // those references first, then joins the original bounded writer.
    struct OriginalWriter(Option<std::thread::JoinHandle<Result<Arc<AuthorityGuardSet>>>>);
    impl Drop for OriginalWriter {
        fn drop(&mut self) {
            if let Some(writer) = self.0.take() {
                drop(writer.join());
            }
        }
    }
    let mut writer = OriginalWriter(None);
    let mut original_interval = None;
    let mut original_expiry = None;
    let calls = std::cell::Cell::new(0);
    let clock = crate::test_clock::Clock::at(crate::now());
    let result = f
        .store
        .try_current_packet_projection(derive, |_, facts, held, expiry| {
            if original_interval.is_none() {
                original_interval = Some(held.clone());
                original_expiry = Some(expiry);
                let store = f.store.clone();
                let scope = f.write.clone();
                writer.0 = Some(std::thread::spawn(move || {
                    store.acquire_authority(
                        &[scope],
                        &crate::AuthorityWait::new(Duration::from_secs(2)),
                    )
                }));
                crate::authority_fences::test_wait_for_writer(&f.store, &f.write);
                clock.set(crate::now() + 1);
            }
            if let Some(original) = &original_interval {
                calls.set(calls.get() + 1);
                assert!(Arc::ptr_eq(original, &held));
                assert_eq!(
                    Some(expiry),
                    original_expiry,
                    "clock reconstruction renewed expiry"
                );
            }
            Ok((*facts, held, expiry))
        });
    drop(original_interval);
    let writer = writer
        .0
        .take()
        .expect("clock control did not queue its original writer");
    let was_blocked = !writer.is_finished();
    let value = result.as_ref().map(|v| v.0).ok();
    let expiry = result.as_ref().map(|v| v.2).ok();
    drop(result);
    let joined = writer.join().unwrap().unwrap();
    drop(joined);
    assert!(was_blocked, "writer escaped original live interval");
    assert_eq!(value, Some(1));
    assert!(calls.get() >= 2 && calls.get() <= 3);
    assert!(expiries.borrow().iter().any(|later| Some(*later) > expiry));
}
