//! Active original status across a real SQLite writer, signed authority and lease expiry.
use super::*;

#[test]
fn current_prepared_and_submitting_handoff_get_never_reserves_command_sql() {
    for started in [false, true] {
        let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
        let _clock = crate::test_clock::Clock::at(crate::now());
        let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
        let _attempt = started.then(|| begin(&f, lease));
        let expected = status(&f, &origin);
        assert_eq!(
            expected.effects[0].state,
            if started {
                EffectState::Submitting
            } else {
                EffectState::Prepared
            }
        );
        let external = rusqlite::Connection::open(f.store.path()).unwrap();
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        std::thread::scope(|scope| {
            let (entered, ready) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel();
            let store = &f.store;
            scope.spawn(move || {
                let _sql = store.connection().unwrap();
                entered.send(()).unwrap();
                released
                    .recv_timeout(Duration::from_secs(2))
                    .expect("status waited for the primary SQL handle");
            });
            ready.recv_timeout(Duration::from_secs(2)).unwrap();
            let (claim, peer) = peer_get(&f, origin.request());
            assert!(Store::peer_scopes(&peer).held_write_scopes().is_empty());
            let direct = store
                .execute_operation_action(&f.keys[0], claim.action.clone())
                .unwrap();
            let http = store
                .execute_operation_action_claim(&f.keys[0], claim.clone())
                .unwrap();
            let signed = store
                .observe_operation_get(&f.keys[0], &claim, Some(&peer))
                .unwrap()
                .operation;
            assert_eq!(direct, expected);
            assert_eq!(http, expected);
            assert_eq!(signed, expected);
            let wrong = PeerOperationClaim {
                session_id: Some("another-session".into()),
                ..claim
            };
            assert!(store
                .observe_operation_get(&f.keys[0], &wrong, Some(&peer))
                .is_err());
            eprintln!(
                "under held command SQL and SQLite writer: signed, HTTP, direct = {:?} / {:?}",
                signed.state, signed.effects[0].state
            );
            release.send(()).unwrap();
        });
        external.execute_batch("ROLLBACK").unwrap();
        f.store
            .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.keys[0])
            .unwrap();
        assert!(f
            .store
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Get {
                    operation_id: origin.request().operation_id.clone()
                }
            )
            .is_err());
    }
}

#[test]
fn prepared_and_submitting_get_crossing_lease_expiry_requires_original_recovery_writer() {
    for started in [false, true] {
        let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
        let clock = crate::test_clock::Clock::at(crate::now());
        let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
        let expiry = lease.expires_at();
        // The worker of a started attempt is lost. While it lives, its own
        // report is awaited and a Get has nothing to recover.
        drop(started.then(|| begin(&f, lease)));
        let (claim, peer) = peer_get(&f, origin.request());
        let original = f
            .store
            .observe_operation_get(&f.keys[0], &claim, Some(&peer))
            .unwrap()
            .operation;
        assert_eq!(original.record_id, origin.record_id());
        clock.set(expiry);
        let refused = f
            .store
            .observe_operation_get(&f.keys[0], &claim, Some(&peer));
        assert_eq!(refused.err().unwrap().code, "authority-busy");
        // The attempt is journal state, which the Store folds on every read.
        let unchanged =
            crate::transitions::rows::by_record(&f.store.connection().unwrap(), origin.record_id())
                .unwrap()
                .record;
        assert_eq!(unchanged.state, OperationState::Preparing);
        assert_eq!(unchanged.revision, original.revision);
        drop(peer);
        let (claim, peer) = peer_get(&f, origin.request());
        assert!(!Store::peer_scopes(&peer).held_write_scopes().is_empty());
        let recovered = f
            .store
            .observe_operation_get(&f.keys[0], &claim, Some(&peer))
            .unwrap()
            .operation;
        assert_eq!(recovered.record_id, original.record_id);
        assert_eq!(recovered.effects.len(), 1);
        assert_eq!(recovered.effects[0].id, original.effects[0].id);
        assert_eq!(recovered.effects[0].attempt, u64::from(started));
        assert_eq!(
            recovered.state,
            if started {
                OperationState::Unknown
            } else {
                OperationState::Failed
            }
        );
        assert_eq!(
            recovered.effects[0].state,
            if started {
                EffectState::Unknown
            } else {
                EffectState::Cancelled
            }
        );
        drop(peer);
        assert_eq!(status(&f, &origin), recovered);
    }
}
