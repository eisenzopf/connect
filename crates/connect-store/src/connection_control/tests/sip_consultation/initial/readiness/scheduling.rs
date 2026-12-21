//! Actual-observer-shaped metadata hints; no SIP/Core runtime qualification.
use super::*;
use crate::changed_rows::Changed as _;

#[test]
fn sip_ready_hint_tracks_original_connected_generation_runtime_and_captured_retirement() {
    for fault in ["runtime", "generation", "retirement"] {
        let (f, root, _, initial, media, observed, signal) = consent();
        assert!(!f
            .store
            .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
            .unwrap());
        f.store
            .record_private_initial_telephone_connected(media, &observed)
            .unwrap();
        let before = counts(&f);
        assert!(f
            .store
            .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
            .unwrap());
        drop(
            f.store
                .try_acquire_authority(&[AuthorityScope::conversation(
                    &f.cid,
                    AuthorityMode::Write,
                )
                .unwrap()])
                .unwrap(),
        );
        assert_eq!(counts(&f), before);
        match fault {
            "runtime" => {
                f.change_fixture()
                    .execute(
                        "UPDATE connections SET observed_runtime_id='other-runtime' WHERE id=?1",
                        [initial.connection_id()],
                    )
                    .changed();
            }
            "generation" => {
                f.change_fixture()
                    .execute(
                        "UPDATE connections SET generation=generation+1 WHERE id=?1",
                        [initial.connection_id()],
                    )
                    .changed();
            }
            _ => f
                .store
                .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(true))
                .unwrap(),
        }
        assert!(
            !f.store
                .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
                .unwrap(),
            "{fault}"
        );
    }
}

#[test]
fn sip_ready_hint_needs_current_named_consult_authority_and_owns_no_idle_reader() {
    let (f, root, _, _, media, observed, _) = consent();
    f.store
        .record_private_initial_telephone_connected(media, &observed)
        .unwrap();
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let mut scope = actor.scope.clone();
    scope.operations.retain(|op| op != "session.consult");
    let key = f
        .store
        .issue(&actor.identity_id, scope, crate::now() + 600)
        .unwrap()
        .id;
    assert!(f
        .store
        .native_consultation_has_ready_leg(&key, root.record_id())
        .is_err());
    assert!(f
        .store
        .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
        .unwrap());
    f.change_fixture()
        .execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[0]])
        .changed();
    assert!(f
        .store
        .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
        .is_err());
    drop(
        f.store
            .try_acquire_authority(&[
                AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
            ])
            .unwrap(),
    );
}

#[test]
fn mounted_scheduling_hint_requires_issued_private_answer_and_withdraws_without_sql_joins() {
    thread_local! { static READS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    fn trace(sql: &str) {
        if sql.contains("consultation_candidate_bindings")
            || sql.contains("issued_initial_telephone_private_acceptances")
            || sql.contains("current_native_lifetimes")
            || sql.contains("current_native_connections")
        {
            READS.set(READS.get() + 1);
        }
    }
    let (f, root, _, initial, media, observed, signal) = consent();
    let hint = |key: &str, record: &str| {
        f.store.connection().unwrap().trace(Some(trace));
        let result = f.store.native_consultation_has_ready_leg(key, record);
        f.store.connection().unwrap().trace(None);
        assert_eq!(READS.get(), 0);
        result
    };
    assert!(!hint(&f.keys[0], root.record_id()).unwrap());
    f.store
        .record_private_initial_telephone_connected(media, &observed)
        .unwrap();
    assert!(hint(&f.keys[0], root.record_id()).unwrap());
    assert!(!hint(&f.keys[0], initial.record_id()).unwrap());
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let key = f
        .store
        .issue(&actor.identity_id, actor.scope.clone(), crate::now() + 600)
        .unwrap()
        .id;
    assert!(hint(&key, root.record_id()).unwrap());
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &key).unwrap();
    assert!(hint(&key, root.record_id()).is_err());
    assert!(hint(&f.keys[0], root.record_id()).unwrap());
    f.store
        .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(true))
        .unwrap();
    assert!(!hint(&f.keys[0], root.record_id()).unwrap());
}
