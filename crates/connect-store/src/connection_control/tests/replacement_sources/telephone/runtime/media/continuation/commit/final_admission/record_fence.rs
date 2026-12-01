//! Live controls on the original Record file using a real started SIP commit.
use super::*;
use connect_protocol::transitions::OperationAction;
use std::time::Duration;

#[derive(Clone, Copy, PartialEq)]
enum Action {
    Cancel,
    RecoverGet,
    RecoverClaim,
    RecoverWorker,
}

fn started(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[Arc<crate::NativeMediaOrigin>],
    key: &str,
) -> (
    Arc<crate::TelephoneReplacementCommitAttempt>,
    crate::TelephoneReplacementSceneRead,
) {
    let resources = prepared(f, origin, sources, key);
    let scene = f
        .store
        .try_telephone_replacement_scene_read(resources, sources)
        .unwrap();
    let plan = f
        .store
        .prepare_telephone_replacement_commit(&scene)
        .unwrap();
    let wait = crate::AuthorityWait::new(Duration::from_secs(1));
    f.store
        .try_begin_prepared_telephone_replacement_commit_with_wait(&plan, scene, &wait)
        .unwrap()
        .unwrap()
}

#[test]
fn original_sip_record_fences_first_and_readmitted_cut() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    // An already-flowing route holds independent shared media custody.
    // Starting and re-admitting this operation must never upgrade that scope.
    let active = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap();
    let resources = prepared(&f, &origin, &sources, &key);
    let scene = f
        .store
        .try_telephone_replacement_scene_read(resources, &sources)
        .unwrap();
    let plan = f
        .store
        .prepare_telephone_replacement_commit(&scene)
        .unwrap();
    let incumbent = f.store.try_acquire_authority(&[active]).unwrap();
    let wait = crate::AuthorityWait::new(Duration::from_secs(1));
    let (attempt, first) = f
        .store
        .try_begin_prepared_telephone_replacement_commit_with_wait(&plan, scene, &wait)
        .unwrap()
        .expect("starting the original attempt must coexist with media custody");
    let record = attempt.attempt_binding().0;
    let read = crate::AuthorityScope::record(record, crate::AuthorityMode::Read).unwrap();
    assert_eq!(
        f.store
            .try_acquire_authority(std::slice::from_ref(&read))
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(first);
    let wait = crate::AuthorityWait::new(Duration::from_secs(1));
    let repeated = f
        .store
        .try_telephone_replacement_commit_attempt_scene_write(&attempt, &wait)
        .unwrap();
    assert_eq!(
        f.store
            .try_acquire_authority(std::slice::from_ref(&read))
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(repeated);
    drop(incumbent);
    drop(f.store.try_acquire_authority(&[read]).unwrap());
}

fn exercise(action: Action) {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let (attempt, scene) = started(&f, &origin, &sources, &key);
    let record = attempt.attempt_binding().0;
    drop(scene);
    let record_writer = crate::AuthorityScope::record(record, crate::AuthorityMode::Write).unwrap();
    let custody = f.store.try_acquire_authority(&[record_writer]).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let target = origin.request().operation_id.clone();
    let get = || OperationAction::Get {
        operation_id: target.clone(),
    };
    // A read of the live original and a different record can still proceed.
    f.store.execute_operation_action(&f.admin, get()).unwrap();
    let other = crate::AuthorityScope::record("different-test-record", crate::AuthorityMode::Write)
        .unwrap();
    drop(f.store.try_acquire_authority(&[other]).unwrap());
    let expires: i64 = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT expires_at FROM native_replacements WHERE operation_record_id=?1",
            [record],
            |row| row.get(0),
        )
        .unwrap();
    let store = &f.store;
    let credential = &f.admin;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|workers| {
        let worker = workers.spawn(|| {
            crate::authority_fences::with_waited_lock_probe(
                move || {
                    tx.send(()).unwrap();
                },
                || {
                    // Place this worker exactly at the original durable lease's expiry.
                    let _clock =
                        (action != Action::Cancel).then(|| crate::test_clock::Clock::at(expires));
                    match action {
                        Action::Cancel => store
                            .execute_operation_action(
                                credential,
                                OperationAction::Cancel {
                                    operation_id: "cancel-original-held-record".into(),
                                    target_operation_id: target.clone(),
                                    reason: None,
                                },
                            )
                            .map(|_| ()),
                        Action::RecoverGet => store
                            .execute_operation_action(credential, get())
                            .map(|_| ()),
                        Action::RecoverClaim => store
                            .execute_operation_action_claim(
                                credential,
                                crate::PeerOperationClaim {
                                    action: get(),
                                    conversation_id: Some(f.cid.clone()),
                                    session_id: None,
                                    connection_id: None,
                                },
                            )
                            .map(|_| ()),
                        Action::RecoverWorker => store.recover_transition_work(100).map(|_| ()),
                    }
                },
            )
        });
        rx.recv_timeout(Duration::from_secs(1))
            .expect("actual original record fence must block the writer");
        assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), before);
        drop(custody);
        worker.join().unwrap().unwrap();
    });
    let (state, cancelled, effect): (String, bool, String) = store.connection().unwrap().query_row(
        "SELECT o.state,o.cancel_requested,e.state FROM operations o JOIN telephone_replacement_commits t ON t.operation_record_id=o.record_id JOIN operation_effects e ON e.id=t.effect_id WHERE o.record_id=?1",
        [record], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    assert_eq!(state, "unknown");
    assert_eq!(cancelled, action == Action::Cancel);
    if action != Action::Cancel {
        assert_eq!(effect, "unknown");
    }
}

#[test]
fn original_sip_record_fences_public_cancel() {
    exercise(Action::Cancel)
}
#[test]
fn original_sip_record_fences_due_get_recovery() {
    exercise(Action::RecoverGet)
}
#[test]
fn original_sip_record_fences_asserted_get_recovery() {
    exercise(Action::RecoverClaim)
}
#[test]
fn original_sip_record_fences_worker_recovery() {
    exercise(Action::RecoverWorker)
}

#[test]
fn original_sip_programme_final_scene_coexists_with_staged_successor_and_rejects_revocation() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Cut(AtomicBool);
    impl crate::TelephoneProgrammeCut for Cut {
        fn committed(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }
    let (f, origin, sources, _, key) = setup_runtime(true);
    let (attempt, initial_writer) = started(&f, &origin, &sources, &key);
    drop(initial_writer);
    let store = Arc::new(f.store);
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let cut = Arc::new(Cut(AtomicBool::new(false)));
    let wait = crate::AuthorityWait::new(Duration::from_secs(2));
    let staged = loop {
        match store.stage_telephone_programme(
            &attempt,
            &[crate::TelephoneProgrammePeer {
                origin: &sources[1],
                native_receives: false,
                telephone_receives: true,
                native_audio: [crate::EstablishedRtpFormat::new("audio", "opus").unwrap()].into(),
            }],
            &wait,
            cut.clone(),
        ) {
            Ok(staged) => break staged,
            Err(error) if error.code == "authority-busy" => wait.pause().unwrap(),
            Err(error) => panic!("programme setup failed: {error:?}"),
        }
    };
    assert!(staged.ready_for_cut());
    assert!(
        staged.admit(Some(&sources[1])).is_err(),
        "dormant route emitted before the cut"
    );
    let before = Store::inspect_snapshot(store.path()).unwrap();
    let final_scene = store
        .telephone_programme_final_scene(&attempt, &staged, &wait)
        .unwrap();
    let same_conversation =
        crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap();
    let reader = store
        .try_acquire_authority(&[same_conversation])
        .expect("same conversation Read survives final admission");
    let record =
        crate::AuthorityScope::record(attempt.attempt_binding().0, crate::AuthorityMode::Read)
            .unwrap();
    assert_eq!(
        store.try_acquire_authority(&[record]).unwrap_err().code,
        "authority-busy"
    );
    assert!(final_scene.current() && staged.ready_for_cut());
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), before);
    drop(reader);
    drop(final_scene);
    let actor = store.revalidate(&f.admin).unwrap();
    store.revoke(&actor, &key).unwrap();
    assert!(!staged.ready_for_cut());
    let fresh = crate::AuthorityWait::new(Duration::from_secs(1));
    assert!(store
        .telephone_programme_final_scene(&attempt, &staged, &fresh)
        .is_err());
    assert!(staged.admit(Some(&sources[1])).is_err());
    watcher.shutdown().unwrap();
}
