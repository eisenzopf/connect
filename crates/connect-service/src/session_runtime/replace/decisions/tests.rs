use super::*;
use crate::session_runtime::{
    durable_open::{self, TestStore, TEST_KEYS},
    membership_journal,
    offer_journal::tests::setup_with_reply,
};
use std::sync::atomic::{AtomicUsize, Ordering};

impl Signal {
    /// Keep the lock held until the guard reports contention. A regression
    /// to a blocking lookup fails this check without deadlocking the suite.
    pub(in crate::session_runtime) fn assert_busy_while_held(&self) {
        let valid = self.valid.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let check = std::thread::spawn(move || {
            let _ = tx.send(valid());
        });
        assert_eq!(
            rx.recv_timeout(std::time::Duration::from_secs(5)),
            Ok(false)
        );
        check.join().unwrap();
    }
}

fn decision() -> Evidence {
    Evidence {
        version: 1,
        tenant: "tenant".into(),
        owner: "owner".into(),
        operation: "withdraw".into(),
        target: "replace".into(),
        target_record: "record-1".into(),
        target_k: 1,
        conversation: "conversation".into(),
        session: "session".into(),
        state: OperationState::Preparing,
        requested: true,
        digest: [7; 32],
        at: 1234,
        release: None,
    }
}

#[tokio::test]
async fn private_decision_is_one_insert_after_one_held_check_and_restores_the_same_evidence() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("decisions.sqlite"));
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let seen = Arc::new(AtomicUsize::new(0));
    let saved = accepted_decision(&world, &db).await;
    let fact = saved.fact(TEST_KEYS).unwrap();
    let witness = seen.clone();
    let denied = append(
        &db,
        fact.clone(),
        saved.target.clone(),
        Arc::new(move || {
            witness.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .await;
    assert!(matches!(denied, Err(Storage::Forbidden(_))));
    assert_eq!(seen.load(Ordering::Relaxed), 1);
    let absent = db
        .read(|r| r.session_mutation_absent(1, 1, "withdraw"))
        .await
        .unwrap();
    assert!(absent.value);
    assert_eq!(absent.cost, connect_durable::Cost::default());
    assert!(db
        .read(|r| r.session_original(1, 1, "withdraw"))
        .await
        .unwrap()
        .value
        .is_none());
    let witness = seen.clone();
    let start = std::time::Instant::now();
    let cost = append(
        &db,
        fact,
        saved.target.clone(),
        Arc::new(move || {
            witness.fetch_add(1, Ordering::Relaxed);
            true
        }),
    )
    .await
    .unwrap();
    eprintln!(
        "one private decision, one active Session without physical media, cost {cost:?}, elapsed {:?}",
        start.elapsed()
    );
    assert_eq!(seen.load(Ordering::Relaxed), 2);
    assert_eq!(cost.data_statements(), 1);
    assert!(cost.vm_steps > 0);
    let committed = db
        .read(|r| r.session_mutation_absent(1, 1, "withdraw"))
        .await
        .unwrap();
    assert!(!committed.value);
    assert_eq!(committed.cost, connect_durable::Cost::default());
    Arc::try_unwrap(db).ok().unwrap().close();
    let world = world.reopen();
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let snapshot = membership_journal::Catalog::load(&db)
        .await
        .unwrap()
        .decisions;
    let original = snapshot.0.values().next().unwrap();
    assert_eq!(snapshot.0.len(), 1);
    assert_eq!(**original, saved);
    assert_eq!(original.record().unwrap(), saved.record().unwrap());
    assert_ne!(original.record().unwrap().record_id, saved.target_record);
}

async fn accepted_decision(world: &TestStore, db: &Arc<Durable>) -> Evidence {
    accepted_in_a_call_of(world, db, None).await
}

/// The decision of a person who moves their device. `caller` started the
/// call, or the same person did.
async fn accepted_in_a_call_of(
    world: &TestStore,
    db: &Arc<Durable>,
    caller: Option<&str>,
) -> Evidence {
    use connect_durable::{Accept, AcceptIntent, Command, OperationAuthority, OperationSource};
    use connect_protocol::session_control::{Action, Request};
    let mut saved = decision();
    saved.owner = world.owner.clone();
    saved.conversation = world.conversation.clone();
    let journal = world.conversation_k;
    let mut authority = world.replacement_authority("source");
    assert_eq!(authority.initiator_identity, saved.owner);
    if let Some(caller) = caller {
        authority.initiator_identity = caller.into();
    }
    let source = OperationSource {
        conversation_id: saved.conversation.clone(),
        session_id: saved.session.clone(),
        connection_id: Some("source".into()),
        expected_revision: Some(7),
        authority: Some(OperationAuthority::Replacement(authority)),
    };
    // The production scanner verifies the exact admission against the
    // Session and both current appearances at the movement's position.
    let reply = Request {
        operation_id: "accept".into(),
        conversation_id: saved.conversation.clone(),
        session_id: saved.session.clone(),
        expected_revision: Some(0),
        by_participant: None,
        action: Action::Accept {
            capabilities: serde_json::json!({"audio":["opus"]}),
        },
    };
    setup_with_reply(world, db, Some(reply)).await;
    world.release_view();
    let principal = world.store.identity_durable_keys(&saved.owner).unwrap();
    saved.tenant = principal.tenant_id;
    let (tenant, actor) = principal.keys.unwrap();
    assert_eq!((tenant, actor), (TEST_KEYS.tenant, TEST_KEYS.principal));
    let actor = connect_durable::PrincipalKey::new(connect_durable::TenantKey::new(tenant), actor);
    let key = db
        .write(move |tx| {
            let intent = AcceptIntent {
                owner: actor,
                operation_id: b"replace",
                command: Command::ConnectionReplace,
                digest: &[1; 32],
                session: None,
                terminal_reserve: Some(3),
                expires_at: None,
                journal: Some(journal),
            };
            let Accept::New(handle) = tx.accept_with_source(intent, Some(&source))? else {
                panic!("fresh replacement");
            };
            Ok(handle.op())
        })
        .await
        .unwrap()
        .value;
    saved.target_k = key.get();
    saved.target_record = db.ids().encode(key);
    saved
}

/// The server starts again after somebody who was called moves their device
/// and cancels the move. What they cancel stays their own operation.
#[tokio::test]
async fn the_cancelled_move_of_somebody_who_was_called_is_restored() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("decisions.sqlite"));
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let saved = accepted_in_a_call_of(&world, &db, Some("idn-who-called")).await;
    let ids = db.ids().clone();
    db.read(move |read| {
        let entry = |saved: &Evidence| {
            let fact = saved.fact(TEST_KEYS).unwrap();
            Entry { seq: 1, fact }
        };
        let mut snapshot = Snapshot::default();
        snapshot.restore(&entry(&saved), read, &ids).unwrap();
        assert_eq!(**snapshot.0.values().next().unwrap(), saved);
        // Not the operation of the person who started the call.
        let mut callers = saved.clone();
        callers.owner = "idn-who-called".into();
        let refused = Snapshot::default().restore(&entry(&callers), read, &ids);
        assert!(refused.is_err());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reject_crossed_decision_identity_phase_delivery_and_duplicate() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("decisions.sqlite"));
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let saved = accepted_decision(&world, &db).await;
    let ids = db.ids().clone();
    db.read(move |read| {
        let entry = Entry {
            seq: 1,
            fact: saved.fact(TEST_KEYS).unwrap(),
        };
        let mut initial = Snapshot::default();
        initial.restore(&entry, read, &ids).unwrap();
        assert!(initial.restore(&entry, read, &ids).is_err());
        let cases: &[fn(&mut Fact)] = &[
            |fact| fact.subject_kind += 1,
            |fact| fact.subject_k += 1,
            |fact| fact.actor_k += 1,
            |fact| fact.revision = None,
            |fact| fact.occurred_ms += 1,
            |fact| fact.session_k = Some(1),
            |fact| {
                fact.phase = Phase::Immediate {
                    mutation_id: "crossed".into(),
                    digest: [7; 32],
                }
            },
            |fact| {
                fact.phase = Phase::Immediate {
                    mutation_id: "withdraw".into(),
                    digest: [0; 32],
                }
            },
            |fact| {
                fact.deliveries
                    .push(connect_durable::session_journal::Delivery {
                        recipient_k: 1,
                        membership_epoch: None,
                        projection: 1,
                    })
            },
        ];
        for corrupt in cases {
            let mut bad = entry.clone();
            corrupt(&mut bad.fact);
            assert!(Snapshot::default().restore(&bad, read, &ids).is_err());
        }
        let changes: &[fn(&mut Evidence)] = &[
            |e| e.owner = "other".into(),
            |e| e.tenant = "other".into(),
            |e| e.target = "other".into(),
            |e| e.target_record = "other".into(),
            |e| e.target_k += 1,
            |e| e.session = "other".into(),
            |e| e.conversation = "other".into(),
            |e| e.state = OperationState::Unknown,
            |e| {
                e.state = OperationState::Completed;
                e.requested = false;
            },
        ];
        for corrupt in changes {
            let mut altered = saved.clone();
            corrupt(&mut altered);
            let bad = Entry {
                seq: 1,
                fact: altered.fact(TEST_KEYS)?,
            };
            assert!(Snapshot::default().restore(&bad, read, &ids).is_err());
        }
        Ok(())
    })
    .await
    .unwrap();
}

#[test]
fn a_racing_cancel_cannot_disclose_pending_or_settled_foreign_scope() {
    let saved = decision();
    let key = OperationKey {
        tenant: saved.tenant.clone(),
        owner: saved.owner.clone(),
        operation: saved.operation.clone(),
        keys: TEST_KEYS,
    };
    let mut rival = saved.clone();
    rival.target = "another-target".into();
    rival.target_record = "record-2".into();
    rival.digest = [8; 32];
    let mut index = Index {
        limit: 1,
        ..Default::default()
    };
    // Both requests have already observed absence and authorized their own
    // target. The losing admission sees the winner either side of COMMIT.
    assert!(index.saved(&key).is_none());
    assert!(index.reserve(&key, &saved).unwrap().is_none());
    assert_eq!(index.reserve(&key, &rival).unwrap_err().code, "forbidden");
    assert_eq!(
        index.reserve(&key, &saved).unwrap_err().code,
        "authority-busy"
    );
    assert_eq!(
        index.pending.remove(&key).as_ref(),
        Some(&saved.target_record)
    );
    index.settled.insert(key.clone(), Arc::new(saved.clone()));
    assert_eq!(index.reserve(&key, &rival).unwrap_err().code, "forbidden");
    assert_eq!(
        index.reserve(&key, &saved).unwrap().unwrap(),
        saved.record().unwrap()
    );
    let mut changed = saved.clone();
    changed.digest = [9; 32];
    assert_eq!(index.reserve(&key, &changed).unwrap_err().code, "conflict");
    assert!(index.pending.is_empty());
    assert_eq!(index.settled.len(), 1);
}

#[tokio::test]
async fn busy_cancel_rolls_back_then_retries_once_and_denies_crossed_replay() {
    use crate::session_runtime::{
        replace::{AcceptView, ReplaceStatus},
        replace_submit::{live_record, Named},
        replace_wiring,
    };
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("decisions.sqlite"));
    let db = Arc::new(durable_open::open_for_store(&world.store, true).unwrap());
    let saved = accepted_decision(&world, &db).await;
    let (owner, replacer) = replace_wiring::start_owner(
        crate::RuntimeModel::compiled(),
        world.store.clone(),
        db.clone(),
        replace_wiring::recovered_capacity(Vec::new()).unwrap(),
        Arc::new(membership_journal::Catalog::load(&db).await.unwrap()),
        Default::default(),
        Default::default(),
        Default::default(),
    );
    let caller = Caller {
        tenant: saved.tenant.clone(),
        identity: saved.owner.clone(),
        keys: Some(TEST_KEYS),
        credential: world.key.clone(),
        binding: None,
        may_replace: true,
        may_read_operation: true,
        may_cancel_operation: true,
        may_release: true,
        expires_at: None,
    };
    let claim = PeerOperationClaim {
        action: OperationAction::Cancel {
            operation_id: saved.operation.clone(),
            target_operation_id: saved.target.clone(),
            reason: None,
        },
        conversation_id: Some(saved.conversation.clone()),
        session_id: Some(saved.session.clone()),
        connection_id: None,
    };
    let target = live_record(
        &saved.target,
        &Named {
            conversation_id: claim.conversation_id.clone(),
            session_id: claim.session_id.clone(),
            connection_id: Some("source".into()),
            expected_revision: Some(7),
        },
        &AcceptView {
            record_id: saved.target_record.clone(),
            created_at: saved.at,
            expires_at: None,
            underlying: saved.state,
        },
        &ReplaceStatus::CancelRequested,
    );
    let checks = Arc::new(AtomicUsize::new(0));
    let count = checks.clone();
    let current: Fence = Arc::new(move || {
        count.fetch_add(1, Ordering::Relaxed);
        true
    });
    let stale = Signal::new(|| false, || panic!("a rolled back request cannot signal"));
    let err = replacer
        .decide(&caller, &claim, target.clone(), current.clone(), stale)
        .await
        .unwrap_err();
    assert_eq!(err.code, "authority-busy");
    assert_eq!(checks.load(Ordering::Relaxed), 1);
    assert!(db
        .read(|r| r.session_original(1, 1, "withdraw"))
        .await
        .unwrap()
        .value
        .is_none());
    // No lock was in use and the move took no step: nothing to wait for, so
    // there is no second try.
    let views = AtomicUsize::new(0);
    let gone = || {
        views.fetch_add(1, Ordering::Relaxed);
        let signal = Signal::watching(|| Some(false), || panic!("nothing was decided"));
        Ok((target.clone(), signal))
    };
    let err = replacer
        .decide_current(&caller, &claim, || Ok(current.clone()), gone)
        .await
        .unwrap_err();
    assert_eq!(err.code, "authority-busy");
    assert_eq!(views.load(Ordering::Relaxed), 2);
    assert_eq!(checks.load(Ordering::Relaxed), 2);
    // The target's lock is in use when the writer checks the first view. The
    // same request is tried again on a fresh view, and that one holds.
    let published = Arc::new(AtomicUsize::new(0));
    let views = AtomicUsize::new(0);
    let observe = || {
        let signal = if views.fetch_add(1, Ordering::Relaxed) == 0 {
            Signal::watching(|| None, || panic!("a rolled back request cannot signal"))
        } else {
            let count = published.clone();
            Signal::new(
                || true,
                move || {
                    count.fetch_add(1, Ordering::Relaxed);
                },
            )
        };
        Ok((target.clone(), signal))
    };
    let reply = replacer
        .decide_current(&caller, &claim, || Ok(current.clone()), observe)
        .await
        .unwrap();
    assert_eq!(views.load(Ordering::Relaxed), 2);
    assert_eq!(checks.load(Ordering::Relaxed), 4);
    assert_eq!(published.load(Ordering::Relaxed), 1);
    let record = &saved.target_record;
    assert_eq!(
        replacer.recorded_decision(&caller, &claim, record).unwrap(),
        Some(reply.clone())
    );
    let mut crossed = claim.clone();
    crossed.action = OperationAction::Cancel {
        operation_id: saved.operation.clone(),
        target_operation_id: "another-target".into(),
        reason: None,
    };
    assert_eq!(
        replacer
            .recorded_decision(&caller, &crossed, "another-record")
            .unwrap_err()
            .code,
        "forbidden"
    );
    let mut changed = claim.clone();
    if let OperationAction::Cancel { reason, .. } = &mut changed.action {
        *reason = Some("different".into());
    }
    assert_eq!(
        replacer
            .recorded_decision(&caller, &changed, record)
            .unwrap_err()
            .code,
        "conflict"
    );
    let late = Signal::new(
        || panic!("replaying a decision cannot evaluate a second guard"),
        || panic!("duplicate signal"),
    );
    assert_eq!(
        replacer
            .decide(&caller, &claim, target, current, late)
            .await
            .unwrap(),
        reply
    );
    assert_eq!(checks.load(Ordering::Relaxed), 4);
    assert_eq!(published.load(Ordering::Relaxed), 1);
    assert!(
        owner
            .shutdown_until(tokio::time::Instant::now() + std::time::Duration::from_secs(5))
            .await
    );
}
