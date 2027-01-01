use super::*;
use crate::changed_rows::Changed as _;
use crate::{AuthorityMode, AuthorityScope, AuthorityWait};
use std::time::Duration;

fn owner(f: &Fixture, mode: AuthorityMode) -> AuthorityScope {
    AuthorityScope::identity(&f.ids[0], mode).unwrap()
}
fn conversation(f: &Fixture, mode: AuthorityMode) -> AuthorityScope {
    AuthorityScope::conversation(&f.cid, mode).unwrap()
}
fn blocked<T: Send>(
    f: &Fixture,
    read_scope: AuthorityScope,
    write: impl FnOnce() -> Result<T> + Send,
) -> T {
    let read = f
        .store
        .acquire_authority(
            &[read_scope.clone()],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    std::thread::scope(|threads| {
        let worker = threads.spawn(write);
        let write_scope = if read_scope == owner(f, AuthorityMode::Read) {
            owner(f, AuthorityMode::Write)
        } else {
            conversation(f, AuthorityMode::Write)
        };
        crate::authority_fences::test_wait_for_writer(&f.store, &write_scope);
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(read);
        worker.join().unwrap().unwrap()
    })
}

#[test]
fn operation_admission_leases_effects_cancel_and_reconcile_wait_for_delivery() {
    let f = Fixture::new();
    blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store.admit_transition(&f.keys[0], f.request("one"))
    });
    let (lease, record) = blocked(&f, conversation(&f, AuthorityMode::Read), || {
        f.store.claim_transition(&f.keys[0], "one", 60)
    })
    .unwrap();
    assert_eq!(record.state, OperationState::Preparing);
    blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store.renew_transition_lease(&f.keys[0], &lease, 60)
    });
    blocked(&f, conversation(&f, AuthorityMode::Read), || {
        f.store.prepare_transition_effect(
            &f.keys[0],
            &lease,
            "creation",
            "fixture",
            "creation",
            IdempotencyMode::None,
            None,
        )
    });
    let effect = blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store
            .begin_transition_effect(&f.keys[0], &lease, "creation")
    });
    blocked(&f, conversation(&f, AuthorityMode::Read), || {
        f.store.observe_transition_effect(
            &f.keys[0],
            "one",
            &effect.id,
            "fixture",
            "confirmed",
            effect.submission_generation,
            EffectState::Confirmed,
            Some("remote-creation"),
        )
    });
    blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store
            .advance_transition(&f.keys[0], &lease, OperationState::Ready)
    });
    blocked(&f, conversation(&f, AuthorityMode::Read), || {
        f.store
            .advance_transition(&f.keys[0], &lease, OperationState::Committing)
    });
    blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store.execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel".into(),
                target_operation_id: "one".into(),
                reason: None,
            },
        )
    });
    assert_eq!(f.get("one").state, OperationState::Unknown);
    assert_eq!(
        f.store
            .advance_transition(&f.keys[0], &lease, OperationState::Ready)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let cleanup = blocked(&f, conversation(&f, AuthorityMode::Read), || {
        f.store.claim_transition_cleanup(&f.keys[0], "one", 60)
    })
    .unwrap();
    blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store.prepare_transition_effect(
            &f.keys[0],
            &cleanup,
            "compensation",
            "fixture",
            "compensation",
            IdempotencyMode::StatusQuery,
            Some("creation"),
        )
    });
    let compensation = blocked(&f, conversation(&f, AuthorityMode::Read), || {
        f.store
            .begin_transition_effect(&f.keys[0], &cleanup, "compensation")
    });
    blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store.observe_transition_effect(
            &f.keys[0],
            "one",
            &compensation.id,
            "fixture",
            "compensated",
            compensation.submission_generation,
            EffectState::Confirmed,
            Some("remote-compensation"),
        )
    });
    let evidence = blocked(&f, conversation(&f, AuthorityMode::Read), || {
        f.store.record_transition_evidence(
            &f.keys[0],
            "one",
            "settlement-proof",
            EvidenceSource::ProviderStatus,
            ReconcileOutcome::Cancelled,
            None,
        )
    });
    blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store.execute_operation_action(
            &f.keys[0],
            OperationAction::Reconcile {
                operation_id: "reconcile".into(),
                target_operation_id: "one".into(),
                outcome: ReconcileOutcome::Cancelled,
                evidence_id: evidence,
                release: None,
            },
        )
    });
    assert_eq!(f.get("one").state, OperationState::Cancelled);
    let c = f.store.connection().unwrap();
    assert!(!rows::unsettled(&c, &record.record_id).unwrap());
    assert_eq!(
        c.query_row("SELECT SUM(attempt) FROM operation_effects", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn operation_get_and_admission_replay_fence_lazy_recovery_without_resubmission() {
    for admission_retry in [false, true] {
        let f = Fixture::new();
        let request = f.request("one");
        f.store
            .admit_transition(&f.keys[0], request.clone())
            .unwrap();
        let lease = f.claim("one");
        f.effect(&lease, "effect");
        fixture_write(&f.store, &f.cid)
            .execute(
                "UPDATE operations SET lease_expires_at=0 WHERE operation_id='one'",
                [],
            )
            .changed();
        let result = blocked(&f, conversation(&f, AuthorityMode::Read), || {
            if admission_retry {
                f.store.admit_transition(&f.keys[0], request)
            } else {
                f.store.execute_operation_action(
                    &f.keys[0],
                    OperationAction::Get {
                        operation_id: "one".into(),
                    },
                )
            }
        });
        assert_eq!(result.state, OperationState::Unknown);
        assert_eq!(result.effects[0].state, EffectState::Unknown);
        assert_eq!(result.effects[0].attempt, 1);
        assert_eq!(
            f.store
                .begin_transition_effect(&f.keys[0], &lease, "effect")
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
}

#[test]
fn operation_action_reuses_only_owned_sufficient_proof_and_rechecks_current_authority() {
    let f = Fixture::new();
    f.admit("one");
    let action = OperationAction::Cancel {
        operation_id: "cancel".into(),
        target_operation_id: "one".into(),
        reason: None,
    };
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    for scopes in [
        vec![
            owner(&f, AuthorityMode::Read),
            conversation(&f, AuthorityMode::Read),
        ],
        vec![owner(&f, AuthorityMode::Write)],
    ] {
        let guard = f
            .store
            .acquire_authority(&scopes, &AuthorityWait::new(Duration::from_secs(1)))
            .unwrap();
        assert_eq!(
            f.store
                .execute_operation_action_with_authority(&f.keys[0], action.clone(), &guard)
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
    let other = Fixture::new();
    let scopes = [
        owner(&f, AuthorityMode::Write),
        conversation(&f, AuthorityMode::Write),
    ];
    let foreign = other
        .store
        .acquire_authority(&scopes, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(
        f.store
            .execute_operation_action_with_authority(&f.keys[0], action.clone(), &foreign)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let guard = f
        .store
        .acquire_authority(&scopes, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    let peer = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    std::thread::scope(|threads| {
        let key = &f.keys[0];
        let actor = actor_from_connection(&peer.connection().unwrap(), key).unwrap();
        let writer = threads.spawn(move || peer.revoke(&actor, key));
        crate::authority_fences::test_wait_for_writer(&f.store, &scopes[0]);
        let result = f
            .store
            .execute_operation_action_with_authority(key, action, &guard)
            .unwrap();
        assert_eq!(result.result.unwrap()["state_at_decision"], "cancelled");
        drop(guard);
        writer.join().unwrap().unwrap();
    });
    let after = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Get {
                    operation_id: "one".into()
                }
            )
            .unwrap_err()
            .code,
        "unauthorized"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), after);
}

#[test]
fn cleanup_settlement_fences_both_target_owner_and_repair_receipt_owner() {
    for repair_owner in [false, true] {
        // Only a movement that predates the mounted owner has a worker.
        let (f, request) = prior_consult();
        let record = f.get(&request.operation_id);
        let effect = record.effects[0].clone();
        prior_unknown(&f);
        let identity = &f.ids[usize::from(repair_owner)];
        let read = f
            .store
            .acquire_authority(
                &[AuthorityScope::identity(identity, AuthorityMode::Read).unwrap()],
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .unwrap();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        std::thread::scope(|threads| {
            let worker = threads.spawn(|| {
                f.store.settle_abandoned_transition(
                    &f.keys[1],
                    &record.record_id,
                    "repair",
                    "absence-probe",
                    EvidenceSource::ProviderStatus,
                    &[CleanupSettlement::Absent {
                        effect_id: effect.id,
                        provider: "fixture".into(),
                        submission_generation: effect.submission_generation,
                    }],
                    ReconcileOutcome::Cancelled,
                )
            });
            crate::authority_fences::test_wait_for_writer(
                &f.store,
                &AuthorityScope::identity(identity, AuthorityMode::Write).unwrap(),
            );
            assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
            drop(read);
            let decision = worker.join().unwrap().unwrap();
            assert_eq!(decision.result.unwrap()["state_at_decision"], "cancelled");
        });
        assert_eq!(
            f.get(&request.operation_id).state,
            OperationState::Cancelled
        );
    }
}

// Historical isolated state: claims that the previous installation left in
// many rooms, before the journal is mounted. That is when the server's start
// fences and recovers them (connect-server canonical.rs). No providers run.
fn historical_workers(count: usize) -> (Fixture, Vec<String>) {
    let cids = (0..count)
        .map(|n| format!("bulk-conversation-{n:04}"))
        .collect::<Vec<_>>();
    let f = prior_room(&cids);
    for (n, cid) in cids.iter().enumerate() {
        let sid = format!("bulk-session-{n:04}");
        publish_prior_roster(&f.store, &f.ids, &f.ids, cid, &sid, 1);
    }
    let mut records = vec![];
    for (chunk, cids) in cids.chunks(60).enumerate() {
        let mut scopes = f
            .ids
            .iter()
            .map(|id| AuthorityScope::identity(id, AuthorityMode::Write).unwrap())
            .collect::<Vec<_>>();
        for cid in cids {
            scopes.push(AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap());
        }
        let writer = f.store.try_acquire_authority(&scopes).unwrap();
        let mut c = f.store.connection_with_authority(&writer).unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        for (at, cid) in cids.iter().enumerate() {
            let n = chunk * 60 + at;
            let sid = format!("bulk-session-{n:04}");
            let conn = format!("bulk-connection-{n:04}");
            let parts = f
                .ids
                .iter()
                .map(|id| {
                    crate::audience::member(&tx, id, cid, true)
                        .unwrap()
                        .participant_id
                })
                .collect::<Vec<_>>();
            let request = TransitionRequest {
                payload_extensions: Default::default(),
                operation_id: format!("bulk-operation-{n:04}"),
                conversation_id: cid.clone(),
                session_id: sid.clone(),
                connection_id: None,
                expected_revision: 0,
                expires_at: crate::now() + 300,
                intent: TransitionIntent::Consult {
                    retained_connid: conn.clone(),
                    private_participants: vec![parts[0].clone(), parts[2].clone()],
                    hold_treatment: HoldTreatment::Silence,
                },
            };
            let mut value = serde_json::to_value(&request).unwrap();
            value.as_object_mut().unwrap().remove("operation_id");
            let (hash, intent) = digest(&value).unwrap();
            let record = format!("bulk-record-{n:04}");
            tx.execute("INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,conversation_id,session_id,expected_revision,intent_json,state,created_at,updated_at,expires_at,ledger_version,lease_owner,lease_expires_at,worker_runtime,worker_generation) VALUES(?1,'tnt_default',?2,?3,?4,'session.consult',?5,?6,0,?7,'preparing',?8,?8,?9,1,'historical-worker',?9,'historical-runtime',1)", params![record,f.ids[0],request.operation_id,hash,cid,sid,intent,crate::now(),request.expires_at]).unwrap();
            for (pid, identity) in parts.iter().zip(&f.ids) {
                tx.execute(
                    "INSERT INTO operation_members VALUES(?1,?2,?3,1)",
                    params![record, pid, identity],
                )
                .unwrap();
            }
            for (kind, resource) in [("session", &sid), ("connection", &conn)] {
                tx.execute(
                    "INSERT INTO operation_resources VALUES(?1,'tnt_default',?2,?3,1)",
                    params![record, kind, resource],
                )
                .unwrap();
            }
            records.push(record);
        }
        tx.commit().unwrap();
    }
    (f, records)
}

#[test]
fn bounded_worker_batches_drain_large_valid_state_on_open_and_preserve_unknown_effects() {
    let (mut f, records) = historical_workers(1030);
    {
        let writer = f
            .store
            .try_acquire_authority(&[
                owner(&f, AuthorityMode::Write),
                AuthorityScope::conversation("bulk-conversation-0000", AuthorityMode::Write)
                    .unwrap(),
            ])
            .unwrap();
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation) VALUES('bulk-effect',?1,'fixture','bulk-effect','none','submitting',1,1)", [&records[0]]).unwrap();
    }
    let (ids, guard) = f
        .store
        .transition_batch_authority(super::super::admission::BatchKind::Fence, 1000)
        .unwrap();
    assert_eq!(ids.len(), 63); // 1 shared owner + 63 different Conversations.
    drop(guard);
    let first = blocked(&f, owner(&f, AuthorityMode::Read), || {
        f.store.fence_transition_workers(1000)
    });
    assert_eq!(first, 63);
    let admin = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    f.store = Arc::new(admin);
    let repair = Store::open_for_recovery(f.store.path(), Limits::default()).unwrap();
    assert_eq!(
        repair
            .connection()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM operations WHERE worker_runtime='fenced'",
                [],
                |r| r.get::<_, usize>(0)
            )
            .unwrap(),
        1030
    );
    // Only a handle that owns the installation may record the recovery.
    f.store = Arc::new(repair);
    assert_eq!(
        blocked(&f, owner(&f, AuthorityMode::Read), || f
            .store
            .recover_transition_work(1000)),
        63
    );
    let reopened = Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap();
    let c = reopened.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM operations WHERE state='interrupted'",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        1029
    );
    let unknown = rows::by_record(&c, &records[0]).unwrap();
    assert_eq!(unknown.record.state, OperationState::Unknown);
    assert_eq!(unknown.record.effects[0].state, EffectState::Unknown);
    assert_eq!(unknown.record.effects[0].attempt, 1);
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM operations WHERE lease_owner IS NOT NULL",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM operation_observations WHERE source='worker-fence'",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        1030
    );
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
            r.get::<_, usize>(0)
        })
        .unwrap(),
        0
    );
}

#[test]
fn administration_recovery_skips_live_foreign_workers_and_rechecks_exact_batch_ids() {
    let (f, records) = historical_workers(70);
    let admin = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    {
        let writer = admin
            .try_acquire_authority(&[
                owner(&f, AuthorityMode::Write),
                AuthorityScope::conversation("bulk-conversation-0069", AuthorityMode::Write)
                    .unwrap(),
            ])
            .unwrap();
        admin
            .connection_with_authority(&writer)
            .unwrap()
            .execute(
                "UPDATE operations SET lease_expires_at=0 WHERE record_id=?1",
                [&records[69]],
            )
            .changed();
    }
    // Live foreign workers must not fill the prefix and starve the expired row.
    let kind = super::super::admission::BatchKind::Recover;
    let (ids, guard) = admin.transition_batch_authority(kind, 1000).unwrap();
    assert_eq!(ids, vec![records[69].clone()]);
    {
        // The selected original batch already owns the shared owner Identity
        // and CID69 Writer. Add only CID0 immediately, before SQL, to make a
        // later row eligible without reacquiring that same owner in place.
        let extra_scope =
            AuthorityScope::conversation("bulk-conversation-0000", AuthorityMode::Write).unwrap();
        let extra = admin.try_acquire_authority(&[extra_scope.clone()]).unwrap();
        let mut c = admin.connection_with_authority(&guard).unwrap();
        c.bind_mutation_authority(&admin, &extra, &[extra_scope])
            .unwrap();
        c.execute(
            "UPDATE operations SET lease_expires_at=0 WHERE record_id=?1",
            [&records[0]],
        )
        .changed();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let selected = admin
            .transition_batch_rows(&tx, kind, &ids, &guard)
            .unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].id, records[69]);
        // Only a handle that owns the installation may record the recovery.
        let refused = super::super::workers::recover_one(
            &tx,
            &rows::by_record(&tx, &selected[0].id).unwrap(),
            &admin.transition_runtime,
            &admin,
            &guard,
        );
        assert_eq!(refused.unwrap_err().code, "authority-unavailable");
        drop(tx);
    }
    drop(guard);
    assert_eq!(
        admin.recover_transition_work(1000).unwrap_err().code,
        "authority-unavailable"
    );
    let waiting = |left: usize| {
        let c = f.store.connection().unwrap();
        let workers = c.query_row(
            "SELECT COUNT(*) FROM operations WHERE worker_runtime='historical-runtime'",
            [],
            |r| r.get::<_, usize>(0),
        );
        assert_eq!(workers.unwrap(), left);
    };
    waiting(70);
    // The owner knows that every foreign worker is gone.
    while f.store.recover_transition_work(1000).unwrap() > 0 {}
    waiting(0);
}

#[test]
fn purge_batches_skip_unsettled_old_rows_and_wait_for_current_delivery() {
    let (f, records) = historical_workers(70);
    let cids = {
        let c = f.store.connection().unwrap();
        let mut query = c
            .prepare("SELECT id FROM conversations WHERE id LIKE 'bulk-%' ORDER BY id")
            .unwrap();
        let rows = query
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows
    };
    for cids in cids.chunks(60) {
        let mut scopes = f
            .ids
            .iter()
            .map(|id| AuthorityScope::identity(id, AuthorityMode::Write).unwrap())
            .collect::<Vec<_>>();
        scopes.extend(
            cids.iter()
                .map(|cid| AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap()),
        );
        let writer = f.store.try_acquire_authority(&scopes).unwrap();
        let mut c = f.store.connection_with_authority(&writer).unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        for cid in cids {
            tx.execute("UPDATE operations SET state='failed',revision=revision+1,updated_at=0 WHERE ledger_version=1 AND conversation_id=?1",[cid]).changed();
            tx.execute("UPDATE conversations SET closed=1 WHERE id=?1", [cid])
                .changed();
            // Preserve the original separate step: conversation_close_time
            // fires on the closed transition and sets the current timestamp.
            tx.execute("UPDATE conversations SET closed_at=0 WHERE id=?1", [cid])
                .changed();
            if cid == "bulk-conversation-0000" {
                tx.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation) VALUES('unsettled',?1,'fixture','unsettled','none','confirmed',1,1)", [&records[0]]).unwrap();
            }
        }
        tx.commit().unwrap();
    }
    // Runtime retention must clear terminal payloads without acquiring the
    // broad owner Writer used by the persistent administrative maintenance.
    let identity_read = owner(&f, AuthorityMode::Read);
    let held = f.store.try_acquire_authority(&[identity_read]).unwrap();
    let cutoff = crate::now() - 3600;
    let mut cursor = crate::RuntimeHistoryCursor::default();
    assert!(f.store.sweep_runtime_history(&mut cursor).is_err());
    // The first page contains the protected operation. The next tick
    // advances to the next candidate and clears its terminal payload.
    f.store
        .sweep_runtime_history_at(&mut cursor, cutoff, 1)
        .unwrap();
    f.store
        .sweep_runtime_history_at(&mut cursor, cutoff, 1)
        .unwrap();
    drop(held);
    assert_eq!(
        blocked(&f, owner(&f, AuthorityMode::Read), || f
            .store
            .purge_transition_results(1000)),
        63
    );
    assert_eq!(f.store.purge_transition_results(1000).unwrap(), 5);
    assert_eq!(f.store.purge_transition_results(1000).unwrap(), 0);
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM operations WHERE tombstoned=1",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        69
    );
    let row = rows::by_record(&c, &records[0]).unwrap();
    assert!(!row.tombstoned);
    assert!(rows::unsettled(&c, &records[0]).unwrap());
    assert!(row.intent.is_some());
}

#[test]
fn changed_decision_target_conflicts_without_borrowing_another_conversation_fence() {
    let (f, _) = historical_workers(2);
    // The prior installation recorded this decision before any owner existed.
    crate::authority_facts::retired_history::import(|| f.cancel("decision", "bulk-operation-0000"));
    let guard = f
        .store
        .acquire_authority(
            &[
                owner(&f, AuthorityMode::Write),
                AuthorityScope::conversation("bulk-conversation-0001", AuthorityMode::Write)
                    .unwrap(),
            ],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .execute_operation_action_with_authority(
                &f.keys[0],
                OperationAction::Cancel {
                    operation_id: "decision".into(),
                    target_operation_id: "bulk-operation-0001".into(),
                    reason: None,
                },
                &guard
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

#[test]
fn model_quarantine_does_not_starve_later_work_in_a_one_item_recovery_batch() {
    let (f, _) = historical_workers(1);
    let supported = rows::by_record(&f.store.connection().unwrap(), "bulk-record-0000")
        .unwrap()
        .record;
    let cid = supported.conversation_id.clone().unwrap();
    {
        let db = fixture_write(&f.store, &cid);
        db.execute(
            "UPDATE operations SET lease_expires_at=?2 WHERE record_id=?1 AND lease_owner=?3",
            params![supported.record_id, crate::now() - 1, "historical-worker"],
        )
        .changed();
        // Seed a historical, earlier, expired Rust original on the same Session.
        // Its provenance predates model pins. Only recovery queue selection is under test.
        let mut request = f.request("older-unsupported-operation");
        request.conversation_id = cid.clone();
        request.session_id = supported.session_id.clone().unwrap();
        request.expires_at = crate::now() - 1;
        request.intent = TransitionIntent::Handoff {
            source_participant: f.parts[0].clone(),
            target_participant: f.parts[2].clone(),
            retained_connid: "conn-bob".into(),
            candidate_connid: None,
            outgoing: OutgoingDisposition::Observe,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        };
        let mut intent = serde_json::to_value(&request).unwrap();
        intent.as_object_mut().unwrap().remove("operation_id");
        let (hash, data) = digest(&intent).unwrap();
        db.execute("INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,
            conversation_id,session_id,intent_json,state,created_at,updated_at,expires_at,ledger_version)
            SELECT 'older-unsupported',tenant_id,owner_id,?2,?3,'session.handoff',conversation_id,
            session_id,?4,'accepted',created_at-300,updated_at-300,?5,1 FROM operations WHERE record_id=?1",
            params![supported.record_id,request.operation_id,hash,data,request.expires_at]).unwrap();
        let (hash, data) = digest(&serde_json::json!({"incarnation":"prior-incarnation"})).unwrap();
        db.execute(
            "INSERT INTO operation_observations VALUES('prior-admission','older-unsupported',
            'native-session-owner-admission','older-unsupported',?1,?2,?3,?4)",
            params![hash, f.ids[0], data, crate::now() - 300],
        )
        .unwrap();
    }
    let (ids, guard) = f
        .store
        .transition_batch_authority(super::super::admission::BatchKind::Recover, 1)
        .unwrap();
    assert_eq!(ids, [supported.record_id]);
    drop(guard);
    assert_eq!(f.store.recover_transition_work(1).unwrap(), 1);
    assert_eq!(
        f.get("bulk-operation-0000").state,
        OperationState::Interrupted
    );
    assert_eq!(f.store.recover_transition_work(1).unwrap(), 0);
    let state: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT state FROM operations WHERE record_id='older-unsupported'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "accepted");
}

#[test]
fn mounted_historical_movements_are_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    assert!(!store.has_session_journal());
    let commands = [
        "session.consult",
        "session.consult.return",
        "session.handoff",
    ];
    {
        let c = store.connection().unwrap();
        for command in commands {
            workers::require_standalone_movement(&c, command).unwrap();
        }
    }
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    assert!(store.has_session_journal());
    let c = store.connection().unwrap();
    let before = c.total_changes();
    for command in commands {
        let error = workers::require_standalone_movement(&c, command).unwrap_err();
        assert_eq!(error.code, "reconciliation-required");
    }
    // Only the historical movement fallback is closed. The other command
    // families retain their own admission and settlement checks.
    workers::require_standalone_movement(&c, "connection.offer").unwrap();
    assert_eq!(c.total_changes(), before);
}

// A historical worker already owns its resources when the Session writer
// takes over. Publish a real room roster and import the prior receipt under
// coordinated fixture authority. No retired Session API or provider IO.
pub(super) fn publish_prior_roster(
    store: &Store,
    ids: &[String],
    present: &[String],
    cid: &str,
    sid: &str,
    revision: u64,
) {
    let c = store.connection().unwrap();
    let (conversation_k, tenant, conversation_revision) = c
        .query_row(
            "SELECT conversation_k,tenant_id,revision FROM conversations WHERE id=?1",
            [cid],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    let members = present
        .iter()
        .map(|id| crate::RuntimeRosterMember {
            invitation: None,
            member: crate::audience::member(&c, id, cid, true).unwrap(),
            state: "present".into(),
            role: "participant".into(),
            accepted: None,
        })
        .collect::<Vec<_>>();
    drop(c);
    store
        .publish_runtime_roster(crate::RuntimeRoster {
            closed: false,
            codec_policy: None,
            record_retention: None,
            terminal_reason_code: None,
            record_connections: Vec::new(),
            counterpart_identity: ids[1].clone(),
            session: connect_protocol::session_control::SessionView {
                id: sid.into(),
                conversation_id: cid.into(),
                state: "accepted".into(),
                media: vec!["audio".into()],
                intent: None,
                capabilities_offer: None,
                codec_preferences: vec![],
                is_main: false,
                revision,
                topology_revision: 1,
                created_at: crate::now(),
                updated_at: crate::now(),
                ended_reason: None,
            },
            reconnect_deadline: None,
            initiator_identity: ids[0].clone(),
            conversation_k,
            conversation_revision,
            tenant,
            members,
        })
        .unwrap();
}
/// Complete rooms of the same three people, before any journal is mounted.
fn import_prior_rooms(store: &Store, ids: &[String], rooms: &[String]) {
    for rooms in rooms.chunks(60) {
        let mut scopes = vec![];
        for cid in rooms {
            scopes.push(AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap());
        }
        for id in ids {
            scopes.push(AuthorityScope::identity(id, AuthorityMode::Write).unwrap());
        }
        let proof = store.try_acquire_authority(&scopes).unwrap();
        let mut c = store.connection_with_authority(&proof).unwrap();
        let tx = c.transaction().unwrap();
        for cid in rooms {
            tx.execute(
                "INSERT INTO main.conversations(id,tenant_id,creator_identity,opened_at)
                 VALUES(?1,'tnt_default',?2,?3)",
                params![cid, ids[0], crate::now()],
            )
            .changed();
            for (n, id) in ids.iter().enumerate() {
                let role = if n == 0 { "owner" } else { "participant" };
                tx.execute(
                    "INSERT INTO main.participants(conversation_id,identity_id,tenant_id,kind,role,membership_epoch)
                     SELECT ?1,id,tenant_id,kind,?3,1 FROM main.identities WHERE id=?2",
                    params![cid, id, role],
                )
                .changed();
            }
        }
        tx.commit().unwrap();
    }
}

pub(super) fn prior_consult() -> (Fixture, TransitionRequest) {
    prior_operation(prior_room(&[]), true)
}

/// The same movement with one provider observation in its public history.
pub(super) fn prior_consult_with_history() -> (Fixture, TransitionRequest) {
    let (f, request) = prior_consult();
    crate::authority_facts::retired_history::import(|| {
        f.store.record_transition_evidence(
            &f.keys[0],
            &request.operation_id,
            "prior-history",
            EvidenceSource::ProviderStatus,
            ReconcileOutcome::Cancelled,
            None,
        )
    })
    .unwrap();
    (f, request)
}

/// The installation that such a movement predates. `more` rooms are imported
/// beside the one of the fixture.
fn prior_room(more: &[String]) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Arc::new(Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap());
    let ids = ["caller", "retained", "callee"]
        .into_iter()
        .map(|name| store.create_identity(name).unwrap().id)
        .collect::<Vec<_>>();
    let keys = ids
        .iter()
        .map(|id| {
            store
                .issue(id, Scope::operator(), crate::now() + 3600)
                .unwrap()
                .id
        })
        .collect::<Vec<_>>();
    // Import the complete three-party room before mounting the journal.
    // A live Create would already have mounted the movement owner and
    // would not supply the historical worker's physical parent records.
    assert!(!store.has_session_journal());
    let cid = "historical-room".to_owned();
    import_prior_rooms(&store, &ids, std::slice::from_ref(&cid));
    import_prior_rooms(&store, &ids, more);
    let sid = "prior-session".to_owned();
    store.load_runtime_memberships().unwrap();
    publish_prior_roster(&store, &ids, &ids, &cid, &sid, 1);
    let parts = {
        let c = store.connection().unwrap();
        ids.iter()
            .map(|id| {
                crate::audience::member(&c, id, &cid, true)
                    .unwrap()
                    .participant_id
            })
            .collect()
    };
    Fixture {
        offers: vec![],
        _session_host: None,
        dir,
        store,
        ids,
        keys,
        parts,
        cid,
        sid,
        rev: 1,
    }
}

/// Without a worker the movement is only admitted.
fn prior_operation(f: Fixture, worker: bool) -> (Fixture, TransitionRequest) {
    let mut request = f.request("prior-consult");
    request.expected_revision = 1;
    request.normalize().unwrap();
    let mut value = serde_json::to_value(&request).unwrap();
    value.as_object_mut().unwrap().remove("operation_id");
    let (hash, intent) = digest(&value).unwrap();
    let mut c = fixture_write(&f.store, &f.cid);
    let tx = c.transaction().unwrap();
    tx.execute(
        "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,
            conversation_id,session_id,expected_revision,intent_json,state,revision,created_at,
            updated_at,expires_at,ledger_version,lease_owner,lease_expires_at,worker_runtime,worker_generation)
         VALUES('prior-record','tnt_default',?1,?2,?3,'session.consult',?4,?5,1,?6,?10,
            ?11,?7,?7,?8,1,?12,?13,?9,?11/3)",
        params![f.ids[0],request.operation_id,hash,f.cid,f.sid,intent,crate::now(),
            request.expires_at,worker.then_some(&f.store.transition_runtime),
            if worker {"preparing"} else {"accepted"},if worker {3} else {1},
            worker.then_some("prior-worker"),worker.then_some(request.expires_at)],
    ).unwrap();
    for (pid, identity) in f.parts.iter().zip(&f.ids) {
        tx.execute(
            "INSERT INTO operation_members VALUES('prior-record',?1,?2,1)",
            params![pid, identity],
        )
        .unwrap();
    }
    for (kind, resource) in [("session", f.sid.as_str()), ("connection", "conn-bob")] {
        tx.execute(
            "INSERT INTO operation_resources VALUES('prior-record','tnt_default',?1,?2,1)",
            params![kind, resource],
        )
        .unwrap();
    }
    if worker {
        tx.execute(
        "INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,
            state,attempt,submission_generation)
         VALUES('private-channel','prior-record','fixture','private-channel','none','submitting',1,1)",
        [],
    ).unwrap();
    }
    tx.commit().unwrap();
    drop(c);
    (f, request)
}

/// A movement that the prior installation admitted and no worker took yet.
pub(super) fn prior_admission() -> (Fixture, TransitionRequest) {
    let (f, request) = prior_operation(prior_room(&[]), false);
    let db = fixture_write(&f.store, &f.cid);
    for sql in [
        "INSERT INTO main.devices(id,identity_id,tenant_id,kind,platform) VALUES('prior-device',?1,'tnt_default','desktop','prior')",
        "INSERT INTO main.endpoints(id,identity_id,tenant_id,device_id,transport,address,
            capabilities_json,verification_state,verification_evidence,verified_at)
         VALUES('ep-1',?1,'tnt_default','prior-device','quic','prior','{}','verified','prior',1)",
    ] {
        db.execute(sql, [&f.ids[1]]).changed();
    }
    db.execute(
        "INSERT INTO main.connections(id,session_id,participant_id,membership_epoch,identity_id,
            tenant_id,endpoint_id,generation,state,observed_runtime_id,observed_at,readiness_json)
         VALUES('conn-bob',?1,?2,1,?3,'tnt_default','ep-1',1,'active',?4,?5,
            '{\"ingress\":true,\"egress\":true}')",
        params![
            f.sid,
            f.parts[1],
            f.ids[1],
            f.store.runtime_epoch(),
            crate::now()
        ],
    )
    .changed();
    drop(db);
    (f, request)
}

/// The owner's revocation as the prior installation stored it. Provisioning
/// itself now needs the mounted owner, which such a movement predates.
pub(super) fn revoke_prior_owner(f: &Fixture) {
    let owner = AuthorityScope::identity(&f.ids[0], AuthorityMode::Write).unwrap();
    let proof = f
        .store
        .acquire_authority(&[owner], &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    let c = f.store.connection_with_authority(&proof).unwrap();
    assert_eq!(
        c.execute(
            "UPDATE main.identities SET revoked=1,revision=revision+1 WHERE id=?1 AND revoked=0",
            [&f.ids[0]],
        )
        .unwrap(),
        1
    );
    drop(c);
    drop(proof);
    // The Session owner answers with a roster that no longer names them.
    publish_prior_roster(&f.store, &f.ids, &f.ids[1..], &f.cid, &f.sid, 2);
}

/// The outcome that prior worker recorded before it stopped: the same row
/// change and released claim as `advance_transition` to unknown.
pub(super) fn prior_unknown(f: &Fixture) {
    let mut c = fixture_write(&f.store, &f.cid);
    let tx = c.transaction().unwrap();
    let row = rows::by_record(&tx, "prior-record").unwrap();
    rows::change(&tx, &row, OperationState::Unknown, None, &f.store).unwrap();
    workers::invalidate(&tx, "prior-record").unwrap();
    tx.commit().unwrap();
}
#[test]
fn mounted_expired_consult_preserves_attributed_history_without_restarting_the_worker() {
    let (f, request) = prior_consult();
    let key = &f.keys[0];
    let operation = request.operation_id.as_str();
    let original = f.get(operation);
    let effect = &original.effects[0];
    let evidence = |event: &str| {
        f.store.record_transition_evidence(
            key,
            operation,
            event,
            EvidenceSource::ProviderStatus,
            ReconcileOutcome::Cancelled,
            None,
        )
    };
    // The prior installation recorded this probe before any owner existed.
    let saved =
        crate::authority_facts::retired_history::import(|| evidence("prior-probe")).unwrap();
    let preparing = f.get(operation);
    assert_eq!(preparing.state, OperationState::Preparing);
    assert_eq!(preparing.effects[0].state, EffectState::Submitting);
    fixture_write(&f.store, &f.cid)
        .execute(
            "UPDATE operations SET lease_expires_at=0 WHERE record_id=?1 AND lease_owner=?2",
            params![original.record_id, "prior-worker"],
        )
        .changed();
    let ids = f.ids.iter().map(String::as_str).collect::<Vec<_>>();
    assert!(!f.store.has_session_journal());
    let _writer = crate::artifacts::bind_test_writer(&f.store, &ids);
    assert!(f.store.has_session_journal());
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let reader = f
        .store
        .acquire_authority(
            &[
                owner(&f, AuthorityMode::Read),
                conversation(&f, AuthorityMode::Read),
            ],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let status = f
        .store
        .execute_operation_action_with_authority(
            key,
            OperationAction::Get {
                operation_id: operation.into(),
            },
            &reader,
        )
        .unwrap();
    drop(reader);
    assert_eq!(status.record_id, original.record_id);
    assert_eq!(status.revision, preparing.revision);
    assert_eq!(status.effects, preparing.effects);
    assert_eq!(status.state, OperationState::Unknown);
    assert_eq!(
        status.problem.as_ref().unwrap()["code"],
        "reconciliation-required"
    );
    assert_eq!(
        f.store.admit_transition(key, request.clone()).unwrap(),
        status
    );
    assert_eq!(f.store.recover_transition_work(1).unwrap(), 0);
    assert_eq!(f.store.fence_transition_workers(1).unwrap(), 0);
    assert_eq!(evidence("prior-probe").unwrap(), saved);
    assert_eq!(
        evidence("new-probe").unwrap_err().code,
        "reconciliation-required"
    );
    assert_eq!(
        f.store
            .observe_transition_effect(
                key,
                operation,
                &effect.id,
                "fixture",
                "late-provider-event",
                effect.submission_generation,
                EffectState::Confirmed,
                Some("remote"),
            )
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    assert_eq!(
        f.store
            .settle_abandoned_transition(
                key,
                &original.record_id,
                "new-repair",
                "repair-probe",
                EvidenceSource::ProviderStatus,
                &[CleanupSettlement::Absent {
                    effect_id: effect.id.clone(),
                    provider: "fixture".into(),
                    submission_generation: effect.submission_generation,
                }],
                ReconcileOutcome::Cancelled,
            )
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    assert_eq!(f.get(operation), status);
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let c = f.store.connection().unwrap();
    let recorded = rows::by_record(&c, &original.record_id).unwrap();
    assert_eq!(recorded.record, preparing);
    assert_eq!(recorded.lease_until, Some(0));
}
