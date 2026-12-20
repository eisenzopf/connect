//! Meter the actual shared ledger and its typed quota callbacks. These
//! rows exercise counts only. Physical media evidence belongs to service.
use super::*;
use d::statement_probe::count_here;

fn held(store: &Store) -> u64 {
    crate::session_control::ending::budget::pending(&store.connection().unwrap()).0
}

async fn admit(store: &Store, db: &d::Durable, id: &str, cid: &str) -> d::Result<d::Accepted> {
    let tenant = store.identity_durable_keys(id).unwrap().tenant_id;
    let issuer = id.to_owned();
    let owner = db
        .write(move |tx| {
            let t = tx.reads().tenant_by_id(&tenant)?.unwrap();
            Ok(tx.reads().principal_by_id(t, &issuer)?.unwrap())
        })
        .await
        .unwrap()
        .value;
    let scope = d::OperationSource {
        conversation_id: cid.to_owned(),
        session_id: "runtime-session".into(),
        connection_id: Some("runtime-connection".into()),
        expected_revision: Some(1),
        authority: Some(d::OperationAuthority::Offer(d::OfferAuthority {
            actor_participant_id: "peer".into(),
            actor_epoch: 1,
            initiator_identity: id.to_owned(),
        })),
    };
    let journal = store.conversation_key(cid).unwrap();
    let row = entry("rt-admit", id, cid);
    Ok(db
        .write(move |tx| {
            let input = d::AcceptIntent {
                owner,
                operation_id: b"controlled-offer",
                command: d::Command::ConnectionOffer,
                digest: &[9; 32],
                session: None,
                terminal_reserve: Some(3),
                expires_at: Some(i64::MAX),
                journal,
            };
            let d::Accept::New(handle) = tx.accept_with_source(input, Some(&scope))? else {
                panic!("new offer")
            };
            tx.append_transition_journal(&[row])?;
            Ok(handle)
        })
        .await?
        .value)
}

#[tokio::test]
async fn acceptance_also_reserves_retirement_and_cancellation_releases_both_promises() {
    for available in [5, 6] {
        let (_dir, mut store, id, _, cid) = fixture();
        let before = count(&store);
        store.limits.journal_events = before + available;
        store = store.reopened_for_test();
        let db = writer(&store);
        let accepted = admit(&store, &db, &id, &cid).await;
        if available == 5 {
            assert!(matches!(accepted, Err(d::Error::Busy)));
            assert_eq!(held(&store), 0);
            assert_eq!(db.counters().live_operations, 0);
            assert_eq!(count(&store), before);
            continue;
        }
        let handle = accepted.unwrap();
        assert_eq!(held(&store), 5);
        let rows = ["rt-cancel", "rt-left-1", "rt-left-2"].map(|tag| entry(tag, &id, &cid));
        db.write(move |tx| {
            tx.finish(handle, d::Outcome::Cancelled(None))?;
            tx.append_transition_journal(&rows)
        })
        .await
        .unwrap();
        assert_eq!(held(&store), 0);
        assert_eq!(count(&store), before + 4);
        assert!(fits_one(&store));
    }
}

#[tokio::test]
async fn a_finished_offer_keeps_only_its_exact_lifetime_until_retirement_commits() {
    for unknown in [false, true] {
        let (_dir, mut store, id, _, cid) = fixture();
        let before = count(&store);
        store.limits.journal_events = before + 7;
        store = store.reopened_for_test();
        let db = writer(&store);
        let handle = admit(&store, &db, &id, &cid).await.unwrap();
        assert_eq!(held(&store), 5);
        let extra = entry("rt-ordinary", &id, &cid);
        db.write(move |tx| {
            let (result, cost) = count_here(|| tx.append_transition_journal(&[extra]));
            result?;
            assert_eq!(cost.statements, 1, "one append while an offer is open");
            Ok(())
        })
        .await
        .unwrap();
        assert!(!fits_one(&store));
        let finish = ["rt-done", "rt-ready-1", "rt-ready-2"].map(|tag| entry(tag, &id, &cid));
        let original = db
            .write(move |tx| {
                let row = if unknown {
                    let (begun, _) = tx.begin_effect_kept(
                        &handle,
                        d::EffectIntent {
                            provider: d::Provider::DeviceSignal,
                            provider_ref: None,
                        },
                    )?;
                    tx.close_operation(
                        begun.op(),
                        d::OperationState::Committing,
                        begun.revision(),
                        d::Close::Unknown,
                    )?
                } else {
                    tx.finish(handle, d::Outcome::Succeeded(None))?
                };
                let rows = if unknown { &finish[..1] } else { &finish[..] };
                let (result, cost) = count_here(|| tx.append_transition_journal(rows));
                result?;
                assert_eq!(cost.statements, 1, "a held finish never rescans");
                Ok(row)
            })
            .await
            .unwrap()
            .value;
        assert_eq!(held(&store), 2);
        let mut foreign = original.clone();
        foreign.revision += 1;
        let bad = db.write(move |tx| tx.retiring_offer(&foreign, 2)).await;
        assert!(matches!(bad, Err(d::Error::Conflict(_))));
        let missing = original.clone();
        let bad = db.write(move |tx| tx.retiring_offer(&missing, 2)).await;
        assert!(matches!(bad, Err(d::Error::Conflict(_))));
        let rows = ["rt-release-1", "rt-release-2"].map(|tag| entry(tag, &id, &cid));
        let incomplete = original.clone();
        let short = rows[0].clone();
        let bad = db
            .write(move |tx| {
                tx.retiring_offer(&incomplete, 2)?;
                let _ = tx.append_transition_journal(&[short]);
                Ok(())
            })
            .await;
        assert!(matches!(bad, Err(d::Error::Conflict(_))));
        for rollback in [true, false] {
            assert_eq!(held(&store), 2);
            let row = original.clone();
            let rows = rows.clone();
            let result = db
                .write(move |tx| {
                    let (outcome, cost) = count_here(|| {
                        tx.retiring_offer(&row, rows.len())?;
                        tx.append_transition_journal(&rows)
                    });
                    outcome?;
                    assert_eq!(cost.statements, 1, "a held release never rescans");
                    if rollback {
                        return Err(d::Error::Invalid("rollback retirement"));
                    }
                    Ok(())
                })
                .await;
            if rollback {
                assert!(matches!(result, Err(d::Error::Invalid(_))));
            } else {
                result.unwrap();
            }
        }
        assert_eq!(held(&store), 0);
        assert_eq!(count(&store), before + if unknown { 5 } else { 7 });
        let retry = db.write(move |tx| tx.retiring_offer(&original, 2)).await;
        assert!(matches!(retry, Err(d::Error::Conflict(_))));
    }
}

fn close_unknown(tx: &mut d::Tx<'_>, handle: &d::Accepted) -> d::Result<d::OperationRecord> {
    let (started, effect) = tx.begin_effect_kept(
        handle,
        d::EffectIntent {
            provider: d::Provider::DeviceSignal,
            provider_ref: None,
        },
    )?;
    let row = tx.close_operation(
        started.op(),
        d::OperationState::Committing,
        started.revision(),
        d::Close::Unknown,
    )?;
    tx.lose_effect_outcome(effect)?;
    Ok(row)
}

#[tokio::test]
async fn unknown_offer_and_reconciliation_cannot_spend_the_same_finish_twice() {
    let (_dir, mut store, id, _, cid) = fixture();
    let before = count(&store);
    store.limits.journal_events = before + 6;
    store = store.reopened_for_test();
    let db = writer(&store);
    let handle = std::sync::Arc::new(admit(&store, &db, &id, &cid).await.unwrap());
    let first = ["rt-original", "rt-left-1", "rt-left-2"].map(|tag| entry(tag, &id, &cid));
    let extra = ["rt-late", "rt-late-1", "rt-late-2"].map(|tag| entry(tag, &id, &cid));
    let attempt = handle.clone();
    let result = db
        .write(move |tx| {
            let unknown = close_unknown(tx, &attempt)?;
            tx.append_transition_journal(&first)?;
            tx.reconcile_operation(unknown.op, unknown.revision, d::Outcome::Cancelled(None))?;
            // Swallowing the refusal must still poison this entire savepoint.
            let _ = tx.append_transition_journal(&extra);
            Ok(())
        })
        .await;
    assert!(matches!(result, Err(d::Error::Busy)));
    assert_eq!(count(&store), before + 1);
    assert_eq!(held(&store), 5);
    let retry = entry("rt-unknown", &id, &cid);
    db.write(move |tx| {
        close_unknown(tx, &handle)?;
        tx.append_transition_journal(&[retry])
    })
    .await
    .unwrap();
    assert_eq!(held(&store), 2);
    assert_eq!(count(&store), before + 2);
}

#[tokio::test]
async fn settlement_of_an_unknown_offer_releases_or_rebinds_its_retirement() {
    for succeeded in [false, true] {
        let (_dir, mut store, id, _, cid) = fixture();
        let before = count(&store);
        store.limits.journal_events = before + 7;
        store = store.reopened_for_test();
        let db = writer(&store);
        let handle = admit(&store, &db, &id, &cid).await.unwrap();
        let first = entry("rt-original", &id, &cid);
        let next = entry("rt-resolved", &id, &cid);
        let (old, current) = db
            .write(move |tx| {
                let old = close_unknown(tx, &handle)?;
                tx.append_transition_journal(&[first])?;
                let outcome = if succeeded {
                    d::Outcome::Succeeded(None)
                } else {
                    d::Outcome::Cancelled(None)
                };
                let current = tx.reconcile_operation(old.op, old.revision, outcome)?;
                tx.append_transition_journal(&[next])?;
                Ok((old, current))
            })
            .await
            .unwrap()
            .value;
        assert_eq!(held(&store), if succeeded { 2 } else { 0 });
        assert!(matches!(
            db.write(move |tx| tx.retiring_offer(&old, 2)).await,
            Err(d::Error::Conflict(_))
        ));
        let rows = ["rt-release-1", "rt-release-2"].map(|tag| entry(tag, &id, &cid));
        let retired = db
            .write(move |tx| {
                tx.retiring_offer(&current, rows.len())?;
                tx.append_transition_journal(&rows)
            })
            .await;
        if succeeded {
            retired.unwrap();
        } else {
            assert!(matches!(retired, Err(d::Error::Conflict(_))));
        }
        assert_eq!(held(&store), 0);
        assert_eq!(count(&store), before + if succeeded { 5 } else { 3 });
    }
}

#[tokio::test]
async fn task_cancellation_and_offer_cleanup_keep_their_own_last_slots() {
    use connect_protocol::tasks::{
        TaskCommand, TaskDefinition, TaskOutcome, TaskPermission, TaskRequest, TaskScope, TaskState,
    };
    for free in [7, 8] {
        let (_dir, mut store, owner, key, cid) = fixture();
        let start = count(&store);
        // A task takes one event and promises a terminal event. The offer
        // needs one immediate event plus five finish and retirement slots.
        store.limits.journal_events = start + free;
        store = store.reopened_for_test();
        let db = writer(&store);
        let request = TaskRequest::new(TaskCommand::Create {
            request_id: "mixed-admission".into(),
            definition: TaskDefinition {
                conversation_id: cid.clone(),
                scope: TaskScope {
                    sms_enrollments: Vec::new(),
                    operations: vec![TaskPermission::Send],
                    recipients: vec![owner.clone()],
                },
                expires_at: crate::now() + 600,
                initiating_event_id: None,
            },
        });
        let TaskOutcome::Record(task) = store.execute_task(&key, &request).unwrap() else {
            panic!("expected admitted task")
        };
        assert_eq!(count(&store), start + 1);
        let result = admit(&store, &db, &owner, &cid).await;
        if free == 7 {
            assert!(matches!(result, Err(d::Error::Busy)));
            assert_eq!(held(&store), 0);
            assert_eq!(count(&store), start + 1);
            assert_eq!(db.counters().live_operations, 0);
            continue;
        }
        let handle = result.unwrap();
        assert_eq!(held(&store), 5);
        assert!(!fits_one(&store));
        let cancel = TaskRequest::new(TaskCommand::Cancel {
            task_id: task.id.clone(),
            request_id: "mixed-cancel".into(),
            reason: Some("Done".into()),
        });
        let stopped = store.execute_task(&key, &cancel).unwrap();
        assert!(matches!(&stopped, TaskOutcome::Record(t) if t.state == TaskState::Cancelled));
        assert_eq!(store.execute_task(&key, &cancel).unwrap(), stopped);
        assert_eq!(count(&store), start + 3);
        assert_eq!(held(&store), 5);
        assert!(!fits_one(&store));
        let rows = ["rt-cancel", "rt-left-1", "rt-left-2"].map(|tag| entry(tag, &owner, &cid));
        db.write(move |tx| {
            tx.finish(handle, d::Outcome::Cancelled(None))?;
            tx.append_transition_journal(&rows)
        })
        .await
        .unwrap();
        assert_eq!(held(&store), 0);
        assert_eq!(count(&store), start + 6);
        assert!(fits_one(&store));
    }
}
