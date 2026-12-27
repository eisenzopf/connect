//! The operation writer selects a dense key. SQLite must never recycle a
//! purged tail, and only the originating writer may finish its receipt.
mod common;
use common::*;
use connect_durable::*;

#[tokio::test]
async fn fresh_acceptance_checks_once_after_the_last_savepoint_and_rolls_back_siblings() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    };
    let d = open(&db("accept-guard-group"));
    let fx = fixture(&d).await;
    let ids = ["first", "withdrawn", "last"];
    for revoke in [true, false] {
        let active = Arc::new(AtomicBool::new(true));
        let (seen, checks) = mpsc::channel();
        let (release, blocker) = running_blocker(&d);
        let [first, middle, last] = ids.map(|id| {
            let active = active.clone();
            let seen = seen.clone();
            d.try_write(move |tx| {
                let handle = accepted(tx.accept(intent(fx, id.as_bytes()))?);
                if id == "last" && revoke {
                    // The middle job already released its savepoint.
                    active.store(false, Ordering::Release);
                }
                tx.guard_accept_commit(&handle, move || {
                    seen.send(id).unwrap();
                    id != "withdrawn" || active.load(Ordering::Acquire)
                })
            })
            .unwrap()
        });
        release.send(()).unwrap();
        blocker.wait().await.unwrap();
        let results = [first.wait().await, middle.wait().await, last.wait().await];
        if revoke {
            assert!(matches!(
                results,
                [Err(Error::Busy), Err(Error::Forbidden(_)), Err(Error::Busy)]
            ));
            assert_eq!(checks.try_iter().collect::<Vec<_>>(), &ids[..2]);
            for id in ids {
                assert!(d
                    .read(move |r| r.operation(fx.owner, id.as_bytes()))
                    .await
                    .unwrap()
                    .value
                    .is_none());
            }
        } else {
            for result in results {
                let done = result.unwrap();
                assert_eq!(done.group, 3);
                assert_eq!(done.cost.data_statements(), 1);
            }
            assert_eq!(checks.try_iter().collect::<Vec<_>>(), ids);
        }
    }
    d.close();
}

#[tokio::test]
async fn older_handles_and_duplicate_acceptance_guards_poison_the_job() {
    let d = open(&db("accept-guard-reuse"));
    let fx = fixture(&d).await;
    let prior = accept(&d, fx, "prior").await;
    assert!(matches!(
        d.write(move |tx| {
            tx.accept(intent(fx, b"new"))?;
            let _ = tx.guard_accept_commit(&prior, || true);
            Ok(())
        })
        .await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        d.write(move |tx| {
            let fresh = accepted(tx.accept(intent(fx, b"new"))?);
            tx.guard_accept_commit(&fresh, || true)?;
            let _ = tx.guard_accept_commit(&fresh, || true);
            Ok(())
        })
        .await,
        Err(Error::Conflict(_))
    ));
    assert!(d
        .read(move |r| r.operation(fx.owner, b"new"))
        .await
        .unwrap()
        .value
        .is_none());
    d.close();
}

#[tokio::test]
async fn a_purged_tail_stays_reserved_across_duplicate_rollback_and_reopen() {
    for restart in [false, true] {
        let path = db(if restart { "reopen-tail" } else { "live-tail" });
        let mut d = open(&path);
        let fx = fixture(&d).await;
        let base = fixture_tip(&d, fx).await;
        let survivor = accept(&d, fx, "survivor").await;
        let tail = accept(&d, fx, "purged").await;
        let high = tail.op().get();
        assert_eq!(high, survivor.op().get() + 1);
        let closed = d
            .write(move |tx| tx.finish(tail, Outcome::Cancelled(None)))
            .await
            .unwrap();
        d.close_period().await.unwrap();
        let purge = d
            .purge_operation_range(high, high, closed.value.finished_at.unwrap())
            .await
            .unwrap();
        assert_eq!(purge.removed, 1);
        if restart {
            d.close();
            d = open(&path);
        }
        assert!(matches!(
            d.write(move|tx|tx.accept(intent(fx,b"survivor"))).await.unwrap().value,
            Accept::Replay(ref existing) if existing.op==survivor.op()
        ));
        assert!(d
            .write(move |tx| {
                let h = accepted(tx.accept(intent(fx, b"rolled-back"))?);
                assert_eq!(h.op().get(), high + 1);
                tx.fault_abort_transaction();
                Ok(())
            })
            .await
            .is_err());
        let restored = accept(&d, fx, "after-gap").await;
        let next = accept(&d, fx, "dense-again").await;
        assert_eq!(restored.op().get(), high + 1);
        assert_eq!(next.op().get(), high + 2);
        assert_eq!(count(&path, "durable_operations"), 0);
        assert_eq!(d.counters().live_operations, 3);
        // Four admissions, one result and one retirement. Rollback and
        // replay must leave no extra fact.
        assert_eq!(count(&path, "durable_journal_facts"), base + 6);
        assert!(d
            .read(move |r| r.operation(fx.owner, b"purged"))
            .await
            .unwrap()
            .value
            .is_none());
        d.close();
    }
}

#[tokio::test]
async fn two_writer_instances_with_identical_numeric_keys_do_not_share_handles() {
    let left = open(&db("writer-left"));
    let right = open(&db("writer-right"));
    let a = fixture(&left).await;
    let b = fixture(&right).await;
    let mut foreign = accept(&left, a, "same-id").await;
    let actual = accept(&right, b, "same-id").await;
    assert_eq!(foreign.op(), actual.op());
    let refusal = right
        .write(move |tx| {
            assert!(tx
                .begin_effect(
                    &mut foreign,
                    EffectIntent {
                        provider: Provider::DeviceSignal,
                        provider_ref: None
                    }
                )
                .is_err());
            assert!(tx.finish(foreign, Outcome::Cancelled(None)).is_err());
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(refusal.cost.data_statements(), 0);
    right
        .write(move |tx| tx.finish(actual, Outcome::Cancelled(None)))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_rolled_back_key_cannot_finish_a_different_public_operation() {
    let d = open(&db("rolled-back-key"));
    let fx = fixture(&d).await;
    let (send, recv) = tokio::sync::oneshot::channel();
    assert!(d
        .write(move |tx| {
            let leaked = accepted(tx.accept(intent(fx, b"first"))?);
            send.send(leaked).unwrap();
            tx.fault_abort_transaction();
            Ok(())
        })
        .await
        .is_err());
    let leaked = recv.await.unwrap();
    let second = accept(&d, fx, "second").await;
    assert_eq!(leaked.op(), second.op());
    assert!(d
        .write(move |tx| {
            assert!(tx.finish(leaked, Outcome::Cancelled(None)).is_err());
            Ok(())
        })
        .await
        .is_err());
    d.write(move |tx| tx.finish(second, Outcome::Succeeded(None)))
        .await
        .unwrap();
}

#[tokio::test]
async fn only_committed_namespace_misses_skip_sql_after_rollback_purge_and_reopen() {
    let path = db("namespace-miss");
    let d = open(&path);
    let fx = fixture(&d).await;
    let absent = d
        .read(move |r| r.operation(fx.owner, b"command"))
        .await
        .unwrap();
    assert!(absent.value.is_none());
    assert_eq!(absent.cost.statements, 0);
    assert!(d.read(move |r| r.operation(fx.owner, b"")).await.is_err());
    let rolled_back = d
        .write(move |tx| {
            let _handle = accepted(tx.accept(intent(fx, b"command"))?);
            assert!(tx.reads().operation(fx.owner, b"command")?.is_some());
            tx.fault_abort_transaction();
            Ok(())
        })
        .await;
    assert!(rolled_back.is_err());
    let absent = d
        .read(move |r| r.operation(fx.owner, b"command"))
        .await
        .unwrap();
    assert!(absent.value.is_none());
    assert_eq!(absent.cost.statements, 0);
    let handle = accept(&d, fx, "command").await;
    let held = d
        .read(move |r| r.operation(fx.owner, b"command"))
        .await
        .unwrap();
    assert_eq!(held.value.unwrap().op, handle.op());
    assert_eq!(held.cost.data_statements(), 0);
    d.write(move |tx| tx.finish(handle, Outcome::Cancelled(None)))
        .await
        .unwrap();
    d.close_period().await.unwrap();
    assert_eq!(d.purge_operations(i64::MAX, 32).await.unwrap().removed, 1);
    d.close();
    let d = open(&path);
    let gone = d
        .read(move |r| r.operation(fx.owner, b"command"))
        .await
        .unwrap();
    assert!(gone.value.is_none());
    assert_eq!(gone.cost.statements, 0);
    assert!(matches!(
        d.write(move |tx| tx.accept(intent(fx, b"command"))).await,
        Err(Error::Gone)
    ));
}

/// The general journal cannot acquire a private admission's final slot, even
/// when all the numeric actor and conversation keys agree.
#[tokio::test]
async fn only_the_private_owner_can_advance_a_standalone_receipt() {
    use session_journal::{Fact, Phase, SUBJECT_RECEIPT};

    let path = db("private-parent");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let base = fixture_tip(&durable, fx).await;
    let handle = accept(&durable, fx, "sealed").await;
    let page = durable
        .read(move |read| read.session_recovery(base, 8))
        .await
        .unwrap()
        .value;
    assert_eq!(page.len(), 1);
    let admission = &page[0];
    assert_eq!(admission.fact.subject_kind, SUBJECT_RECEIPT);
    let original_seq = admission.seq;
    assert_eq!(original_seq, base + 1);
    for phase in [
        Phase::Observation { original_seq },
        Phase::Attempt { original_seq },
        Phase::Final { original_seq },
    ] {
        let forged = Fact {
            subject_kind: 1,
            revision: Some(2),
            phase,
            body: b"irrelevant".to_vec(),
            ..admission.fact.clone()
        };
        let rejected = durable
            .write(move |tx| tx.append_session_facts(&[forged]))
            .await;
        assert!(matches!(
            rejected,
            Err(Error::Invalid(_) | Error::Conflict(_))
        ));
        assert_eq!(count(&path, "durable_journal_facts"), base + 1);
    }
    let result = durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(Some(b"original"))))
        .await
        .unwrap()
        .value;
    durable.close();
    let recovered = open(&path);
    let row = recovered
        .read(move |r| r.operation(fx.owner, b"sealed"))
        .await
        .unwrap();
    assert_eq!(row.value, Some(result));
    assert_eq!(row.cost.data_statements(), 0);
    assert_eq!(count(&path, "durable_journal_deliveries"), 0);
    recovered.close();

    // A bypassed writer must also fail closed at recovery. An observation
    // has no terminal uniqueness constraint, so the DB alone allows this.
    let db = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(db.execute(
        "INSERT INTO durable_journal_facts
        (seq,tenant_k,actor_k,subject_kind,subject_k,revision,kind,format_version,occurred_ms,original_seq,terminal,body)
        SELECT (SELECT max(seq)+1 FROM durable_journal_facts),tenant_k,actor_k,1,subject_k,3,7,format_version,occurred_ms,seq,0,x'01'
        FROM durable_journal_facts WHERE seq=?1",
        [original_seq]
    ).unwrap(),1);
    drop(db);
    assert!(Durable::open(&path, metered()).is_err());
}

#[tokio::test]
async fn private_payload_is_restored_on_rollback_and_tampered_retirement_is_refused() {
    let path = db("private-retirement");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    let id = [0xff, 0, 1, 2, 3];
    let handle = durable
        .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
        .await
        .unwrap()
        .value;
    let key = handle.op();
    let result = durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(Some(b"retained"))))
        .await
        .unwrap()
        .value;
    durable.close_period().await.unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER fail_retirement BEFORE INSERT ON durable_journal_facts WHEN new.subject_kind=14 BEGIN SELECT RAISE(ABORT,'fail retirement'); END;").unwrap();
    assert!(durable
        .purge_operation_range(key.get(), key.get(), i64::MAX)
        .await
        .is_err());
    db.execute_batch("DROP TRIGGER fail_retirement").unwrap();
    let replay = durable
        .write(move |tx| tx.accept(intent(fx, &id)))
        .await
        .unwrap();
    assert_eq!(replay.cost.data_statements(), 0);
    assert!(matches!(replay.value,Accept::Replay(row) if row == result));
    assert_eq!(durable.counters().live_operations, 1);
    let purged = durable
        .purge_operation_range(key.get(), key.get(), i64::MAX)
        .await
        .unwrap();
    assert_eq!((purged.removed, purged.cost.data_statements()), (1, 1));
    durable.close();
    let recovered = open(&path);
    assert!(matches!(
        recovered.write(move |tx| tx.accept(intent(fx, &id))).await,
        Err(Error::Gone)
    ));
    assert_eq!(recovered.counters().live_operations, 0);
    recovered.close();
    assert_eq!(
        db.execute(
            "UPDATE durable_journal_facts SET digest=zeroblob(32) WHERE subject_kind=14",
            []
        )
        .unwrap(),
        1
    );
    drop(db);
    assert!(Durable::open(&path, metered()).is_err());
}

/// The record of a standalone receipt lists its attempt from the moment it
/// is issued, with the state it ended in, live and after a restart.
#[tokio::test]
async fn a_standalone_receipt_lists_its_attempt_live_and_after_a_restart() {
    let path = db("receipt-attempts");
    let d = open(&path);
    let fx = fixture(&d).await;
    let handle = accept(&d, fx, "sealed").await;
    async fn listed(d: &Durable, fx: Fixture) -> Vec<(EffectKey, Provider, EffectState)> {
        d.read(move |r| r.operation(fx.owner, b"sealed"))
            .await
            .unwrap()
            .value
            .unwrap()
            .attempts
            .iter()
            .map(|a| (a.effect, a.provider, a.state))
            .collect()
    }
    assert_eq!(listed(&d, fx).await, []);
    let (handle, effect) = d
        .write(move |tx| {
            tx.begin_effect_kept(
                &handle,
                EffectIntent {
                    provider: Provider::Assistant,
                    provider_ref: None,
                },
            )
        })
        .await
        .unwrap()
        .value;
    assert_eq!(
        listed(&d, fx).await,
        [(effect, Provider::Assistant, EffectState::Submitting)]
    );
    d.write(move |tx| {
        tx.settle_effect(effect, Settlement::Confirmed, None)?;
        tx.finish_kept(&handle, Outcome::Succeeded(None))
    })
    .await
    .unwrap();
    let confirmed = [(effect, Provider::Assistant, EffectState::Confirmed)];
    assert_eq!(listed(&d, fx).await, confirmed);
    d.close();
    let d = open(&path);
    assert_eq!(listed(&d, fx).await, confirmed);
}
