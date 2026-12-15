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
        assert_eq!(count(&path, "durable_operations"), 3);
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
    assert_eq!(held.cost.data_statements(), 1);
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
