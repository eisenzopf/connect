//! The operation writer selects a dense key. SQLite must never recycle a
//! purged tail, and only the originating writer may finish its receipt.
mod common;
use common::*;
use connect_durable::*;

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
