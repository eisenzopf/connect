//! A logical ID has exactly one owner, even across provisional jobs.
mod common;
use common::*;
use connect_durable::session_journal::{Fact, Phase};
use connect_durable::{Accept, Durable, Error, PrincipalKey};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn original(actor: PrincipalKey, id: &str) -> Fact {
    Fact {
        tenant_k: actor.tenant().get(),
        actor_k: actor.get(),
        conversation_k: Some(10),
        session_k: Some(11),
        subject_kind: 7,
        subject_k: 11,
        revision: Some(1),
        occurred_ms: 1_800_000_000_000,
        phase: Phase::Immediate {
            mutation_id: id.into(),
            digest: DIGEST,
        },
        body: vec![1],
        deliveries: vec![],
    }
}

async fn add(d: &Durable, owner: PrincipalKey, id: &'static str) -> connect_durable::Result<i64> {
    let append = d
        .write(move |tx| tx.append_session_facts(&[original(owner, id)]))
        .await?;
    assert_eq!(append.cost.data_statements(), 1);
    Ok(append.value[0])
}

#[tokio::test]
async fn two_owners_cannot_claim_the_same_original_before_or_after_reopen() {
    let path = db("cross-owner");
    let mut d = open(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let peer = principals(&d, fx, "peer", 1).await[0];
    let first = accept(&d, fx, "native").await;
    assert_eq!(add(&d, fx.owner, "session").await.unwrap(), base + 2);
    assert_eq!(add(&d, peer, "native").await.unwrap(), base + 3);
    for reopen in [false, true] {
        if reopen {
            d.close();
            d = open(&path);
        }
        assert!(matches!(
            add(&d, fx.owner, "native").await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            d.write(move |tx| tx.accept(intent(fx, b"session"))).await,
            Err(Error::Conflict(_))
        ));
        assert!(
            matches!(d.write(move|tx|tx.accept(intent(fx,b"native"))).await.unwrap().value,Accept::Replay(r) if r.op==first.op())
        );
        assert_eq!(
            d.read(move |r| r.session_original(fx.tenant.get(), fx.owner.get(), "session"))
                .await
                .unwrap()
                .value
                .unwrap()
                .seq,
            base + 2
        );
    }
    d.close();
}

#[tokio::test]
async fn provisional_names_follow_savepoints_and_whole_group_denial() {
    let d = open(&db("rollback-name"));
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let (release, block) = running_blocker(&d);
    let abandoned = d
        .try_write(move |tx| {
            tx.accept(intent(fx, b"reused"))?;
            Err::<(), _>(Error::Invalid("refuse after admission"))
        })
        .unwrap();
    let saved = d
        .try_write(move |tx| tx.append_session_facts(&[original(fx.owner, "reused")]))
        .unwrap();
    let lost = d
        .try_write(move |tx| tx.accept(intent(fx, b"reused")))
        .unwrap();
    release.send(()).unwrap();
    block.wait().await.unwrap();
    assert!(matches!(abandoned.wait().await, Err(Error::Invalid(_))));
    assert_eq!(saved.wait().await.unwrap().value, vec![base + 1]);
    assert!(matches!(lost.wait().await, Err(Error::Conflict(_))));

    let (release, block) = running_blocker(&d);
    let staged = d
        .try_write(move |tx| tx.accept(intent(fx, b"rolled")))
        .unwrap();
    let denied = d
        .try_write(move |tx| {
            tx.append_session_facts(&[original(fx.owner, "veto")])?;
            tx.guard_session_commit(|| false)
        })
        .unwrap();
    release.send(()).unwrap();
    block.wait().await.unwrap();
    assert!(matches!(staged.wait().await, Err(Error::Busy)));
    assert!(matches!(denied.wait().await, Err(Error::Forbidden(_))));
    assert_eq!(add(&d, fx.owner, "rolled").await.unwrap(), base + 2);
    accept(&d, fx, "veto").await;
    d.close();
}

#[tokio::test]
async fn held_guard_keeps_the_admission_lease_through_group_publication() {
    let d = open(&db("lease"));
    let fx = fixture(&d).await;
    let checked = Arc::new(AtomicUsize::new(0));
    let calls = checked.clone();
    let lease = Arc::new(());
    let witness = Arc::downgrade(&lease);
    let (release, block) = running_blocker(&d);
    let (signal, observed) = tokio::sync::oneshot::channel();
    d.try_write_observed(
        move |tx| {
            tx.append_session_facts(&[original(fx.owner, "lease")])?;
            tx.guard_session_commit(move || {
                let _lease = &lease;
                calls.fetch_add(1, Ordering::SeqCst) == 0
            })
        },
        move |outcome| {
            signal
                .send((outcome.is_ok(), witness.upgrade().is_some()))
                .unwrap()
        },
    )
    .unwrap();
    release.send(()).unwrap();
    block.wait().await.unwrap();
    assert_eq!(observed.await.unwrap(), (true, true));
    assert_eq!(checked.load(Ordering::SeqCst), 1);
    d.close();
}

#[tokio::test]
async fn explicit_retirement_keeps_the_digest_and_fences_all_new_admissions() {
    use connect_durable::Outcome;
    let path = db("expiry");
    let mut d = open(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let h = accept(&d, fx, "original").await;
    let op = h.op();
    d.write(move |tx| tx.finish(h, Outcome::Succeeded(Some(b"private answer"))))
        .await
        .unwrap();
    d.close_period().await.unwrap();
    let report = d.purge_operations(i64::MAX, 16).await.unwrap();
    assert_eq!(report.removed, 1);
    assert_eq!(d.counters().live_operations, 0);
    for reboot in [false, true] {
        if reboot {
            d.close();
            d = open(&path);
        }
        assert!(matches!(
            d.write(move |tx| tx.accept(intent(fx, b"original"))).await,
            Err(Error::Gone)
        ));
        assert!(matches!(
            d.write(move |tx| {
                let mut changed = intent(fx, b"original");
                changed.digest = &OTHER_DIGEST;
                tx.accept(changed)
            })
            .await,
            Err(Error::Conflict(_))
        ));
        assert!(matches!(
            add(&d, fx.owner, "original").await,
            Err(Error::Conflict(_))
        ));
        assert_eq!(d.purge_operations(i64::MAX, 16).await.unwrap().removed, 0);
        let page = d
            .read(move |r| {
                assert!(r
                    .session_result(fx.tenant.get(), fx.owner.get(), "original")?
                    .is_none());
                assert!(r
                    .session_subject(
                        fx.tenant.get(),
                        connect_durable::session_journal::SUBJECT_RECEIPT,
                        op.get(),
                        0,
                        8
                    )?
                    .is_empty());
                // Internal recovery still needs both the original and the proof
                // of retirement. Neither is an authorized result lookup.
                r.session_recovery(base, 4)
            })
            .await
            .unwrap()
            .value;
        assert_eq!(page.len(), 3);
        let fact = &page[2].fact;
        assert_eq!(
            fact.subject_kind,
            connect_durable::session_journal::SUBJECT_RETENTION
        );
        assert_eq!(fact.actor_k, fx.owner.get());
        assert_eq!(fact.subject_k, op.get());
        assert_eq!(fact.body.len(), 9);
        assert_eq!(&fact.body[1..], &op.get().to_be_bytes());
        assert!(page.iter().all(|e| e.fact.deliveries.is_empty()));
        assert_eq!(count(&path, "durable_operation_outcomes"), 0);
        assert_eq!(count(&path, "durable_journal_facts"), base + 3);
    }
    let fresh = accept(&d, fx, "fresh").await;
    assert_eq!(fresh.op().get(), op.get() + 1);
    d.close();
}

#[tokio::test]
async fn expiry_insert_failure_rolls_back_retirement_and_original_owner() {
    use connect_durable::Outcome;
    let path = db("expiry-failure");
    let d = open(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let h = accept(&d, fx, "still-live").await;
    d.write(move |tx| tx.finish(h, Outcome::Succeeded(Some(b"held"))))
        .await
        .unwrap();
    d.close_period().await.unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("CREATE TRIGGER fail_expiry BEFORE INSERT ON durable_journal_facts BEGIN SELECT RAISE(ABORT,'inject'); END").unwrap();
    assert!(d.purge_operations(i64::MAX, 16).await.is_err());
    sql.execute_batch("DROP TRIGGER fail_expiry").unwrap();
    assert_eq!(d.counters().live_operations, 1);
    assert_eq!(count(&path, "durable_operation_outcomes"), 0);
    assert_eq!(count(&path, "durable_journal_facts"), base + 2);
    assert!(matches!(
        d.write(move |tx| tx.accept(intent(fx, b"still-live")))
            .await
            .unwrap()
            .value,
        Accept::Replay(_)
    ));
    assert_eq!(d.purge_operations(i64::MAX, 16).await.unwrap().removed, 1);
    d.close();
}

#[tokio::test]
async fn explicit_range_is_atomic_across_the_expiry_batch_boundary() {
    use connect_durable::Outcome;
    let path = db("expiry-wide");
    let d = open(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    for n in 0..257 {
        let h = accept(&d, fx, &format!("old-{n}")).await;
        d.write(move |tx| tx.finish(h, Outcome::Succeeded(None)))
            .await
            .unwrap();
    }
    d.close_period().await.unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER fail_tail BEFORE INSERT ON durable_journal_facts
        WHEN NEW.subject_k=257 BEGIN SELECT RAISE(ABORT,'tail'); END",
    )
    .unwrap();
    assert!(d
        .purge_operation_range(1, i64::MAX, i64::MAX)
        .await
        .is_err());
    assert_eq!(d.counters().live_operations, 257);
    assert_eq!(count(&path, "durable_journal_facts"), base + 514);
    assert_eq!(count(&path, "durable_operations"), 0);
    sql.execute_batch("DROP TRIGGER fail_tail").unwrap();
    let report = d
        .purge_operation_range(1, i64::MAX, i64::MAX)
        .await
        .unwrap();
    assert_eq!((report.removed, report.batches), (257, 1));
    assert_eq!(report.cost.data_statements(), 1);
    assert_eq!(d.counters().live_operations, 0);
    d.close();
    let d = open(&path);
    // Two retirement ranges (256 + 1) share a single multi-row INSERT.
    assert_eq!(count(&path, "durable_journal_facts"), base + 516);
    for n in [0, 255, 256] {
        assert!(matches!(
            d.write(move |tx| tx.accept(intent(fx, format!("old-{n}").as_bytes())))
                .await,
            Err(Error::Gone)
        ));
    }
    d.close();
}

#[tokio::test]
async fn retained_decision_keeps_its_original_target_during_maintenance() {
    use connect_durable::{session_journal::SUBJECT_DECISION, Outcome};
    let path = db("decision-pin");
    let d = open(&path);
    let fx = fixture(&d).await;
    let h = accept(&d, fx, "first").await;
    let mut decision = original(fx.owner, "cancel-first");
    decision.subject_kind = SUBJECT_DECISION;
    decision.subject_k = h.op().get();
    d.write(move |tx| tx.append_session_facts(&[decision]))
        .await
        .unwrap();
    d.write(move |tx| tx.finish(h, Outcome::Succeeded(None)))
        .await
        .unwrap();
    d.close_period().await.unwrap();
    d.close();
    let d = open(&path);
    assert_eq!(d.purge_operations(i64::MAX, 1).await.unwrap().removed, 0);
    assert!(matches!(
        d.write(move |tx| tx.accept(intent(fx, b"first")))
            .await
            .unwrap()
            .value,
        Accept::Replay(_)
    ));
    d.close();
}

#[tokio::test]
async fn binary_keys_retire_without_aliasing_printable_operation_ids() {
    use connect_durable::Outcome;
    let path = db("expiry-binary");
    let d = open(&path);
    let fx = fixture(&d).await;
    let keys: [&'static [u8]; 4] = [&[0xff; 128], b"\x01ff", b"\xff", b"ff"];
    for id in keys {
        d.write(move |tx| {
            let Accept::New(h) = tx.accept(intent(fx, id))? else {
                panic!("unexpected duplicate")
            };
            tx.finish(h, Outcome::Succeeded(None))
        })
        .await
        .unwrap();
    }
    d.close_period().await.unwrap();
    assert_eq!(d.purge_operations(i64::MAX, 8).await.unwrap().removed, 4);
    d.close();
    let d = open(&path);
    for id in keys {
        assert!(matches!(
            d.write(move |tx| tx.accept(intent(fx, id))).await,
            Err(Error::Gone)
        ));
    }
    d.close();
}
