//! An installed device original must never enter the old operation writer.
mod common;
#[path = "support/reserved.rs"]
mod reserved;
use common::*;
#[path = "support/device_fixture.rs"]
mod device_fixture;
use connect_durable::{session_journal::Phase, *};
use device_fixture::*;
use serde_json::json;
#[tokio::test]
async fn refused_device_delivery_returns_the_name_and_replay_never_reissues() {
    let path = db("offer-owner-proof");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    assert!(d
        .write(move |tx| admit(tx, fx, "op", DIGEST, true))
        .await
        .is_err());
    assert!(!d.device_name_taken("device-op").unwrap());
    let done = d
        .write(move |tx| admit(tx, fx, "op", DIGEST, false))
        .await
        .unwrap();
    assert_eq!(done.cost.data_statements(), 2);
    let h = accepted(done.value);
    reserved::reject_foreign_followups(&d, base, session_journal::SUBJECT_DEVICE).await;
    let op = h.op();
    assert!(d.device_name_taken("device-op").unwrap());
    let done = d
        .write(move |tx| {
            let r = tx.close_operation(op, OperationState::Accepted, 1, Close::Interrupted)?;
            let mut p = projection(op, "op", "failed", r.revision, 1);
            let mut value: serde_json::Value = serde_json::from_str(&p.data_json).unwrap();
            value["code"] = json!("interrupted");
            p.data_json = value.to_string();
            tx.append_transition_journal(&[p])
        })
        .await
        .unwrap();
    assert_eq!(done.cost.data_statements(), 2);
    d.close();
    let d = installed(&path);
    let h = accepted(
        d.write(move |tx| admit(tx, fx, "op", DIGEST, false))
            .await
            .unwrap()
            .value,
    );
    assert_eq!((h.op(), h.revision()), (op, 3));
    let begin = d
        .write(move |tx| {
            tx.begin_effect_kept(
                &h,
                EffectIntent {
                    provider: Provider::DeviceSignal,
                    provider_ref: None,
                },
            )
        })
        .await
        .unwrap();
    assert_eq!(begin.cost.data_statements(), 1);
    let (_, effect) = begin.value;
    let done = d
        .write(move |tx| {
            let r = tx.close_operation(op, OperationState::Committing, 4, Close::Unknown)?;
            tx.record_device_registration(&r, 1)?;
            tx.append_transition_journal(&[projection(op, "op", "unknown", 5, 3)])?;
            tx.lose_effect_outcome(effect)?;
            Ok(r)
        })
        .await
        .unwrap();
    assert_eq!(done.cost.data_statements(), 2);
    d.close();
    let d = installed(&path);
    let answer = d
        .write(move |tx| admit(tx, fx, "op", DIGEST, false))
        .await
        .unwrap();
    assert_eq!(answer.cost.data_statements(), 0);
    assert!(matches!(answer.value,Accept::Replay(r) if r==done.value));
    assert!(d
        .write(move |tx| admit(tx, fx, "op", OTHER_DIGEST, false))
        .await
        .is_err());
    let facts = d
        .read(move |r| r.session_recovery(base, 8))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 5);
    assert_eq!(
        facts[4].fact.phase,
        Phase::Unknown {
            original_seq: base + 1,
            attempt_seq: base + 4
        }
    );
    d.close_period().await.unwrap();
    assert_eq!(d.purge_operations(i64::MAX, 32).await.unwrap().removed, 0);
    for name in [
        "durable_operations",
        "durable_external_effects",
        "durable_operation_outcomes",
    ] {
        assert_eq!(count(&path, name), 0)
    }
}

#[tokio::test]
async fn journal_retirement_of_sixty_four_answers_preserves_originals_in_two_inserts() {
    let path = db("offer-tombstones");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    for n in 0..64 {
        let id = format!("o-{n}");
        let h = accepted(
            d.write(move |tx| admit(tx, fx, &id, DIGEST, false))
                .await
                .unwrap()
                .value,
        );
        let r = d
            .write(move |tx| {
                let row = tx.finish(h, Outcome::Cancelled(None))?;
                tx.append_transition_journal(&[projection(
                    row.op,
                    &format!("o-{n}"),
                    "cancelled",
                    2,
                    1,
                )])?;
                Ok(row)
            })
            .await
            .unwrap();
        assert_eq!(r.cost.data_statements(), 2);
    }
    d.close_period().await.unwrap();
    let start = std::time::Instant::now();
    let purge = d.purge_operations(i64::MAX, 32).await.unwrap();
    println!(
        "64 journal-owned answers, two ranges, {purge:?} in {:?}",
        start.elapsed()
    );
    assert_eq!(
        (purge.removed, purge.batches, purge.cost.data_statements()),
        (64, 2, 2)
    );
    assert!(purge.cost.vm_steps <= 4_889);
    assert_eq!(d.counters().live_operations, 0);
    let verify_retired = |d: &Durable| {
        for n in 0..64 {
            assert!(matches!(
                d.committed_session_operation(fx.owner, format!("o-{n}").as_bytes()),
                Ok(connect_durable::movement_ledger::SessionLookup::Absent)
            ));
        }
    };
    verify_retired(&d);
    d.close();
    let d = installed(&path);
    verify_retired(&d);
    assert_eq!(d.counters().live_operations, 0);
    assert_eq!(d.purge_operations(i64::MAX, 32).await.unwrap().removed, 0);
    assert!(matches!(
        d.write(move |tx| admit(tx, fx, "o-0", DIGEST, false)).await,
        Err(Error::Gone)
    ));
    assert!(matches!(
        d.write(move |tx| admit(tx, fx, "o-63", OTHER_DIGEST, false))
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(d.device_name_taken("device-o-0").unwrap());
    let scope = d.expired_device(fx.owner, b"o-0").unwrap().unwrap();
    assert_eq!(scope.source.connection_id.as_deref(), Some("device-o-0"));
    assert_eq!(scope.accepted_revision, 1);
    assert_eq!(scope.command, Command::ConnectionOffer);
    assert!(d.expired_replacement(fx.owner, b"o-0").unwrap().is_none());
    assert!(d.expired_device(fx.owner, b"o-64").unwrap().is_none());
    assert_eq!(count(&path, "durable_journal_facts"), base + 130);
    assert_eq!(count(&path, "durable_journal_deliveries"), 128);
    d.close();
    let db = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE durable_journal_facts SET digest=zeroblob(32) WHERE seq=?1",
            [base + 129],
        )
        .unwrap(),
        1
    );
    drop(db);
    assert!(Durable::open(&path, metered()).is_err());
}

#[tokio::test]
async fn device_requires_a_provisioned_tenant_at_admission_and_recovery() {
    let path = db("device-owner-tenant");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let other = provisioned(&d, "other-tenant", "other-owner").await;
    let wrong = Fixture {
        owner: PrincipalKey::new(fx.tenant, other.get()),
        ..fx
    };
    assert!(d
        .write(move |tx| admit(tx, wrong, "proof", DIGEST, false))
        .await
        .is_err());
    assert_eq!(count(&path, "durable_journal_facts"), base);
    assert!(matches!(
        d.write(move |tx| admit(tx, fx, "proof", DIGEST, false))
            .await
            .unwrap()
            .value,
        Accept::New(_)
    ));
    d.write(move |tx| tx.fault_misbind_principal(fx.owner, other.tenant()))
        .await
        .unwrap();
    d.close();
    assert!(Durable::open(&path, config()).is_err());
}

/// The record of a device operation lists its attempt as soon as it is
/// issued, live and after a restart.
#[tokio::test]
async fn a_device_operation_lists_its_attempt_live_and_after_a_restart() {
    let path = db("device-attempts");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let h = accepted(
        d.write(move |tx| admit(tx, fx, "op", DIGEST, false))
            .await
            .unwrap()
            .value,
    );
    let op = h.op();
    async fn listed(d: &Durable, op: OpKey) -> Vec<(EffectKey, Provider, EffectState)> {
        d.read(move |r| r.operation_by_key(op))
            .await
            .unwrap()
            .value
            .unwrap()
            .attempts
            .iter()
            .map(|a| (a.effect, a.provider, a.state))
            .collect()
    }
    assert_eq!(listed(&d, op).await, []);
    let (_, effect) = d
        .write(move |tx| {
            tx.begin_effect_kept(
                &h,
                EffectIntent {
                    provider: Provider::DeviceSignal,
                    provider_ref: None,
                },
            )
        })
        .await
        .unwrap()
        .value;
    let submitting = [(effect, Provider::DeviceSignal, EffectState::Submitting)];
    assert_eq!(listed(&d, op).await, submitting);
    d.close();
    let d = installed(&path);
    assert_eq!(listed(&d, op).await, submitting);
}

#[tokio::test]
async fn full_offer_budget_leaves_no_receipt_or_name_and_does_not_mask_writer_contention() {
    use rusqlite::Connection;
    use std::sync::Arc;

    struct Full;
    impl TransitionCapacity for Full {
        fn reserve_offer(
            &self,
            _: &Connection,
            _: OpKey,
            _: u64,
            reserve: u16,
            _: i64,
        ) -> Result<()> {
            assert_eq!(reserve, 2);
            Err(Error::Busy)
        }

        fn reserve_replace(&self, _: &Connection, _: OpKey, _: u64, _: u16, _: i64) -> Result<()> {
            unreachable!()
        }
        fn retiring(&self, _: &OperationRecord, _: usize) -> Result<()> {
            unreachable!()
        }
        fn append(
            &self,
            _: &Connection,
            _: usize,
            _: &[OperationRecord],
            _: Option<OpKey>,
        ) -> Result<u64> {
            unreachable!("a refused offer has no delivery")
        }
        fn committed(&self, _: &[OperationRecord], _: u64, _: Option<OpKey>) {}
        fn rolled_back(&self, _: u64, _: Option<OpKey>) {}
        fn release(&self, _: OpKey) {
            unreachable!("the budget never granted a hold")
        }
    }

    let mut cfg = device_fixture::config();
    cfg.transition_journal = cfg
        .transition_journal
        .take()
        .map(|j| j.with_capacity(Arc::new(Full)));
    let d = Durable::open(&db("offer-no-room"), cfg).unwrap();
    let fx = fixture(&d).await;
    let before = d.counters().live_operations;
    let answer = d.write(move |tx| admit(tx, fx, "op", DIGEST, false)).await;
    assert!(matches!(answer, Err(Error::Capacity)));
    assert_eq!(d.counters().live_operations, before);
    assert!(!d.device_name_taken("device-op").unwrap());
    let busy = d.write(|_| Err::<(), _>(Error::Busy)).await;
    assert!(matches!(busy, Err(Error::Busy)));
}
