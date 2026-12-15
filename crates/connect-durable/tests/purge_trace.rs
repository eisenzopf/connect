//! The SQL probe must run in a process with just one installation.
#![cfg(feature = "test-support")]
mod common;
use common::*;
use connect_durable::{statement_probe::Probe, Durable, Outcome};

async fn measure(probe: &Probe, durable: &Durable, removed: i64, batches: u64) {
    probe.take();
    probe.take_appends();
    let before = probe.vm_progress();
    let started = std::time::Instant::now();
    let report = durable.purge_operations(i64::MAX, 32).await.expect("purge");
    let elapsed = started.elapsed();
    let steps = probe.vm_progress() - before;
    let sql = probe.take();
    let appends = probe.take_appends();
    println!("expiry {report:?} in {elapsed:?}, {sql:?}, {appends:?}");
    assert_eq!((report.removed, report.batches), (removed, batches));
    assert_eq!(report.cost.statements, sql.statements);
    assert_eq!(report.cost.control_statements, sql.controls);
    assert_eq!(report.cost.vm_steps, steps);
    assert_eq!(sql.commits, batches.max(1));
    assert_eq!(sql.controls, sql.commits * 2);
    assert_eq!((sql.triggers, sql.bodies, sql.reads), (0, 0, 0));
    assert_eq!(sql.writes, batches);
    assert!(report.cost.vm_steps <= 4_889, "{report:?}");
    assert_eq!(sql.journal_writes, batches);
    assert_eq!((appends.observed, appends.fact_inserts), (batches, batches));
    assert_eq!((appends.noncanonical, appends.over_limit), (0, 0));
    assert_eq!(appends.max_writes, u64::from(batches != 0));
}

#[tokio::test]
async fn purge_report_accounts_for_the_entire_sweep_including_the_cutoff() {
    let probe = Probe::start();
    for payload in [None, Some(&b"private outcome"[..])] {
        let path = db("purge-trace");
        let durable = open(&path);
        let fx = fixture(&durable).await;
        for n in 0..64 {
            let handle = accept(&durable, fx, &format!("op-{n}")).await;
            durable
                .write(move |tx| tx.finish(handle, Outcome::Succeeded(payload)))
                .await
                .expect("finish");
        }
        measure(&probe, &durable, 0, 0).await;
        durable.close_period().await.expect("close");
        measure(&probe, &durable, 64, 2).await;
        assert_eq!(count(&path, "durable_operations"), 0);
        assert_eq!(count(&path, "durable_operation_outcomes"), 0);
        assert_eq!(count(&path, "durable_journal_deliveries"), 0);
        durable.close();
        let durable = open(&path);
        for n in 0..64 {
            let id = format!("op-{n}");
            assert!(matches!(
                durable
                    .write(move |tx| tx.accept(intent(fx, id.as_bytes())))
                    .await,
                Err(connect_durable::Error::Gone)
            ));
            let id = format!("op-{n}");
            assert!(matches!(
                durable
                    .write(move |tx| {
                        let mut next = intent(fx, id.as_bytes());
                        next.digest = &OTHER_DIGEST;
                        tx.accept(next)
                    })
                    .await,
                Err(connect_durable::Error::Conflict(_))
            ));
        }
        assert_eq!(
            durable
                .purge_operations(i64::MAX, 32)
                .await
                .unwrap()
                .removed,
            0
        );
        durable.close();
    }
}
