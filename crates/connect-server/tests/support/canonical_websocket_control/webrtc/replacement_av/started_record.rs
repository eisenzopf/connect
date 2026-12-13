//! Real post-activation metadata contention, never a fabricated media result.
use super::*;
use futures_util::FutureExt;
use std::{
    panic::AssertUnwindSafe,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::sync::oneshot;

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
async fn reached(
    probe: &AtomicUsize,
    expected: usize,
    until: tokio::time::Instant,
) -> TestResult<()> {
    loop {
        let actual = probe.load(Ordering::Acquire);
        if actual == expected {
            return Ok(());
        }
        if actual > expected || tokio::time::Instant::now() >= until {
            return Err(format!(
                "same Start receipt rendezvous expected={expected} actual={actual}"
            )
            .into());
        }
        tokio::time::sleep_until(until.min(tokio::time::Instant::now() + Duration::from_millis(1)))
            .await;
    }
}

/// E-e: the owner's start facts for the replace: (begun, started,
/// uncertain, media phases recorded). Was the Store start step and effect.
fn start_facts(f: &Fixture, operation: &str) -> (usize, usize, usize, usize) {
    let Some(owner) = f.server.service.replace_owner_for_test(operation) else {
        return (0, 0, 0, 0);
    };
    let count = |name: &str| {
        owner
            .phases
            .iter()
            .filter(|p| p.split(|c: char| !c.is_alphanumeric()).next() == Some(name))
            .count()
    };
    (
        count("StartBegun"),
        count("Started"),
        count("StartUncertain"),
        count("MediaPhaseRecorded"),
    )
}

pub(super) async fn settle_under_real_sql_exclusion(
    f: &Fixture,
    operation: &str,
    probe: Arc<AtomicUsize>,
    until: tokio::time::Instant,
) -> TestResult<()> {
    let mut release = None;
    let mut worker = None;
    let observed=AssertUnwindSafe(async {
        reached(&probe,1,until).await?;
        // E-e: one start begun (attempt 1, submitting, no observation) is the
        // owner's StartBegun once with no Started and no uncertainty.
        let before = start_facts(f, operation);
        assert_eq!((before.0, before.1, before.2), (1, 0, 0));
        assert_eq!(before.3,0,"no private preparation before recorded Start");
        let store=f.server.store.clone();
        let(entered_tx,entered_rx)=oneshot::channel();
        let(release_tx,release_rx)=oneshot::channel();
        release=Some(release_tx);
        worker=Some(tokio::task::spawn_blocking(move ||store.with_primary_sql_held_for_test(|| {
            let _=entered_tx.send(());
            let _=release_rx.blocking_recv();
        })));
        tokio::time::timeout_at(until,entered_rx).await??;
        probe.store(2,Ordering::Release);
        // This transition is emitted only by the ACTUAL failed Store capture
        // after its original blocking owner returned and released all guards.
        reached(&probe,3,until).await?;
        release.take().unwrap().send(()).map_err(|_|"original SQL owner already ended")?;
        worker.take().unwrap().await??;
        reached(&probe,4,until).await?;
        // E-e: the same single begin (not a second attempt) settled: one
        // StartBegun, one Started, no uncertainty.
        let after = start_facts(f, operation);
        assert_eq!((after.0, after.1, after.2), (1, 1, 0));
        assert!(tokio::time::Instant::now()<until);
        Ok::<(),Box<dyn std::error::Error+Send+Sync>>(())
    }).catch_unwind().await;
    // No failure can leave primary SQL held or detach its original worker.
    drop(release.take());
    if let Some(worker) = worker.take() {
        worker.await??;
    }
    observed.map_err(|_| "actual captured Start assertion panicked")?
}

/// Both hooks run AFTER fresh policy admission and before the exact chosen SQL
/// boundary. The only retained blocker is the REAL original primary SQL owner.
pub(super) async fn settle_before_start_under_real_sql_exclusion(
    f: &Fixture,
    _cid: &str,
    operation: &str,
    probe: Arc<AtomicUsize>,
    until: tokio::time::Instant,
) -> TestResult<()> {
    let mut release = None;
    let mut worker = None;
    let observed=AssertUnwindSafe(async {
        reached(&probe,1,until).await?;
        let starts = start_facts(f, operation).0;
        assert_eq!(starts,0);
        let store=f.server.store.clone();
        let(entered_tx,entered_rx)=oneshot::channel();let(release_tx,release_rx)=oneshot::channel();
        release=Some(release_tx);
        worker=Some(tokio::task::spawn_blocking(move ||store.with_primary_sql_held_for_test(|| {
            let _=entered_tx.send(());let _=release_rx.blocking_recv();
        })));
        tokio::time::timeout_at(until,entered_rx).await??;
        probe.store(2,Ordering::Release);reached(&probe,3,until).await?;
        // Production's test-only phase3 is emitted only after its exact
        // original/reply AND fresh command scope-set Weak probes observed live
        // custody and then observed zero surviving aliases after joined SQL.
        // A healthy old/retained media publication has an independent scope
        // set and stays admitted; global exclusive-file availability cannot
        // distinguish that valid authority from a leaked command alias.
        assert_eq!(probe.load(Ordering::Acquire),3,"exact invocation custody released without revoking healthy media");
        let starts = start_facts(f, operation).0;
        assert_eq!(starts,0,"no original Start transaction/effect before successful SQL admission");
        release.take().unwrap().send(()).map_err(|_|"original SQL owner already ended")?;
        worker.take().unwrap().await??;reached(&probe,4,until).await?;
        // E-e: one start, attempt 1, generation 1 = one StartBegun, no
        // uncertainty (a retry or resubmission follows only uncertainty).
        let counts = start_facts(f, operation);
        assert_eq!((counts.0, counts.2),(1,0));assert!(tokio::time::Instant::now()<until);
        Ok::<(),Box<dyn std::error::Error+Send+Sync>>(())
    }).catch_unwind().await;
    drop(release.take());
    if let Some(worker) = worker.take() {
        worker.await??;
    }
    observed.map_err(|_| "actual original RTC preStart assertion panicked")?
}
