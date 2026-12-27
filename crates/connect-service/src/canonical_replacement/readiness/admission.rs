//! Same-original Ready metadata admission. Every failed owner joins and drops
//! all current proof/read custody before this bounded, grant-free retry pause.
use connect_protocol::{Error, Result};
use rvoip_uctp::v2::auth_dispatch::DispatchError;
use std::{future::Future, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(in crate::canonical_replacement) type Attempt<'a, T> =
    std::pin::Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

pub(in crate::canonical_replacement) fn authority_error(error: DispatchError) -> Error {
    match error {
        DispatchError::AuthorityBusy => {
            Error::new("authority-busy", "Ready policy admission is busy")
        }
        DispatchError::AuthorityUnavailable => {
            Error::new("authority-unavailable", "Ready authority is unavailable")
        }
        DispatchError::StorageUnavailable => Error::storage(),
        DispatchError::Capacity => {
            Error::new("capacity-exceeded", "Ready admission capacity exceeded")
        }
        _ => Error::forbidden(),
    }
}

fn temporary(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "authority-busy" | "storage-unavailable"
    )
}

/// Hold one signed Ready until its metadata can be read or its cutoff passes.
/// A busy lock waits for its holder. A failed statement names no holder, so it
/// repeats once and then waits for a commit, which shows that storage works
/// again. Waiting for any release instead would let two failing waiters wake
/// each other. At the cutoff the temporary refusal itself is returned: the
/// target must read its original operation, not treat the move as forbidden.
pub(in crate::canonical_replacement) async fn capture<T, F, Fut>(
    mut events: crate::canonical_consultation::MovementWait<'_>,
    until: Instant,
    cancellation: [&CancellationToken; 4],
    stage: &'static str,
    mut attempt: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut reported = false;
    let mut repeated = false;
    let mut refused = None;
    loop {
        if cancellation.iter().any(|t| t.is_cancelled()) {
            return Err(Error::forbidden());
        }
        if Instant::now() >= until {
            return Err(refused.unwrap_or_else(Error::forbidden));
        }
        events.arm()?;
        let result = events.turn(attempt()).await; // Join original policy/SQL owner even on cancellation.
        if cancellation.iter().any(|t| t.is_cancelled()) {
            drop(result);
            return Err(Error::forbidden());
        }
        if Instant::now() >= until {
            return Err(match result {
                Err(error) if temporary(&error) => error,
                late => {
                    drop(late);
                    Error::forbidden()
                }
            });
        }
        let error = match result {
            Ok(value) => return Ok(value),
            Err(error) if temporary(&error) => {
                if !reported {
                    crate::peer_authority::observe_unavailable(
                        "replacement-ready",
                        "connection.offer",
                        stage,
                        &error,
                    );
                    tracing::debug!(target:"connect_service::canonical_replacement", stage, code=%error.code,
                        "Original Ready awaits fresh metadata after all current guards dropped");
                    reported = true;
                }
                error
            }
            Err(error) => {
                crate::peer_authority::observe_unavailable(
                    "replacement-ready",
                    "connection.offer",
                    stage,
                    &error,
                );
                tracing::debug!(target:"connect_service::canonical_replacement",stage,code=%error.code,
                    "Original Ready metadata admission refused after its current guards dropped");
                return Err(error);
            }
        };
        let contention = error.code == "authority-busy";
        if !contention && !std::mem::replace(&mut repeated, true) {
            refused = Some(error);
            tokio::task::yield_now().await;
            continue;
        }
        tokio::select! {biased;
            _=cancellation[0].cancelled()=>return Err(Error::forbidden()),
            _=cancellation[1].cancelled()=>return Err(Error::forbidden()),
            _=cancellation[2].cancelled()=>return Err(Error::forbidden()),
            _=cancellation[3].cancelled()=>return Err(Error::forbidden()),
            _=tokio::time::sleep_until(until)=>return Err(error),
            _=events.changed(contention)=>{},
        }
        refused = Some(error);
    }
}

// Linearize the test rendezvous transition. In particular, a stale observed
// dropped phase3/7 must never overwrite its companion's resume9/10.
#[cfg(any(test, feature = "test-support"))]
fn enter_probe(
    value: &crate::canonical_media::registry_probe::RegistryProbe,
    from: usize,
    entered: usize,
) -> bool {
    value
        .compare_exchange(
            from,
            entered,
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
        )
        .is_ok()
}

#[cfg(feature = "test-support")]
pub(super) async fn probe(
    value: Option<&crate::canonical_media::registry_probe::RegistryProbe>,
    from: usize,
    entered: usize,
    released: usize,
    until: Instant,
    cancellation: [&CancellationToken; 4],
) -> Result<()> {
    use std::sync::atomic::Ordering;
    if let Some(value) = value {
        if enter_probe(value, from, entered) {
            // Only the releasing write, a cancellation or the original cutoff
            // ends this wait; the probe is armed before its value is read.
            tokio::select! {biased;
                _=cancellation[0].cancelled()=>return Err(Error::forbidden()),
                _=cancellation[1].cancelled()=>return Err(Error::forbidden()),
                _=cancellation[2].cancelled()=>return Err(Error::forbidden()),
                _=cancellation[3].cancelled()=>return Err(Error::forbidden()),
                _=tokio::time::sleep_until(until)=>return Err(Error::forbidden()),
                _=value.changed_from(entered)=>{},
            }
            if value.load(Ordering::Acquire) != released {
                return Err(Error::forbidden());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    #[derive(Debug)]
    struct Held(Arc<AtomicUsize>);
    impl Drop for Held {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    fn tokens() -> [CancellationToken; 4] {
        std::array::from_fn(|_| CancellationToken::new())
    }
    #[tokio::test]
    async fn busy_ready_metadata_drops_each_proof_before_fresh_admission_and_one_capture() {
        // Reproduce the exact stale-observation ordering without sleeps:
        // the companion publishes9/10 after our load of3/7 but BEFORE entry.
        // A plain store of entered would lose the original resume here.
        for (dropped, resume) in [(3, 9), (7, 10)] {
            let probe = crate::canonical_media::registry_probe::RegistryProbe::new(dropped);
            let observed = probe.load(Ordering::Acquire);
            probe.store(resume, Ordering::Release);
            assert!(!enter_probe(&probe, observed, observed));
            assert_eq!(probe.load(Ordering::Acquire), resume);
            probe.store(dropped, Ordering::Release);
            assert!(enter_probe(&probe, dropped, dropped));
            probe.store(resume, Ordering::Release);
            assert!(!enter_probe(&probe, dropped, dropped));
            assert_eq!(probe.load(Ordering::Acquire), resume);
        }
        // Ordinary forward transitions still enter exactly once.
        for (from, entered, released) in [(0, 1, 2), (4, 5, 6)] {
            let probe = crate::canonical_media::registry_probe::RegistryProbe::new(from);
            assert!(enter_probe(&probe, from, entered));
            assert_eq!(probe.load(Ordering::Acquire), entered);
            probe.store(released, Ordering::Release);
            assert!(!enter_probe(&probe, from, entered));
            assert_eq!(probe.load(Ordering::Acquire), released);
        }
        let t = tokens();
        let held = Arc::new(AtomicUsize::new(0));
        let calls = AtomicUsize::new(0);
        let captures = AtomicUsize::new(0);
        let original = Arc::new(());
        let original_address = Arc::as_ptr(&original);
        let proof = capture(
            crate::canonical_consultation::MovementWait::Inject(true),
            Instant::now() + Duration::from_secs(1),
            [&t[0], &t[1], &t[2], &t[3]],
            "ready-current-read",
            || async {
                assert_eq!(held.load(Ordering::SeqCst), 0);
                assert_eq!(Arc::as_ptr(&original), original_address);
                held.fetch_add(1, Ordering::SeqCst);
                let guard = Held(held.clone());
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    drop(guard);
                    Err(Error::new("authority-busy", "primary SQL held"))
                } else {
                    Ok(guard)
                }
            },
        )
        .await
        .unwrap();
        captures.fetch_add(1, Ordering::SeqCst);
        drop(proof);
        let result_calls = AtomicUsize::new(0);
        capture(
            crate::canonical_consultation::MovementWait::Inject(true),
            Instant::now() + Duration::from_secs(1),
            [&t[0], &t[1], &t[2], &t[3]],
            "ready-result-read",
            || async {
                assert_eq!(held.load(Ordering::SeqCst), 0);
                assert_eq!(captures.load(Ordering::SeqCst), 1);
                if result_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(Error::new("authority-busy", "primary SQL held"))
                } else {
                    Ok(())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(
            (
                calls.load(Ordering::SeqCst),
                result_calls.load(Ordering::SeqCst),
                captures.load(Ordering::SeqCst)
            ),
            (2, 2, 1)
        );
    }
    #[tokio::test]
    async fn permanent_and_authority_file_refusals_do_not_retry_ready() {
        for code in ["forbidden", "authority-unavailable", "conflict"] {
            let t = tokens();
            let calls = AtomicUsize::new(0);
            let result = capture(
                crate::canonical_consultation::MovementWait::Inject(true),
                Instant::now() + Duration::from_secs(1),
                [&t[0], &t[1], &t[2], &t[3]],
                "ready-current-read",
                || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err::<(), _>(Error::new(code, "permanent control"))
                },
            )
            .await;
            assert_eq!(result.unwrap_err().code, code);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        assert_eq!(
            authority_error(DispatchError::AuthorityBusy).code,
            "authority-busy"
        );
        assert_eq!(
            authority_error(DispatchError::AuthorityUnavailable).code,
            "authority-unavailable"
        );
        assert_eq!(
            authority_error(DispatchError::StorageUnavailable).code,
            "storage-unavailable"
        );
    }
    #[tokio::test(start_paused = true)]
    async fn failed_storage_repeats_once_then_waits_without_ticks_for_its_original_cutoff() {
        // Nothing commits, so no wake may repeat the read after its one repeat.
        let t = tokens();
        let calls = AtomicUsize::new(0);
        let started = Instant::now();
        let result = capture(
            crate::canonical_consultation::MovementWait::Inject(false),
            started + Duration::from_secs(7),
            [&t[0], &t[1], &t[2], &t[3]],
            "ready-current-read",
            || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(Error::storage())
            },
        )
        .await;
        assert_eq!(result.unwrap_err().code, "storage-unavailable");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(Instant::now(), started + Duration::from_secs(7));
    }
    #[tokio::test]
    async fn failed_storage_recovers_the_same_ready_after_a_later_wake() {
        let t = tokens();
        let calls = AtomicUsize::new(0);
        let value = capture(
            crate::canonical_consultation::MovementWait::Inject(true),
            Instant::now() + Duration::from_secs(1),
            [&t[0], &t[1], &t[2], &t[3]],
            "ready-result-read",
            || async {
                match calls.fetch_add(1, Ordering::SeqCst) {
                    0..=2 => Err(Error::storage()),
                    n => Ok(n),
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(value, 3);
    }
    /// Two targets whose reads fail release their own guards on every attempt.
    /// Those releases must not wake each other; a commit must wake both.
    #[tokio::test]
    async fn failing_ready_reads_never_wake_each_other_and_resume_on_a_commit() {
        use std::sync::atomic::AtomicBool;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.sqlite3");
        let store = Arc::new(connect_store::Store::initialize(&path, Default::default()).unwrap());
        let _runtime = crate::canonical_runtime::Runtime::new(store.clone()).unwrap();
        let identity = store.create_identity("commit").unwrap();
        let expiry = chrono::Utc::now().timestamp() + 60;
        let scope = connect_store::Scope::operator();
        let key = store.issue(&identity.id, scope, expiry).unwrap();
        let actor = store.authenticate(&key.token).unwrap();
        let (t, healthy, calls) = (tokens(), AtomicBool::new(false), AtomicUsize::new(0));
        let ready = |name: &'static str| {
            let (store, t, healthy, calls) = (&store, &t, &healthy, &calls);
            capture(
                crate::canonical_consultation::MovementWait::new(store),
                Instant::now() + Duration::from_secs(20),
                [&t[0], &t[1], &t[2], &t[3]],
                "ready-current-read",
                move || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let mode = connect_store::AuthorityMode::Write;
                    let own = connect_store::AuthorityScope::identity(name, mode)?;
                    drop(store.try_acquire_authority(&[own])?);
                    if healthy.load(Ordering::SeqCst) {
                        Ok(())
                    } else {
                        Err(Error::storage())
                    }
                },
            )
        };
        let mut both = std::pin::pin!(async { tokio::join!(ready("one"), ready("two")) });
        assert!(
            tokio::time::timeout(Duration::from_millis(200), both.as_mut())
                .await
                .is_err()
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            4,
            "failing reads woke each other"
        );
        healthy.store(true, Ordering::SeqCst);
        store.revoke(&actor, &key.id).unwrap();
        let (one, two) = tokio::time::timeout(Duration::from_secs(5), both)
            .await
            .expect("a commit must resume both waiting reads");
        one.unwrap();
        two.unwrap();
    }
    #[tokio::test(start_paused = true)]
    async fn busy_ready_keeps_its_temporary_refusal_at_the_original_cutoff() {
        let t = tokens();
        let calls = AtomicUsize::new(0);
        let result = capture(
            crate::canonical_consultation::MovementWait::Inject(false),
            Instant::now() + Duration::from_secs(7),
            [&t[0], &t[1], &t[2], &t[3]],
            "ready-result-read",
            || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(Error::new("authority-busy", "holder never releases"))
            },
        )
        .await;
        assert_eq!(result.unwrap_err().code, "authority-busy");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
    #[tokio::test(start_paused = true)]
    async fn an_attempt_that_is_still_busy_at_the_cutoff_stays_a_temporary_refusal() {
        let t = tokens();
        let result = capture(
            crate::canonical_consultation::MovementWait::Inject(true),
            Instant::now() + Duration::from_secs(1),
            [&t[0], &t[1], &t[2], &t[3]],
            "ready-result-read",
            || async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                Err::<(), _>(Error::new("authority-busy", "holder outlived the cutoff"))
            },
        )
        .await;
        assert_eq!(result.unwrap_err().code, "authority-busy");
    }
    #[tokio::test]
    async fn each_original_cancellation_wins_before_ready_retry_or_capture() {
        for index in 0..4 {
            let t = tokens();
            let calls = AtomicUsize::new(0);
            let result = capture(
                crate::canonical_consultation::MovementWait::Inject(true),
                Instant::now() + Duration::from_secs(1),
                [&t[0], &t[1], &t[2], &t[3]],
                "ready-current-read",
                || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    t[index].cancel();
                    Err::<(), _>(Error::new("authority-busy", "excluded"))
                },
            )
            .await;
            assert_eq!(result.unwrap_err().code, "forbidden");
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
    #[tokio::test]
    async fn fresh_ready_authority_refuses_revocation_after_busy_without_reusing_previous_proof() {
        let t = tokens();
        let calls = AtomicUsize::new(0);
        let result = capture(
            crate::canonical_consultation::MovementWait::Inject(true),
            Instant::now() + Duration::from_secs(1),
            [&t[0], &t[1], &t[2], &t[3]],
            "ready-current-read",
            || async {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err::<(), _>(Error::new("authority-busy", "original SQL excluded"))
                } else {
                    Err(Error::forbidden())
                }
            },
        )
        .await;
        assert_eq!(result.unwrap_err().code, "forbidden");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
    #[tokio::test]
    async fn original_ready_expiry_joins_and_drops_an_actual_late_positive_proof() {
        let t = tokens();
        let held = Arc::new(AtomicUsize::new(0));
        let result = capture(
            crate::canonical_consultation::MovementWait::Inject(true),
            Instant::now() + Duration::from_millis(5),
            [&t[0], &t[1], &t[2], &t[3]],
            "ready-current-read",
            || async {
                held.fetch_add(1, Ordering::SeqCst);
                let guard = Held(held.clone());
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(guard)
            },
        )
        .await;
        assert_eq!(result.unwrap_err().code, "forbidden");
        assert_eq!(held.load(Ordering::SeqCst), 0);
    }

    #[cfg(feature = "test-support")]
    #[tokio::test(start_paused = true)]
    async fn rendezvous_probe_parks_until_its_releasing_write() {
        use crate::canonical_media::registry_probe::RegistryProbe;
        use std::task::Poll;
        async fn poll_once<F: Future>(mut future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
            std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
        }
        // Prompt wake: the releasing write alone ends the park.
        let t = tokens();
        let value = RegistryProbe::new(0);
        let until = Instant::now() + Duration::from_secs(30);
        let waiting = probe(Some(&value), 0, 1, 2, until, [&t[0], &t[1], &t[2], &t[3]]);
        tokio::pin!(waiting);
        assert!(poll_once(waiting.as_mut()).await.is_pending());
        assert_eq!(value.load(Ordering::Acquire), 1);
        let released = Instant::now();
        value.store(2, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("the releasing write must wake the parked probe")
            .unwrap();
        assert_eq!(Instant::now(), released, "woken by the write, not a timer");

        // A write that lands after arming but before the next poll is kept.
        let value = RegistryProbe::new(0);
        let waiting = probe(Some(&value), 0, 1, 2, until, [&t[0], &t[1], &t[2], &t[3]]);
        tokio::pin!(waiting);
        assert!(poll_once(waiting.as_mut()).await.is_pending());
        value.store(2, Ordering::Release);
        assert!(poll_once(waiting.as_mut()).await.is_ready());

        // Cancellation ends it without a write.
        let t = tokens();
        let value = RegistryProbe::new(0);
        let waiting = probe(Some(&value), 0, 1, 2, until, [&t[0], &t[1], &t[2], &t[3]]);
        tokio::pin!(waiting);
        assert!(poll_once(waiting.as_mut()).await.is_pending());
        t[2].cancel();
        assert_eq!(waiting.await.unwrap_err().code, "forbidden");

        // Idle: nothing wakes it before the original cutoff.
        let t = tokens();
        let value = RegistryProbe::new(0);
        let started = Instant::now();
        let cutoff = started + Duration::from_secs(7);
        let result = probe(Some(&value), 0, 1, 2, cutoff, [&t[0], &t[1], &t[2], &t[3]]).await;
        assert_eq!(result.unwrap_err().code, "forbidden");
        assert_eq!(Instant::now(), cutoff);
        assert_eq!(value.load(Ordering::Acquire), 1);
    }
}
