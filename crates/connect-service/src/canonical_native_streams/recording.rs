//! Settle an observed physical result without repeating the engine action.
use super::*;
use crate::canonical_consultation::MovementWait;

/// Original engine outcome retained by the same control worker after command
/// readers leave. Recording these values can never invoke the engine again.
pub(crate) enum CapturedStreamOutcome {
    Committed(connect_store::NativeStreamCommitted),
    NoEffect(connect_store::NativeStreamNoEffect),
    Uncertain(connect_store::NativeStreamLease),
}
impl CapturedStreamOutcome {
    pub(crate) fn record(
        &self,
        store: &connect_store::Store,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        match self {
            Self::Committed(receipt) => store.complete_native_stream(receipt),
            Self::NoEffect(receipt) => store.record_native_stream_without_effect(receipt),
            Self::Uncertain(lease) => store.native_stream_attempt_uncertain(lease),
        }
    }
}

impl CapturedStreamOutcome {
    /// Called only after original command readers leave. Retains the same
    /// captured outcome in its original worker; never runs another media effect.
    pub(crate) async fn settle(
        &self,
        store: &connect_store::Store,
        stop: &tokio_util::sync::CancellationToken,
    ) -> bool {
        self.settled(store, stop).await.is_some()
    }
    /// The same settlement, returning the record it wrote. `None` leaves the
    /// started command to the Store's own recovery, which marks it unknown.
    pub(crate) async fn settled(
        &self,
        store: &connect_store::Store,
        stop: &tokio_util::sync::CancellationToken,
    ) -> Option<connect_protocol::transitions::OperationRecord> {
        settle_stream_recording(MovementWait::new(store), stop, || self.record(store)).await
    }
}
pub(crate) fn stream_recording_retryable(error: &Error) -> bool {
    // These failures leave the same historical receipt unrecorded.
    matches!(
        error.code.as_str(),
        "authority-busy" | "storage-unavailable" | "capacity-exceeded"
    )
}

pub(super) async fn settle_completed_native_end(
    mut receipt: connect_store::NativeStreamCommitted,
    store: &Arc<connect_store::Store>,
    stop: &tokio_util::sync::CancellationToken,
) -> bool {
    let mut events = MovementWait::new(store);
    while !stop.is_cancelled() {
        if events.arm().is_err() {
            return false;
        }
        // This short fair wait is used only after the physical connection has
        // ended. Do not run it on the async media/control executor or retain
        // the initiating authorized envelope while waiting for its writer.
        let wait = connect_store::AuthorityWait::new(Duration::from_millis(10));
        let blocking_wait = wait.clone();
        let store = store.clone();
        let scope = events.release_scope();
        let mut original = crate::runtime_retention::spawn_blocking(
            crate::runtime_retention::Kind::NativeRetirement,
            move || {
                crate::canonical_consultation::in_scope(scope, || {
                    let outcome = store.complete_native_end_with_wait(&receipt, &blocking_wait);
                    (receipt, outcome)
                })
            },
        );
        let completed = tokio::select! {
            result = &mut original => result,
            _ = stop.cancelled() => {
                wait.cancel();
                // The original owner's stop still joins the current Store call.
                let _ = original.await;
                return false;
            }
        };
        let Ok((original_receipt, outcome)) = completed else {
            return false;
        };
        receipt = original_receipt;
        match outcome {
            Ok(_) => return true,
            Err(error) if stream_recording_retryable(&error) => {}
            Err(error) => {
                tracing::debug!(code = %error.code, "Original physical end recording refused permanently");
                return false;
            }
        }
        tokio::select! {
            _ = stop.cancelled() => return false,
            _ = events.changed(true) => {},
        }
    }
    false
}

async fn settle_stream_recording<T>(
    mut events: MovementWait<'_>,
    stop: &tokio_util::sync::CancellationToken,
    mut record: impl FnMut() -> Result<T>,
) -> Option<T> {
    loop {
        if stop.is_cancelled() {
            return None;
        }
        if events.arm().is_err() {
            return None;
        }
        // A BEGIN lost to a Session journal turn waits for that turn.
        let mut turn = connect_store::NativeRecoveryWait::default();
        match events.turn_sync(|| turn.recording(&mut record)) {
            Ok(saved) => return Some(saved),
            Err(error) if stream_recording_retryable(&error) => {}
            Err(error) => {
                tracing::debug!(code=%error.code, "Original stream outcome recording refused permanently");
                return None;
            }
        }
        tokio::select! { biased;
            _ = stop.cancelled() => return None,
            _ = turn.released(), if turn.blocked() => {},
            _ = events.changed(true) => {},
        }
    }
}

#[cfg(test)]
mod outcome_recording_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_util::sync::CancellationToken;

    /// The current holder can be a task queued on the recorder's own
    /// executor thread, such as the dispatcher about to send this command's
    /// reply. A recorder woken by its own releases never lets it run.
    #[tokio::test]
    async fn contended_recording_parks_so_a_holder_on_the_same_executor_can_release() {
        use connect_store::{AuthorityMode, AuthorityScope};
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(
            connect_store::Store::initialize(
                &directory.path().join("state.sqlite3"),
                Default::default(),
            )
            .unwrap(),
        );
        let _runtime = Runtime::new(store.clone()).unwrap();
        let scope = |name| AuthorityScope::identity(name, AuthorityMode::Write).unwrap();
        let held = store.try_acquire_authority(&[scope("shared")]).unwrap();
        let stop = CancellationToken::new();
        let mut attempts = 0;
        let record = settle_stream_recording(MovementWait::new(&store), &stop, || {
            attempts += 1;
            if attempts > 100 {
                return Err(Error::new("conflict", "The recorder never parked"));
            }
            drop(store.try_acquire_authority(&[scope("own")])?);
            store.try_acquire_authority(&[scope("shared")]).map(drop)
        });
        // Polled by the same task, so it runs only once the recorder parks.
        let holder = async move { drop(held) };
        let (recorded, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(biased; record, holder)
        })
        .await
        .expect("the holder's release did not wake the recorder");
        assert!(
            recorded.is_some(),
            "recording spun on its own lock releases"
        );
        assert_eq!(attempts, 2);
    }

    /// A recording that lost its BEGIN to a Session journal turn waits for
    /// the end of that turn, also when the turn ended before the wait began.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_begin_lost_to_a_journal_turn_waits_for_the_end_of_that_turn() {
        for early in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let store = Arc::new(
                connect_store::Store::initialize(
                    &directory.path().join("state.sqlite3"),
                    Default::default(),
                )
                .unwrap(),
            );
            let runtime = Runtime::new(store.clone()).unwrap();
            // The runtime has bound its own Session writer.
            let writer = runtime.durable.clone();
            let (entered, running) = tokio::sync::oneshot::channel();
            let (release, hold) = std::sync::mpsc::channel::<()>();
            let job = writer
                .try_write(move |_| {
                    entered.send(()).unwrap();
                    hold.recv_timeout(Duration::from_secs(10)).unwrap();
                    Ok(())
                })
                .unwrap();
            running.await.unwrap();
            let stop = CancellationToken::new();
            let mut attempts = 0;
            let mut early_release = early.then(|| release.clone());
            let record = settle_stream_recording(MovementWait::new(&store), &stop, || {
                attempts += 1;
                let result = store.begin_recording_for_test();
                if let Some(release) = early_release.take() {
                    assert_eq!(result.as_ref().unwrap_err().code, "authority-busy");
                    release.send(()).unwrap();
                }
                result
            });
            let holder = async {
                for _ in 0..16 {
                    tokio::task::yield_now().await;
                }
                let _ = release.send(());
            };
            let (recorded, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(biased; record, holder)
            })
            .await
            .unwrap_or_else(|_| panic!("early {early}: the turn's end did not wake it"));
            assert!(recorded.is_some(), "early {early}");
            assert!(attempts <= 4, "early {early}: {attempts} attempts");
            assert!(job.wait().await.is_ok());
        }
    }

    #[tokio::test]
    async fn temporary_recording_failures_keep_one_original_capture_until_success() {
        struct Capture(Arc<AtomicUsize>);
        impl Drop for Capture {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicUsize::new(0));
        let capture = Capture(dropped.clone());
        let original = &capture as *const Capture;
        let stop = CancellationToken::new();
        let mut calls = 0;
        assert!(
            settle_stream_recording(MovementWait::Inject(true), &stop, || {
                assert_eq!(&capture as *const Capture, original);
                assert_eq!(dropped.load(Ordering::SeqCst), 0);
                calls += 1;
                match calls {
                    1 => Err(Error::new(
                        "authority-busy",
                        "Original reply still holds Read",
                    )),
                    2 => Err(Error::storage()),
                    3 => Err(Error::new(
                        "capacity-exceeded",
                        "Durable operation journal capacity exceeded",
                    )),
                    _ => Ok(()),
                }
            })
            .await
            .is_some()
        );
        assert_eq!(calls, 4);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        drop(capture);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn permanent_recording_conflict_does_not_keep_an_idle_worker() {
        let stop = CancellationToken::new();
        let mut calls = 0;
        assert!(
            settle_stream_recording(MovementWait::Inject(true), &stop, || -> Result<()> {
                calls += 1;
                Err(Error::new(
                    "conflict",
                    "Original receipt cannot be recorded",
                ))
            })
            .await
            .is_none()
        );
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn runtime_stop_during_temporary_recording_does_not_start_another_attempt() {
        for code in ["authority-busy", "capacity-exceeded"] {
            let stop = CancellationToken::new();
            let mut calls = 0;
            assert!(settle_stream_recording(
                MovementWait::Inject(true),
                &stop,
                || -> Result<()> {
                    calls += 1;
                    stop.cancel();
                    Err(Error::new(
                        code,
                        "Original metadata recording is temporarily unavailable",
                    ))
                }
            )
            .await
            .is_none());
            assert_eq!(calls, 1, "{code}");
        }
    }
}
