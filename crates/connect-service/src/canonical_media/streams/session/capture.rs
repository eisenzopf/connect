//! Plan and capture sources of an already admitted signed selection. A
//! transient refusal before enrollment must not consume the media attempt.
use connect_protocol::{Error, Result};
use rvoip_core::staged_streams::metadata_release;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(super) fn current(deadline: Instant, stops: [&CancellationToken; 3]) -> Result<()> {
    if stops.iter().any(|stop| stop.is_cancelled()) || Instant::now() >= deadline {
        return Err(Error::forbidden());
    }
    Ok(())
}

/// Catalog planning and source reads share one bounded contention budget.
/// Once the plan exists, a source conflict must never select another catalog
/// revision. Neither operation enrolls readers or calls an adapter effect.
pub(super) async fn planned_sources<P, T>(
    deadline: Instant,
    stops: [&CancellationToken; 3],
    mut plan: impl FnMut() -> Result<P>,
    mut read: impl FnMut(&P) -> Result<T>,
) -> Result<(P, T)> {
    let mut pinned = None;
    let value = sources(deadline, stops, || {
        if pinned.is_none() {
            pinned = Some(plan()?);
        }
        read(pinned.as_ref().ok_or_else(Error::forbidden)?)
    })
    .await?;
    Ok((pinned.ok_or_else(Error::forbidden)?, value))
}

pub(crate) async fn sources<T>(
    deadline: Instant,
    stops: [&CancellationToken; 3],
    mut read: impl FnMut() -> Result<T>,
) -> Result<T> {
    // operation.cancel stops the registered child independently of the
    // envelope. A cancellation during either synchronous read must discard
    // even a successful result before the caller can install packet readers.
    let mut capture = || {
        current(deadline, stops)?;
        let value = read()?;
        current(deadline, stops)?;
        Ok(value)
    };
    // Several holders can follow each other closely: two people who choose
    // what to receive at the same moment each plan, check and commit over the
    // same Session state. Every refusal that names its holder waits for that
    // holder's release and reads again. The request's own deadline and its
    // stops are the only other ways out; no timer asks again.
    loop {
        let ((result, mut store), metadata) =
            metadata_release::recording(|| connect_store::Store::contended_attempt(&mut capture));
        let refusal = match result {
            // UCTP translates catalog lock contention to busy. A capacity,
            // negotiation or installation refusal without a lock witness is final.
            Err(error) if error.code == "busy" && !metadata.is_empty() => error,
            Err(error)
                if error.code == "authority-busy" && (store.blocked() || !metadata.is_empty()) =>
            {
                error
            }
            other => return other,
        };
        // No partial source reads survive this point, and no lock is held
        // across the wait. Wait only for the holder that refused the read.
        // The signed command, plan and deadline are fixed. Enrollment, plan
        // binding, adapter preparation and durable settlement all belong to
        // the caller outside this boundary.
        tokio::select! { biased;
            _ = stops[0].cancelled() => return Err(Error::forbidden()),
            _ = stops[1].cancelled() => return Err(Error::forbidden()),
            _ = stops[2].cancelled() => return Err(Error::forbidden()),
            _ = tokio::time::sleep_until(deadline) => return Err(refusal),
            _ = store.released(), if store.blocked() => {},
            _ = metadata.released(), if !metadata.is_empty() => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, time::Duration};

    #[tokio::test(start_paused = true)]
    async fn signed_plan_and_sources_share_one_release_and_keep_the_original_revision() {
        for refused_during_plan in [true, false] {
            let metadata = metadata_release::ReleaseRwLock::new(());
            let held = metadata.write().unwrap();
            let stop = CancellationToken::new();
            let plans = Cell::new(0);
            let reads = Cell::new(0);
            let work = planned_sources(
                Instant::now() + Duration::from_secs(5),
                [&stop; 3],
                || {
                    plans.set(plans.get() + 1);
                    if refused_during_plan {
                        let _guard = metadata
                            .try_read()
                            .map_err(|_| Error::new("busy", "catalog"))?;
                    }
                    Ok(plans.get())
                },
                |revision| {
                    reads.set(reads.get() + 1);
                    let _guard = metadata
                        .try_read()
                        .map_err(|_| Error::new("authority-busy", "source"))?;
                    Ok(*revision)
                },
            );
            tokio::pin!(work);
            tokio::select! { biased;
                _ = &mut work => panic!("prepared a selection before catalog release"),
                _ = std::future::ready(()) => {},
            }
            assert_eq!(plans.get(), 1);
            assert_eq!(reads.get(), if refused_during_plan { 0 } else { 1 });
            drop(held);
            let expected = if refused_during_plan { 2 } else { 1 };
            assert_eq!(work.await.unwrap(), (expected, expected));
            assert_eq!(plans.get(), expected);
            assert_eq!(reads.get(), if refused_during_plan { 1 } else { 2 });
        }
    }

    #[tokio::test(start_paused = true)]
    async fn signed_plan_never_retries_unowned_busy_or_a_changed_revision() {
        let stop = CancellationToken::new();
        let calls = Cell::new(0);
        for code in ["busy", "conflict", "forbidden"] {
            let refused = planned_sources(
                Instant::now() + Duration::from_secs(5),
                [&stop; 3],
                || {
                    calls.set(calls.get() + 1);
                    Err::<(), _>(Error::new(code, "planner refused"))
                },
                |_| -> Result<()> { panic!("enrolled a refused catalog") },
            )
            .await
            .unwrap_err();
            assert_eq!(refused.code, code);
        }
        assert_eq!(calls.get(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn source_capture_cancelled_during_either_successful_read_never_enrolls() {
        for retry in [false, true] {
            for cancelled in 0..3 {
                let runtime = CancellationToken::new();
                let physical = CancellationToken::new();
                let envelope = CancellationToken::new();
                let registered = envelope.child_token();
                let stops = [&runtime, &physical, &registered];
                let metadata = metadata_release::ReleaseRwLock::new(());
                let held = retry.then(|| metadata.write().unwrap());
                let reads = Cell::new(0);
                let enrolled = Cell::new(false);
                let deadline = Instant::now() + Duration::from_secs(5);
                let work = sources(deadline, stops, || {
                    reads.set(reads.get() + 1);
                    let _guard = metadata
                        .try_read()
                        .map_err(|_| Error::new("authority-busy", "source metadata"))?;
                    stops[cancelled].cancel();
                    Ok(())
                });
                tokio::pin!(work);
                if retry {
                    tokio::select! { biased;
                        _ = &mut work => panic!("capture finished before metadata release"),
                        _ = std::future::ready(()) => {},
                    }
                    assert_eq!(reads.get(), 1);
                    drop(held);
                }
                let result = work.await.map(|()| enrolled.set(true));
                assert_eq!(result.unwrap_err().code, "forbidden");
                assert_eq!(reads.get(), if retry { 2 } else { 1 });
                assert!(!envelope.is_cancelled());
                assert!(!enrolled.get());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn source_capture_waits_for_its_metadata_holder_and_preserves_the_next_refusal() {
        let metadata = metadata_release::ReleaseRwLock::new(());
        let held = metadata.write().unwrap();
        let stop = CancellationToken::new();
        let calls = Cell::new(0);
        let capture = sources(Instant::now() + Duration::from_secs(5), [&stop; 3], || {
            calls.set(calls.get() + 1);
            let _guard = metadata
                .try_read()
                .map_err(|_| Error::new("authority-busy", "source metadata"))?;
            // Authority was withdrawn before the fresh read.
            Err::<(), _>(Error::forbidden())
        });
        tokio::pin!(capture);
        tokio::select! { biased;
            _ = &mut capture => panic!("capture finished under a contended lock"),
            _ = tokio::time::sleep(Duration::from_secs(2)) => {},
        }
        assert_eq!(calls.get(), 1);
        drop(held);
        assert_eq!(capture.await.unwrap_err().code, "forbidden");
        assert_eq!(calls.get(), 2);
    }

    #[tokio::test]
    async fn source_capture_waits_for_store_and_never_retries_unmarked_busy() {
        use connect_store::{AuthorityMode, AuthorityScope, Store};
        let tmp = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&tmp.path().join("scene.sqlite"), Default::default()).unwrap();
        let scope = |mode| AuthorityScope::identity("source-owner", mode).unwrap();
        let held = store
            .try_acquire_authority(&[scope(AuthorityMode::Write)])
            .unwrap();
        let stop = CancellationToken::new();
        let mut calls = 0;
        let deadline = Instant::now() + Duration::from_secs(5);
        {
            let work = sources(deadline, [&stop; 3], || {
                calls += 1;
                store
                    .try_acquire_authority(&[scope(AuthorityMode::Read)])
                    .map(drop)
            });
            tokio::pin!(work);
            tokio::select! { biased;
                _ = &mut work => panic!("capture finished while the source was excluded"),
                _ = std::future::ready(()) => {},
            }
            drop(held);
            work.await.unwrap();
        }
        assert_eq!(calls, 2);
        let refused = sources(deadline, [&stop; 3], || {
            calls += 1;
            Err::<(), _>(Error::new("authority-busy", "no owner"))
        })
        .await
        .unwrap_err();
        assert_eq!(refused.code, "authority-busy");
        assert_eq!(calls, 3);
    }

    // Two people choose what to receive at the same moment: the catalog is
    // held while the first read plans, and the source metadata is held when
    // the read is repeated. Both holders let go within the request's time.
    #[tokio::test(start_paused = true)]
    async fn source_capture_waits_for_each_holder_that_follows_the_last() {
        let catalog = metadata_release::ReleaseRwLock::new(());
        let source = metadata_release::ReleaseRwLock::new(());
        let catalog_held = catalog.write().unwrap();
        let stop = CancellationToken::new();
        let calls = Cell::new(0);
        let work = sources(Instant::now() + Duration::from_secs(5), [&stop; 3], || {
            calls.set(calls.get() + 1);
            let _catalog = catalog
                .try_read()
                .map_err(|_| Error::new("authority-busy", "catalog"))?;
            let _source = source
                .try_read()
                .map_err(|_| Error::new("authority-busy", "source metadata"))?;
            Ok(calls.get())
        });
        tokio::pin!(work);
        tokio::select! { biased;
            _ = &mut work => panic!("capture finished under the catalog's holder"),
            _ = std::future::ready(()) => {},
        }
        assert_eq!(calls.get(), 1);
        // The next holder takes the source metadata before the first lets go.
        let source_held = source.write().unwrap();
        drop(catalog_held);
        tokio::select! { biased;
            result = &mut work => panic!("capture ended under the second holder: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(1)) => {},
        }
        assert_eq!(calls.get(), 2);
        drop(source_held);
        assert_eq!(work.await.unwrap(), 3);
        // Nothing asked again on a timer while a holder was known.
        assert_eq!(calls.get(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn source_capture_respects_original_deadline_and_cancellation() {
        for cancel in [false, true] {
            let stop = CancellationToken::new();
            let metadata = metadata_release::ReleaseRwLock::new(());
            let _held = metadata.write().unwrap();
            let calls = Cell::new(0);
            let deadline = Instant::now() + Duration::from_secs(5);
            let work = sources(deadline, [&stop; 3], || {
                calls.set(calls.get() + 1);
                metadata
                    .try_read()
                    .map(drop)
                    .map_err(|_| Error::new("authority-busy", "source metadata"))
            });
            tokio::pin!(work);
            tokio::select! { biased;
                _ = &mut work => panic!("capture finished before release"),
                _ = std::future::ready(()) => {},
            }
            if cancel {
                stop.cancel();
            }
            let expected = if cancel {
                "forbidden"
            } else {
                "authority-busy"
            };
            assert_eq!(work.await.unwrap_err().code, expected);
            assert_eq!(calls.get(), 1);
        }
    }
}
