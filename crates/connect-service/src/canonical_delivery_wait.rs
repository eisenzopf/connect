//! Queue publication wakes idle readers. A queued hint can also wait on the
//! original guard of its own source or target, without holding either guard.
use crate::back_reference::Work;
use rvoip_uctp::v2::auth_dispatch::DispatchError;
use std::{future::Future, task::Poll};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub(crate) enum Delivery<T> {
    Ready(T),
    Wait,
    Blocked(Releases),
}

/// Only queued items with a currently held original guard register here.
/// Listen to all of them, so a single slow adapter cannot hide a ready peer.
#[derive(Default)]
pub(crate) struct Releases(Vec<Work<'static, ()>>);

impl Releases {
    pub(crate) fn push(&mut self, wake: impl Future<Output = ()> + Send + 'static) {
        self.0.push(Box::pin(wake));
    }

    pub(crate) fn waiting<T>(self) -> Delivery<T> {
        if self.0.is_empty() {
            Delivery::Wait
        } else {
            Delivery::Blocked(self)
        }
    }

    async fn first(mut self) {
        std::future::poll_fn(|cx| {
            if self
                .0
                .iter_mut()
                .any(|wake| wake.as_mut().poll(cx).is_ready())
            {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

/// The reliable writer or publication caller enforces its original deadline.
/// A refusal by this Store arms the exact holder. A failed statement or a
/// refusal without an observable holder must finish the attempt immediately.
pub(crate) async fn with_release<T>(
    store: &connect_store::Store,
    stop: &CancellationToken,
    physical: &CancellationToken,
    mut attempt: impl FnMut() -> connect_protocol::Result<T>,
) -> Result<T, DispatchError> {
    loop {
        if stop.is_cancelled() || physical.is_cancelled() {
            return Err(DispatchError::Closed);
        }
        let scope = store.release_scope();
        match scope.enter(&mut attempt) {
            Ok(value) => return Ok(value),
            Err(error) => match error.code.as_str() {
                "authority-busy" if scope.refused() => {}
                "authority-busy" => return Err(DispatchError::AuthorityBusy),
                "storage-unavailable" => return Err(DispatchError::StorageUnavailable),
                "capacity-exceeded" => return Err(DispatchError::Capacity),
                _ => return Err(DispatchError::Authority),
            },
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(DispatchError::Closed),
            _ = physical.cancelled() => return Err(DispatchError::Closed),
            _ = scope.busy() => {}
        }
    }
}

pub(crate) async fn next<T, E>(
    changed: &Notify,
    stop: &CancellationToken,
    mut inspect: impl FnMut() -> Result<Delivery<T>, E>,
) -> Result<Option<T>, E> {
    loop {
        if stop.is_cancelled() {
            return Ok(None);
        }
        // Enqueue and receipt completion both use notify_waiters. Register
        // before inspecting so neither can be missed across a lock release.
        let wake = changed.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        match inspect()? {
            Delivery::Ready(item) => return Ok(Some(item)),
            Delivery::Wait => tokio::select! {
                _ = &mut wake => {},
                _ = stop.cancelled() => return Ok(None),
            },
            Delivery::Blocked(releases) => tokio::select! {
                _ = &mut wake => {},
                _ = stop.cancelled() => return Ok(None),
                _ = releases.first() => {},
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, time::Duration};

    #[tokio::test]
    async fn no_timer_reads_on_idle_or_outstanding_receipt_and_shutdown_wakes_both() {
        let changed = Notify::new();
        let stop = CancellationToken::new();
        let inspected = Cell::new(0);
        let read = || {
            inspected.set(inspected.get() + 1);
            Ok::<_, ()>(Delivery::<()>::Wait)
        };
        let mut pending = std::pin::pin!(next(&changed, &stop, read));
        assert!(
            tokio::time::timeout(Duration::from_millis(45), &mut pending)
                .await
                .is_err()
        );
        assert_eq!(inspected.get(), 1);
        stop.cancel();
        assert_eq!(pending.await, Ok(None));
    }

    #[tokio::test]
    async fn completion_during_inspection_and_retry_before_readiness_are_not_lost() {
        let changed = Notify::new();
        let stop = CancellationToken::new();
        let mut calls = 0;
        let result = next(&changed, &stop, || {
            calls += 1;
            Ok::<_, ()>(match calls {
                1 => {
                    changed.notify_waiters();
                    Delivery::Wait
                }
                2 => {
                    let signal = CancellationToken::new();
                    let mut releases = Releases::default();
                    releases.push(signal.clone().cancelled_owned());
                    // The guard drops after the readiness read but before the
                    // first poll of its waiter. No notification is lost.
                    signal.cancel();
                    releases.waiting()
                }
                _ => Delivery::Ready(7),
            })
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), result)
                .await
                .unwrap(),
            Ok(Some(7))
        );
        assert_eq!(calls, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_initial_guard_has_no_tick_and_a_second_release_is_independent() {
        let changed = Notify::new();
        let stop = CancellationToken::new();
        let first = CancellationToken::new();
        let second = CancellationToken::new();
        let calls = Cell::new(0);
        let mut pending = std::pin::pin!(next(&changed, &stop, || {
            calls.set(calls.get() + 1);
            if second.is_cancelled() {
                return Ok::<_, ()>(Delivery::Ready(11));
            }
            let mut releases = Releases::default();
            releases.push(first.clone().cancelled_owned());
            releases.push(second.clone().cancelled_owned());
            Ok(releases.waiting())
        }));
        assert!(tokio::time::timeout(Duration::from_secs(2), &mut pending)
            .await
            .is_err());
        assert_eq!(calls.get(), 1);
        let at = tokio::time::Instant::now();
        second.cancel();
        assert_eq!(pending.await, Ok(Some(11)));
        assert_eq!(tokio::time::Instant::now(), at);
        assert_eq!(calls.get(), 2);
        assert!(!first.is_cancelled());
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_precedes_an_already_released_guard() {
        let changed = Notify::new();
        let stop = CancellationToken::new();
        let guard = CancellationToken::new();
        let mut pending = std::pin::pin!(next(&changed, &stop, || {
            let mut releases = Releases::default();
            assert!(!guard.is_cancelled(), "readiness rechecked after stop");
            releases.push(guard.clone().cancelled_owned());
            Ok::<Delivery<()>, ()>(releases.waiting())
        }));
        assert!(tokio::time::timeout(Duration::from_secs(1), &mut pending)
            .await
            .is_err());
        guard.cancel();
        stop.cancel();
        assert_eq!(pending.await, Ok(None));
    }

    #[tokio::test(start_paused = true)]
    async fn unowned_busy_or_failed_storage_cannot_renew_a_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let store = connect_store::Store::initialize(
            &dir.path().join("delivery.sqlite3"),
            Default::default(),
        )
        .unwrap();
        let stop = CancellationToken::new();
        let physical = CancellationToken::new();
        let started = tokio::time::Instant::now();
        let mut calls = 0;
        for (error, expected) in [
            (
                connect_protocol::Error::new("authority-busy", "no local holder"),
                DispatchError::AuthorityBusy,
            ),
            (
                connect_protocol::Error::storage(),
                DispatchError::StorageUnavailable,
            ),
            (
                connect_protocol::Error::forbidden(),
                DispatchError::Authority,
            ),
        ] {
            let result = with_release::<()>(&store, &stop, &physical, || {
                calls += 1;
                Err(error.clone())
            })
            .await;
            assert_eq!(result, Err(expected));
        }
        physical.cancel();
        assert_eq!(
            with_release::<()>(&store, &stop, &physical, || panic!("retired")).await,
            Err(DispatchError::Closed)
        );
        assert_eq!(calls, 3);
        assert_eq!(tokio::time::Instant::now(), started);
    }

    #[tokio::test]
    async fn a_ready_item_and_a_failed_reader_return_immediately() {
        let changed = Notify::new();
        let stop = CancellationToken::new();
        assert_eq!(
            next(&changed, &stop, || Ok::<_, ()>(Delivery::Ready(1))).await,
            Ok(Some(1))
        );
        assert_eq!(
            next(&changed, &stop, || Err::<Delivery<()>, _>("broken")).await,
            Err("broken")
        );
    }
}
