//! Wait for a delivery or a receipt without a timer on every idle peer.
//! Only an item queued before its adapter is ready needs a timed recheck.
use std::time::Duration;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

pub(crate) enum Delivery<T> {
    Ready(T),
    Wait,
    Recheck(Duration),
}

pub(crate) async fn next<T, E>(
    changed: &Notify,
    stop: &CancellationToken,
    mut inspect: impl FnMut() -> Result<Delivery<T>, E>,
) -> Result<Option<T>, E> {
    loop {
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
            Delivery::Recheck(delay) => tokio::select! {
                _ = &mut wake => {},
                _ = stop.cancelled() => return Ok(None),
                _ = tokio::time::sleep(delay) => {},
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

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
                2 => Delivery::Recheck(Duration::from_millis(1)),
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
