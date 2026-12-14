//! Join activation and physical teardown without detaching an in-flight
//! start or polling a dormant start after withdrawal.
use std::future::{poll_fn, Future};

pub(super) async fn submit<T>(
    start: impl Future<Output = T>,
    withdrawn: impl Future<Output = ()>,
    teardown: impl Future<Output = bool>,
) -> Result<T, bool> {
    tokio::pin!(start);
    let mut started = false;
    tokio::select! {
        biased;
        _ = withdrawn => {}
        submitted = poll_fn(|cx| {
            started = true;
            start.as_mut().poll(cx)
        }) => return Ok(submitted),
    }
    if !started {
        return Err(teardown.await);
    }
    let (gone, _) = tokio::join!(teardown, &mut start);
    Err(gone)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{pending, ready};
    use std::task::{Context, Poll, Waker};
    use tokio::sync::oneshot;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn withdrawal_ready_before_first_poll_releases_without_submitting() {
        let dormant = async { panic!("activation was polled after withdrawal") };
        let result: Result<(), _> = submit(dormant, ready(()), ready(true)).await;
        assert_eq!(result, Err(true));
        let live = submit(ready(42), pending(), async {
            panic!("successful start was torn down")
        })
        .await;
        assert_eq!(live, Ok(42));
    }

    #[tokio::test]
    async fn both_orders_join_the_started_call_and_never_publish_a_late_success() {
        for cleanup_first in [false, true] {
            for gone in [false, true] {
                let stop = CancellationToken::new();
                let (answer, started) = oneshot::channel();
                let (ended, cleanup) = oneshot::channel();
                let mut join = std::pin::pin!(submit(
                    async { started.await.unwrap() },
                    stop.cancelled(),
                    async { cleanup.await.unwrap() }
                ));
                let mut cx = Context::from_waker(Waker::noop());
                assert!(join.as_mut().poll(&mut cx).is_pending());
                stop.cancel();
                if cleanup_first {
                    ended.send(gone).unwrap();
                    assert!(join.as_mut().poll(&mut cx).is_pending());
                    answer.send(42).unwrap();
                } else {
                    answer.send(42).unwrap();
                    assert!(join.as_mut().poll(&mut cx).is_pending());
                    ended.send(gone).unwrap();
                }
                assert_eq!(join.as_mut().poll(&mut cx), Poll::Ready(Err(gone)));
            }
        }
    }
}
