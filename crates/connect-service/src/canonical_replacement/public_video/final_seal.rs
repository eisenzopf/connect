use connect_protocol::{Error, Result};
use std::{future::Future, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Core returns None only after confirming the exact incumbent is completely
/// restored and unpublished. Each attempt holds and drops its own fresh grants.
/// Every other error, including an uncertain or invalid final picture, is terminal.
pub(super) async fn finish<F, Fut>(
    stop: &CancellationToken,
    cancel: &CancellationToken,
    deadline: Instant,
    mut attempt: F,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<()>>>,
{
    loop {
        if stop.is_cancelled() || cancel.is_cancelled() {
            return Err(Error::forbidden());
        }
        if Instant::now() >= deadline {
            return Err(Error::new(
                "expired",
                "Original final video seal deadline elapsed",
            ));
        }
        if attempt().await?.is_some() {
            return Ok(());
        }
        tokio::select! { biased;
            _ = stop.cancelled() => return Err(Error::forbidden()),
            _ = cancel.cancelled() => return Err(Error::forbidden()),
            _ = tokio::time::sleep_until(deadline.min(Instant::now() + Duration::from_millis(2))) => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[tokio::test]
    async fn only_restored_original_can_obtain_another_fresh_grant() {
        let stop = CancellationToken::new();
        let cancel = CancellationToken::new();
        let calls = Cell::new(0);
        finish(
            &stop,
            &cancel,
            Instant::now() + Duration::from_secs(1),
            || async {
                calls.set(calls.get() + 1);
                Ok((calls.get() == 2).then_some(()))
            },
        )
        .await
        .unwrap();
        assert_eq!(calls.get(), 2);
        calls.set(0);
        let failed = finish(
            &stop,
            &cancel,
            Instant::now() + Duration::from_secs(1),
            || async {
                calls.set(calls.get() + 1);
                Err(Error::new(
                    "authority-busy",
                    "A failure with uncertain physical effect",
                ))
            },
        )
        .await
        .unwrap_err();
        assert_eq!(failed.code, "authority-busy");
        assert_eq!(calls.get(), 1);
    }

    #[tokio::test]
    async fn cancellation_and_original_expiry_stop_unpublished_attempts() {
        let stop = CancellationToken::new();
        let cancel = CancellationToken::new();
        let calls = Cell::new(0);
        assert!(finish(
            &stop,
            &cancel,
            Instant::now() + Duration::from_secs(1),
            || async {
                calls.set(calls.get() + 1);
                cancel.cancel();
                Ok(None)
            }
        )
        .await
        .is_err());
        assert_eq!(calls.get(), 1);
        let cancel = CancellationToken::new();
        let expired = finish(&stop, &cancel, Instant::now(), || async {
            panic!("expired root must acquire no fresh grant")
        })
        .await
        .unwrap_err();
        assert_eq!(expired.code, "expired");
    }
}
