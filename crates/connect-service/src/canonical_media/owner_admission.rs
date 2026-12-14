//! Admission may race lifetime publication for the incumbent pair. Wait
//! only before acceptance, with no Session turn, writer or media grant
//! held here. A notification permits another check, never the operation.
use super::NativeMove;
use connect_protocol::{Error, Result};
use std::{future::Future, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

impl NativeMove {
    pub(super) async fn admit_current_pair(&self) -> Result<()> {
        let until = self.deadline.min(Instant::now() + Duration::from_secs(2));
        await_publication(
            until,
            &self.cancel,
            || self.current().map(drop),
            || self.source.lifetime_changes(),
            || self.retained.lifetime_changes(),
        )
        .await
    }
}

async fn change(event: Option<impl Future<Output = ()>>) {
    match event {
        Some(event) => event.await,
        None => std::future::pending().await,
    }
}

async fn await_publication<A, B>(
    until: Instant,
    stop: &CancellationToken,
    mut check: impl FnMut() -> Result<()>,
    source: impl Fn() -> Option<A>,
    retained: impl Fn() -> Option<B>,
) -> Result<()>
where
    A: Future<Output = ()>,
    B: Future<Output = ()>,
{
    match check() {
        Err(e) if e.code == "authority-busy" => {}
        result => return result,
    }
    loop {
        // Arm both first. A refresh between the first check and registering
        // either listener is observed by the second check. A runtime-owned
        // successor has no Store lifetime publication to wait on.
        let a = source();
        let b = retained();
        let error = match check() {
            Err(e) if e.code == "authority-busy" => e,
            result => return result,
        };
        if a.is_none() && b.is_none() {
            return Err(error);
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(Error::forbidden()),
            _ = tokio::time::sleep_until(until) => return Err(error),
            _ = change(a) => {}
            _ = change(b) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn busy() -> Result<()> {
        Err(Error::new("authority-busy", "generation not published"))
    }

    #[tokio::test(start_paused = true)]
    async fn pair_wakes_recheck_the_same_operation_and_honor_withdrawal() {
        for revoked in [true, false] {
            let calls = Cell::new(0);
            let a = CancellationToken::new();
            let b = CancellationToken::new();
            let stop = CancellationToken::new();
            let start = Instant::now();
            let attempt = await_publication(
                start + Duration::from_secs(2),
                &stop,
                || {
                    calls.set(calls.get() + 1);
                    if !a.is_cancelled() || !b.is_cancelled() {
                        busy()
                    } else if revoked {
                        Err(Error::forbidden())
                    } else {
                        Ok(())
                    }
                },
                || (!a.is_cancelled()).then(|| a.cancelled()),
                || Some(b.cancelled()),
            );
            tokio::pin!(attempt);
            tokio::select! {
                biased;
                _ = &mut attempt => panic!("accepted an unpublished pair"),
                _ = tokio::task::yield_now() => {}
            }
            assert_eq!(calls.get(), 2);
            a.cancel();
            tokio::select! {
                biased;
                _ = &mut attempt => panic!("only one side is current"),
                _ = tokio::task::yield_now() => {}
            }
            assert_eq!(calls.get(), 3);
            b.cancel();
            let outcome = attempt.await;
            if revoked {
                assert_eq!(outcome.unwrap_err().code, "forbidden");
            } else {
                outcome.unwrap();
            }
            assert_eq!(calls.get(), 4);
            assert_eq!(Instant::now(), start);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn register_before_recheck_and_never_spin_or_extend_the_deadline() {
        let event = CancellationToken::new();
        let hint = || Some(event.cancelled());
        let start = Instant::now();
        let stop = CancellationToken::new();
        let until = start + Duration::from_millis(57);
        let first = Cell::new(true);
        await_publication(
            until,
            &stop,
            || if first.replace(false) { busy() } else { Ok(()) },
            hint,
            hint,
        )
        .await
        .unwrap();
        assert_eq!(Instant::now(), start);
        let calls = Cell::new(0);
        let error = await_publication(
            until,
            &stop,
            || {
                calls.set(calls.get() + 1);
                busy()
            },
            hint,
            hint,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        assert_eq!(calls.get(), 2);
        assert_eq!(Instant::now(), until);
        stop.cancel();
        let error = await_publication(until, &stop, busy, hint, hint)
            .await
            .unwrap_err();
        assert_eq!(error.code, "forbidden");
        let error = await_publication(until, &stop, || Err(Error::storage()), hint, hint)
            .await
            .unwrap_err();
        assert_eq!(error.code, "storage-unavailable");
    }
}
