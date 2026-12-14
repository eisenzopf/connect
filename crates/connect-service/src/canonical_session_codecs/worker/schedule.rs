//! Only a live deadline can wake a quiet recovery worker. A failed scan
//! also listens for a commit or an authority guard release.
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Schedule {
    due: Option<Instant>,
    pub(super) failed: bool,
}

impl Schedule {
    pub(super) fn observed(
        began: i64,
        deadline: connect_protocol::Result<Option<i64>>,
        failed: bool,
    ) -> Self {
        // An already expired deadline cannot advance this turn. A commit
        // or the release of a blocking authority guard can. The cursor
        // retains changes made while processing a full page of expired work.
        let (deadline, failed) = match deadline {
            Ok(Some(due)) if due <= began => (None, failed),
            Ok(due) => (due, failed),
            Err(_) => (None, true),
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        Self::at(deadline, failed, now)
    }

    fn at(deadline: Option<i64>, failed: bool, now: std::time::Duration) -> Self {
        let due = deadline.and_then(|second| {
            let remaining =
                std::time::Duration::from_secs(second.max(0) as u64).saturating_sub(now);
            Instant::now().checked_add(remaining)
        });
        Self { due, failed }
    }

    pub(super) async fn deadline(&self) {
        match self.due {
            Some(due) => tokio::time::sleep_until(due).await,
            None => std::future::pending().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn idle_and_failed_scans_have_no_tick_and_live_work_wakes_at_its_own_second() {
        let observed = Duration::from_millis(70_750);
        let idle = Schedule::at(None, false, observed);
        let stale = Schedule::observed(70, Ok(Some(68)), false);
        assert!(!stale.failed && stale.due.is_none());
        let fault = Schedule::observed(70, Ok(Some(68)), true);
        let lookup_failure = Schedule::observed(70, Err(connect_protocol::Error::storage()), false);
        assert!(fault.failed && lookup_failure.failed);
        assert!(lookup_failure.due.is_none());
        let active = Schedule::at(Some(115), false, observed);
        let start = Instant::now();
        tokio::select! {
            biased;
            _ = idle.deadline() => panic!("idle clock"),
            _ = fault.deadline() => panic!("retrying an expired lease"),
            _ = active.deadline() => {}
        }
        assert_eq!(start.elapsed(), Duration::from_millis(44_250));
        let overdue = Schedule::at(Some(69), false, observed);
        overdue.deadline().await;
        assert_eq!(start.elapsed(), Duration::from_millis(44_250));
    }
}
