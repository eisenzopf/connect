//! Retry only a failed journal boundary. Every wait joins the original
//! queued job. There is no retry of an adapter, admission or activation.
use super::*;
use crate::session_runtime::offer_journal::Pending;
use connect_session_runtime::connection::ConnectionFact;

struct Recovery {
    delay: Duration,
    stopping: Option<Instant>,
}
impl Recovery {
    fn new() -> Self {
        Self {
            delay: Duration::from_millis(10),
            stopping: None,
        }
    }

    async fn after(&mut self, runtime: &Runtime, error: durable::Error) -> Result<()> {
        if !matches!(error, durable::Error::Busy | durable::Error::Storage) {
            return Err(rejected(error));
        }
        runtime.check_custodian_stop_deadline(&mut self.stopping)?;
        if self.delay == Duration::from_millis(10) {
            tracing::warn!("Native offer journal settlement pending after writer refusal");
        }
        let until = Instant::now() + self.delay;
        tokio::select! {
            _=runtime.stop.cancelled(),if self.stopping.is_none()=>{},
            _=tokio::time::sleep_until(self.stopping.map_or(until,|end|end.min(until)))=>{},
        }
        self.delay = (self.delay * 2).min(Duration::from_secs(1));
        runtime.check_custodian_stop_deadline(&mut self.stopping)
    }
}

pub(super) async fn finish(
    runtime: &Runtime,
    open: &Open,
    mut pending: Pending<durable::OperationRecord>,
) -> Result<durable::OperationRecord> {
    let mut recovery = Recovery::new();
    loop {
        match pending.wait().await {
            Ok(committed) => return Ok(committed.value),
            Err(error) => recovery.after(runtime, error).await?,
        }
        pending = open.retry_selected(runtime.media.store.clone())?;
    }
}

pub(super) async fn retire(runtime: &Runtime, open: &Open, fact: &ConnectionFact) -> Result<()> {
    let mut recovery = Recovery::new();
    loop {
        let mut pending = open.retire(runtime.media.store.clone(), fact)?;
        match pending.wait().await {
            Ok(_) => return Ok(()),
            Err(error) => recovery.after(runtime, error).await?,
        }
    }
}
