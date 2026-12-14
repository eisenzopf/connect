//! Suppress one real COMMIT acknowledgement on a selected signed declaration.
//! The public observer retains no owner, broker, signed payload or writer.
use super::{durable, Arc, Open};
use crate::canonical_runtime::Runtime;
use connect_protocol::{Error, Result};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    OnceLock, Weak,
};
use tokio_util::sync::CancellationToken;

pub(crate) type Slot = OnceLock<Weak<State>>;

#[derive(Default)]
pub(crate) struct State {
    issuer: String,
    operation: String,
    dispatched: AtomicUsize,
    record: OnceLock<String>,
    entered: CancellationToken,
    release: CancellationToken,
}

impl State {
    pub(super) async fn wait(&self) {
        self.entered.cancel();
        self.release.cancelled().await;
    }
}

/// Dropping the probe also releases the host if a test fails or times out.
pub struct CatalogAckProbe(Arc<State>);

impl CatalogAckProbe {
    pub async fn committed(&self) -> &str {
        self.0.entered.cancelled().await;
        self.0.record.get().expect("committed record")
    }

    pub fn dispatches(&self) -> usize {
        self.0.dispatched.load(Ordering::Acquire)
    }

    pub fn release(&self) {
        self.0.release.cancel();
    }
}

impl Drop for CatalogAckProbe {
    fn drop(&mut self) {
        self.release();
    }
}

impl crate::Service {
    pub fn hold_catalog_ack_for_test(
        &self,
        issuer: &str,
        operation: &str,
    ) -> Result<CatalogAckProbe> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let state = Arc::new(State {
            issuer: issuer.to_owned(),
            operation: operation.to_owned(),
            ..Default::default()
        });
        host.catalog_probe
            .set(Arc::downgrade(&state))
            .map_err(|_| Error::storage())?;
        Ok(CatalogAckProbe(state))
    }
}

impl Open {
    // Count dispatches at the adapter boundary even on an unexpected retry.
    pub(crate) fn observe_catalog_call_for_test(&self, host: &Runtime) {
        let Some(probe) = host.catalog_probe.get().and_then(Weak::upgrade) else {
            return;
        };
        if self.request.identity == probe.issuer && self.request.operation == probe.operation {
            probe.dispatched.fetch_add(1, Ordering::AcqRel);
            let _ = self.attempt.catalog_probe.set(Arc::downgrade(&probe));
        }
    }

    pub(super) fn catalog_ack_for_test(
        &self,
        row: &durable::OperationRecord,
        writer: &durable::Durable,
    ) -> Option<Arc<State>> {
        let probe = self.attempt.catalog_probe.get()?.upgrade()?;
        if row.command != durable::Command::CapabilityAdvertise
            || row.state != durable::OperationState::Succeeded
            || row.op != self.op()
        {
            return None;
        }
        probe.record.set(writer.ids().encode(row.op)).ok()?;
        // Exercise the same uncertain-ack branch as the lost-writer tests.
        self.attempt.lose_finish.store(true, Ordering::Release);
        Some(probe)
    }
}
