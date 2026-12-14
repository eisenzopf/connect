//! Pause after the one physical selection and durable publication. This
//! hook owns no subscription, transport, policy reader or client handle.
use super::{Arc, Error, Result, Runtime};
use connect_protocol::transitions::{OperationRecord, OperationState};
use std::sync::{OnceLock, Weak};
use tokio_util::sync::CancellationToken;

pub(crate) type Slot = OnceLock<Weak<State>>;

#[derive(Default)]
pub(crate) struct State {
    issuer: String,
    operation: String,
    record: OnceLock<String>,
    entered: CancellationToken,
    release: CancellationToken,
}

pub(super) fn watch(
    runtime: &Runtime,
    plan: &connect_store::PreparedControl,
) -> Option<Arc<State>> {
    let probe = runtime.selection_probe.get()?.upgrade()?;
    (plan.owner() == probe.issuer && plan.intent().operation_id == probe.operation).then_some(probe)
}

impl State {
    pub(super) async fn pause(&self, row: &OperationRecord) {
        if row.operation_id == self.operation
            && row.command_type == "stream.subscribe"
            && row.state == OperationState::Completed
            && row
                .result
                .as_ref()
                .is_some_and(|v| v["resources_changed"] == true)
            && self.record.set(row.record_id.clone()).is_ok()
        {
            self.entered.cancel();
            self.release.cancelled().await;
        }
    }
}

pub struct SelectionReplyProbe(Arc<State>);
impl SelectionReplyProbe {
    pub async fn published(&self) -> &str {
        self.0.entered.cancelled().await;
        self.0.record.get().expect("published subscription")
    }

    pub fn release(&self) {
        self.0.release.cancel();
    }
}
impl Drop for SelectionReplyProbe {
    fn drop(&mut self) {
        self.release();
    }
}

impl crate::Service {
    pub fn hold_selection_reply_for_test(
        &self,
        issuer: &str,
        operation: &str,
    ) -> Result<SelectionReplyProbe> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let state = Arc::new(State {
            issuer: issuer.to_owned(),
            operation: operation.to_owned(),
            ..Default::default()
        });
        host.selection_probe
            .set(Arc::downgrade(&state))
            .map_err(|_| Error::storage())?;
        Ok(SelectionReplyProbe(state))
    }
}
