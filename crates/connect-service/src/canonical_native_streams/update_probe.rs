//! Hold one connection.update at a named step, so that a test can let
//! somebody else's device move switch over exactly there. The hook keeps no
//! lock, policy reader or client handle of its own.
use super::{Arc, Error, Result, Runtime};
use std::sync::{OnceLock, Weak};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(crate) struct Slot {
    update: OnceLock<Weak<State>>,
    /// How long a replaced device listens on, as after a browser's own ready.
    pub(crate) listens_on: OnceLock<std::time::Duration>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpdateStep {
    /// The command is accepted and not yet judged.
    Accepted,
    /// It is noted as issued, and the engine has not been asked yet.
    Issued,
    /// The engine changed the gates, and the result is not saved yet.
    Changed,
}

pub(crate) struct State {
    issuer: String,
    operation: String,
    step: UpdateStep,
    entered: CancellationToken,
    release: CancellationToken,
}

pub(super) async fn pause(
    runtime: &Runtime,
    plan: &connect_store::PreparedControl,
    step: UpdateStep,
) {
    let Some(probe) = runtime.update_probe.update.get().and_then(Weak::upgrade) else {
        return;
    };
    if probe.step == step
        && plan.owner() == probe.issuer
        && plan.intent().operation_id == probe.operation
    {
        probe.entered.cancel();
        probe.release.cancelled().await;
    }
}

pub struct UpdateProbe(Arc<State>);
impl UpdateProbe {
    pub async fn entered(&self) {
        self.0.entered.cancelled().await;
    }

    pub fn release(&self) {
        self.0.release.cancel();
    }
}
impl Drop for UpdateProbe {
    fn drop(&mut self) {
        self.release();
    }
}

impl crate::Service {
    pub fn hold_update_for_test(
        &self,
        issuer: &str,
        operation: &str,
        step: UpdateStep,
    ) -> Result<UpdateProbe> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let state = Arc::new(State {
            issuer: issuer.to_owned(),
            operation: operation.to_owned(),
            step,
            entered: CancellationToken::new(),
            release: CancellationToken::new(),
        });
        host.update_probe
            .update
            .set(Arc::downgrade(&state))
            .map_err(|_| Error::storage())?;
        Ok(UpdateProbe(state))
    }

    /// Let every replaced device listen on for this long after its switch.
    pub fn replaced_devices_listen_on_for_test(&self, time: std::time::Duration) -> Result<()> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let slot = &host.update_probe.listens_on;
        slot.set(time).map_err(|_| Error::storage())
    }
}
