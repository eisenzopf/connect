//! Pause after the one physical selection and durable publication. This
//! hook owns no subscription, transport, policy reader or client handle.
use super::{Arc, Error, Result, Runtime};
use connect_protocol::transitions::{OperationRecord, OperationState};
use rvoip_core::{ids::ConnectionId, staged_streams::StreamController};
use std::sync::{mpsc, Mutex, OnceLock, Weak};
use tokio_util::sync::CancellationToken;

pub(crate) type Slot = OnceLock<Weak<State>>;

#[derive(Default)]
pub(crate) struct State {
    issuer: String,
    operation: String,
    record: OnceLock<String>,
    entered: CancellationToken,
    release: CancellationToken,
    metadata_held: OnceLock<bool>,
    /// Set for a probe of the check before the note, instead of the reply.
    check: Option<Mutex<Option<MetadataHolder>>>,
}

/// Another thread owns the controller's metadata lock until this drops.
pub(crate) struct MetadataHolder {
    release: Option<mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Drop for MetadataHolder {
    fn drop(&mut self) {
        drop(self.release.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(crate) fn hold_metadata(controller: Arc<StreamController>) -> MetadataHolder {
    let (held, holding) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let thread = std::thread::spawn(move || {
        let _metadata = controller.hold_control_metadata_for_test();
        let _ = held.send(());
        let _ = released.recv();
    });
    let _ = holding.recv();
    MetadataHolder {
        release: Some(release),
        thread: Some(thread),
    }
}

pub(super) fn watch(
    runtime: &Runtime,
    plan: &connect_store::PreparedControl,
) -> Option<Arc<State>> {
    let probe = runtime.selection_probe.get()?.upgrade()?;
    (plan.owner() == probe.issuer && plan.intent().operation_id == probe.operation).then_some(probe)
}

/// The command is accepted and about to be judged: another holder takes
/// the stream metadata now and keeps it until the test lets go.
pub(super) fn hold_check(runtime: &Runtime, plan: &connect_store::PreparedControl) {
    let Some(probe) = watch(runtime, plan) else {
        return;
    };
    let Some(slot) = &probe.check else {
        return;
    };
    let id = ConnectionId::from_string(plan.origin().runtime_connection_id());
    let controller = runtime
        .connection_native_adapter(&id)
        .ok()
        .and_then(|native| native.media_controller(&id).ok());
    if let Some(controller) = controller {
        *slot.lock().unwrap() = Some(probe.hold_metadata(controller));
        probe.entered.cancel();
    }
}

impl State {
    pub(super) fn hold_metadata(&self, controller: Arc<StreamController>) -> MetadataHolder {
        let holder = hold_metadata(controller.clone());
        let _ = self
            .metadata_held
            .set(controller.try_subscription_metadata().is_err());
        holder
    }

    pub(super) async fn pause(&self, row: &OperationRecord) {
        if self.check.is_none()
            && row.operation_id == self.operation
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

    /// The command is accepted, not yet judged, and the lock is taken.
    pub async fn check_entered(&self) {
        self.0.entered.cancelled().await;
    }

    /// Whether the stream metadata was locked elsewhere while the service
    /// recorded this selection's result.
    pub fn metadata_was_held(&self) -> bool {
        self.0.metadata_held.get() == Some(&true)
    }

    pub fn release(&self) {
        self.0.release.cancel();
        if let Some(check) = &self.0.check {
            drop(check.lock().unwrap().take());
        }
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
        self.selection_probe_for_test(issuer, operation, None)
    }

    /// Lock the stream metadata as another holder would, from the moment
    /// this command is accepted until the probe is released.
    pub fn hold_selection_check_for_test(
        &self,
        issuer: &str,
        operation: &str,
    ) -> Result<SelectionReplyProbe> {
        self.selection_probe_for_test(issuer, operation, Some(Default::default()))
    }

    fn selection_probe_for_test(
        &self,
        issuer: &str,
        operation: &str,
        check: Option<Mutex<Option<MetadataHolder>>>,
    ) -> Result<SelectionReplyProbe> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let state = Arc::new(State {
            issuer: issuer.to_owned(),
            operation: operation.to_owned(),
            check,
            ..Default::default()
        });
        host.selection_probe
            .set(Arc::downgrade(&state))
            .map_err(|_| Error::storage())?;
        Ok(SelectionReplyProbe(state))
    }
}
