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
    /// The selection happens, and what it did cannot be described.
    pub(super) lost: bool,
    /// Set for a probe of the check before the note, instead of the reply.
    check: Option<Mutex<Option<MetadataHolder>>>,
    /// Set for a probe of the adapter's route lock after the note.
    route: Option<Mutex<Option<MetadataHolder>>>,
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
    let operation = &plan.intent().operation_id;
    // A probe of the route covers each choice whose name begins like this.
    let named = *operation == probe.operation
        || (probe.route.is_some() && operation.starts_with(&probe.operation));
    (plan.owner() == probe.issuer && named).then_some(probe)
}

/// Somebody else takes the connection's route installation again and again,
/// as a burst of changes would. It is free only long enough for the adapter
/// to plan, so the adapter meets it in use when it asks the second time.
/// Once `met`, it stays in use until the test lets go.
fn hold_route(
    native: Arc<rvoip_uctp::v2::native::CanonicalNativeAdapter>,
    id: ConnectionId,
    met: CancellationToken,
) -> MetadataHolder {
    use rvoip_uctp::v2::native_subscriptions::NativeSubscriptionLockForTest as Lock;
    use std::time::{Duration, Instant};
    let spin = |time: Duration, met: &CancellationToken| {
        let until = Instant::now() + time;
        while Instant::now() < until && !met.is_cancelled() {
            std::hint::spin_loop();
        }
    };
    let (release, released) = mpsc::channel::<()>();
    let thread = std::thread::spawn(move || {
        // The connection may end before anybody meets the route in use.
        while !met.is_cancelled()
            && matches!(released.try_recv(), Err(mpsc::TryRecvError::Empty))
            && native.media_controller(&id).is_ok()
        {
            native.with_subscription_lock_for_test(&id, Lock::Installation, || {
                spin(Duration::from_micros(300), &met);
                if met.is_cancelled() {
                    let _ = released.recv();
                }
            });
            spin(Duration::from_micros(8), &met);
        }
    });
    MetadataHolder {
        release: Some(release),
        thread: Some(thread),
    }
}

/// The selection is noted as issued and the adapter is asked next.
pub(super) fn occupy_route(
    runtime: &Runtime,
    plan: &connect_store::PreparedControl,
    native: &Arc<rvoip_uctp::v2::native::CanonicalNativeAdapter>,
    id: &ConnectionId,
) {
    if let Some(probe) = watch(runtime, plan) {
        if let Some(route) = &probe.route {
            *route.lock().unwrap() = Some(hold_route(
                native.clone(),
                id.clone(),
                probe.entered.clone(),
            ));
        }
    }
}

/// The adapter was asked and met the route in use.
pub(super) fn route_in_use(runtime: &Runtime, plan: &connect_store::PreparedControl) {
    if let Some(probe) = watch(runtime, plan) {
        if probe.route.is_some() {
            probe.entered.cancel();
        }
    }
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
            && self.route.is_none()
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

    /// Nobody met the route in use. Let it go until the next choice.
    pub fn free_route(&self) {
        if let Some(route) = &self.0.route {
            drop(route.lock().unwrap().take());
        }
    }

    /// The selection is issued and has met its connection's route in use.
    pub async fn route_met_in_use(&self) {
        self.0.entered.cancelled().await;
    }

    /// Whether the stream metadata was locked elsewhere while the service
    /// recorded this selection's result.
    pub fn metadata_was_held(&self) -> bool {
        self.0.metadata_held.get() == Some(&true)
    }

    pub fn release(&self) {
        self.0.release.cancel();
        for held in [&self.0.check, &self.0.route].into_iter().flatten() {
            drop(held.lock().unwrap().take());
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
        self.selection_probe_for_test(issuer, operation, State::default())
    }

    /// The selection is carried out, and nobody can say afterwards what it
    /// did, so its result is unknown.
    pub fn lose_selection_result_for_test(
        &self,
        issuer: &str,
        operation: &str,
    ) -> Result<SelectionReplyProbe> {
        let lost = State {
            lost: true,
            ..Default::default()
        };
        self.selection_probe_for_test(issuer, operation, lost)
    }

    /// Lock the stream metadata as another holder would, from the moment
    /// this command is accepted until the probe is released.
    pub fn hold_selection_check_for_test(
        &self,
        issuer: &str,
        operation: &str,
    ) -> Result<SelectionReplyProbe> {
        let check = State {
            check: Some(Default::default()),
            ..Default::default()
        };
        self.selection_probe_for_test(issuer, operation, check)
    }

    /// Keep this connection's route in use from the moment a selection whose
    /// operation begins with `operation` is noted as issued, until the probe
    /// is released.
    pub fn hold_selection_route_for_test(
        &self,
        issuer: &str,
        operation: &str,
    ) -> Result<SelectionReplyProbe> {
        let route = State {
            route: Some(Default::default()),
            ..Default::default()
        };
        self.selection_probe_for_test(issuer, operation, route)
    }

    fn selection_probe_for_test(
        &self,
        issuer: &str,
        operation: &str,
        kind: State,
    ) -> Result<SelectionReplyProbe> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let state = Arc::new(State {
            issuer: issuer.to_owned(),
            operation: operation.to_owned(),
            ..kind
        });
        host.selection_probe
            .set(Arc::downgrade(&state))
            .map_err(|_| Error::storage())?;
        Ok(SelectionReplyProbe(state))
    }
}
