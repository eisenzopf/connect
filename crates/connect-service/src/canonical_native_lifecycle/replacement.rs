//! Signed epoch metadata through the original captured registration.
use super::*;
use crate::canonical_media::owner_move::NativeMove;
use crate::canonical_replacement::TargetPolicy;
use std::sync::{
    atomic::{AtomicU8, Ordering},
    Mutex, OnceLock,
};
const PREPARATION: u8 = 0;
const MOVING: u8 = 1;
const ORDINARY: u8 = 2;
/// The move ended without a switch.
const ENDED: u8 = 3;
struct State {
    entry: OnceLock<Arc<Connection>>,
    target: OnceLock<crate::back_reference::BackRef<TargetPolicy>>,
    /// The move of the live Session that prepares this device.
    moving: OnceLock<crate::back_reference::BackRef<NativeMove>>,
    phase: Arc<AtomicU8>,
}
pub(crate) struct PreparedReplacementLifecycle {
    id: ConnectionId,
    state: Arc<State>,
    physical: crate::back_reference::BackRef<Physical>,
    registration: Arc<rvoip_uctp::v2::native_lifecycle::NativeLifecycleRegistration>,
    registered: Mutex<bool>,
}
struct ReplacementPolicy {
    runtime: crate::back_reference::BackRef<Runtime>,
    state: Arc<State>,
    physical: CancellationToken,
}
struct PrivateDelivery {
    _owner: MediaOwner,
    _read: Arc<connect_store::NativeReplacementMediaRead>,
}
fn phase_media_error(error: rvoip_core::staged_streams::StreamControlError) -> DispatchError {
    match error {
        rvoip_core::staged_streams::StreamControlError::MetadataBusy => {
            DispatchError::StorageUnavailable
        }
        other => media_error(other),
    }
}
fn domain_error(error: connect_protocol::Error) -> DispatchError {
    match error.code.as_str() {
        "authority-busy" | "storage-unavailable" => DispatchError::StorageUnavailable,
        _ => DispatchError::Authority,
    }
}
/// Whether a notice that was allowed may still be written: the device is
/// still being prepared, it is still shown that picture, and neither its
/// connection nor the server ended. A notice is allowed for one write only.
fn preview_current(
    phase: &AtomicU8,
    shown: &dyn rvoip_core::staged_streams::PacketEpoch,
    physical: &CancellationToken,
    stop: &CancellationToken,
) -> bool {
    phase.load(Ordering::Acquire) == PREPARATION
        && shown.current()
        && !physical.is_cancelled()
        && !stop.is_cancelled()
}
impl State {
    /// The move ended before its switch. False when there was no such move,
    /// or it has switched or ended already.
    fn end_moving(&self) -> bool {
        self.moving.get().is_some()
            && self
                .phase
                .compare_exchange(PREPARATION, ENDED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }
}
impl ReplacementPolicy {
    /// Before the switch the new device learns only which picture it is shown.
    fn authorize_moving(
        &self,
        moving: &crate::back_reference::BackRef<NativeMove>,
        scope: &NativeLifecycleScope,
        observation: &rvoip_uctp::v2::native_lifecycle::VideoEpochObservation,
    ) -> Result<AuthorityLease, DispatchError> {
        let root = moving.upgrade().ok_or(DispatchError::Closed)?;
        // From the switch on the installed device speaks for itself. Its
        // activation follows, and it announces every stream then.
        if root.committed() {
            return Err(DispatchError::StorageUnavailable);
        }
        let (owner, shown, until) = root
            .private_receiver_epoch(scope, observation)
            .map_err(phase_media_error)?;
        let phase = self.state.phase.clone();
        let physical = self.physical.clone();
        let runtime = self.runtime.upgrade().ok_or(DispatchError::Closed)?;
        let stop = runtime.stop.clone();
        let second = tokio::time::Instant::now() + Duration::from_secs(1);
        Ok(AuthorityLease::checking(
            owner,
            until.min(second),
            move || preview_current(&phase, &*shown, &physical, &stop),
        ))
    }
    fn authorize_body<'a>(
        &'a self,
        scope: &'a NativeLifecycleScope,
        event: &'a NativeLifecycleEvent,
    ) -> crate::back_reference::Work<'a, Result<AuthorityLease, DispatchError>> {
        Box::pin(async move {
            let runtime = self.runtime.upgrade().ok_or(DispatchError::Closed)?;
            if runtime.stop.is_cancelled() || self.physical.is_cancelled() {
                return Err(DispatchError::Closed);
            }
            let phase = self.state.phase.load(Ordering::Acquire);
            if phase == ENDED {
                return Err(DispatchError::Closed);
            }
            if phase == ORDINARY {
                let entry = self
                    .state
                    .entry
                    .get()
                    .cloned()
                    .ok_or(DispatchError::StorageUnavailable)?;
                return Policy {
                    runtime: self.runtime.clone(),
                    entry,
                    physical: self.physical.clone(),
                }
                .authorize(scope, event)
                .await;
            }
            // Adopted, but not announced yet: ask again after the switch is saved.
            if self.state.entry.get().is_some() {
                return Err(DispatchError::StorageUnavailable);
            }
            let NativeLifecycleEvent::StreamEpoch { observation } = event else {
                return Err(DispatchError::StorageUnavailable);
            };
            if let Some(moving) = self.state.moving.get() {
                return self.authorize_moving(moving, scope, observation);
            }
            let target = self
                .state
                .target
                .get()
                .and_then(crate::back_reference::BackRef::upgrade)
                .ok_or(DispatchError::StorageUnavailable)?;
            if phase == MOVING {
                let continuation = target
                    .current_continuation()
                    .map_err(phase_media_error)?
                    .ok_or(DispatchError::StorageUnavailable)?;
                let (entry, read, publication) = continuation
                    .receiver_epoch_read(&scope.principal)
                    .map_err(phase_media_error)?;
                return Policy {
                    runtime: self.runtime.clone(),
                    entry,
                    physical: self.physical.clone(),
                }
                .authorize_read(
                    scope,
                    event,
                    read,
                    Some(publication),
                    Some((self.state.phase.clone(), MOVING)),
                );
            }
            // A private preparation still exposes receiver history only. After
            // the actual Core cut, both video directions above use the same fresh
            // publication capability; no ConnectionReady event is admitted here.
            if observation.epoch().publisher {
                return Err(DispatchError::StorageUnavailable);
            }
            let (owner, read, preroll) = target
                .receiver_epoch_preparation(scope, observation)
                .map_err(|error| {
                    tracing::debug!(target: "connect_service::canonical_flow_ready",
                    connection = %scope.media.wire_connection, code = %error.code,
                    "Private receiver epoch preparation refused");
                    domain_error(error)
                })?;
            if self.state.phase.load(Ordering::Acquire) != PREPARATION {
                return Err(DispatchError::StorageUnavailable);
            }
            let remaining = (chrono::DateTime::from_timestamp(read.source().expires_at(), 0)
                .ok_or(DispatchError::Authority)?
                - chrono::Utc::now())
            .to_std()
            .map_err(|_| DispatchError::Authority)?;
            let current = read.clone();
            let phase = self.state.phase.clone();
            let physical = self.physical.clone();
            let stop = runtime.stop.clone();
            Ok(AuthorityLease::checking(
                PrivateDelivery {
                    _owner: owner,
                    _read: read,
                },
                tokio::time::Instant::now() + remaining.min(Duration::from_secs(1)),
                move || {
                    phase.load(Ordering::Acquire) == PREPARATION
                        && current.current()
                        && preroll.upgrade().is_some_and(|p| p.is_current())
                        && !physical.is_cancelled()
                        && !stop.is_cancelled()
                },
            ))
        })
    }
}
#[async_trait]
impl NativeLifecyclePolicy for ReplacementPolicy {
    fn selection(&self) -> rvoip_uctp::v2::native_lifecycle::LifecycleSelection {
        use rvoip_uctp::v2::native_lifecycle::LifecycleSelection;
        match self.state.phase.load(Ordering::Acquire) {
            ORDINARY => LifecycleSelection::Ordinary,
            MOVING => LifecycleSelection::AllEpochs,
            _ => LifecycleSelection::ReceiverEpochs,
        }
    }
    async fn authorize(
        &self,
        scope: &NativeLifecycleScope,
        event: &NativeLifecycleEvent,
    ) -> Result<AuthorityLease, DispatchError> {
        self.authorize_body(scope, event).await
    }
}
impl Runtime {
    pub(crate) fn prepare_replacement_native_lifecycle(
        self: &Arc<Self>,
        id: &ConnectionId,
        a: &AuthorizedEnvelope,
        physical: &Arc<Physical>,
    ) -> connect_protocol::Result<PreparedReplacementLifecycle> {
        let state = Arc::new(State {
            entry: OnceLock::new(),
            target: OnceLock::new(),
            moving: OnceLock::new(),
            phase: Arc::new(AtomicU8::new(PREPARATION)),
        });
        let registration = self
            .connection_native_adapter(id)?
            .native_lifecycle_registration(
                id,
                a,
                Arc::new(ReplacementPolicy {
                    runtime: Arc::downgrade(self).into(),
                    state: state.clone(),
                    physical: physical.lifetime.clone(),
                }),
            )
            .map_err(crate::canonical_native::registration_error)?;
        Ok(PreparedReplacementLifecycle {
            id: id.clone(),
            state,
            physical: Arc::downgrade(physical).into(),
            registration,
            registered: Mutex::new(false),
        })
    }
}
impl Drop for PreparedReplacementLifecycle {
    fn drop(&mut self) {
        self.stop_moving();
    }
}
impl PreparedReplacementLifecycle {
    fn register(&self) -> connect_protocol::Result<()> {
        let physical = self
            .physical
            .upgrade()
            .filter(|p| !p.lifetime.is_cancelled())
            .ok_or_else(connect_protocol::Error::forbidden)?;
        let mut registered = self
            .registered
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        if self.state.phase.load(Ordering::Acquire) == ENDED {
            return Err(connect_protocol::Error::forbidden());
        }
        if !*registered {
            physical
                .lifecycle
                .register(self.id.clone(), self.registration.clone())
                .map_err(|_| connect_protocol::Error::forbidden())?;
            *registered = true;
        }
        Ok(())
    }
    pub(crate) fn start_private(&self, target: &Arc<TargetPolicy>) -> connect_protocol::Result<()> {
        if let Some(old) = self.state.target.get() {
            if !old.is(target) {
                return Err(connect_protocol::Error::forbidden());
            }
        } else {
            self.state
                .target
                .set(Arc::downgrade(target).into())
                .map_err(|_| connect_protocol::Error::forbidden())?;
        }
        self.register()
    }
    /// The live Session shows this device a private picture. Its client needs
    /// the notice of where that picture begins before it can decode it.
    pub(crate) fn start_moving(&self, root: &Arc<NativeMove>) -> connect_protocol::Result<()> {
        let moving = self
            .state
            .moving
            .get_or_init(|| Arc::downgrade(root).into());
        if !moving.is(root) {
            return Err(connect_protocol::Error::forbidden());
        }
        self.register()
    }
    /// Who still holds the registration of this device's notices.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn registration_for_test(&self) -> std::sync::Weak<dyn std::any::Any + Send + Sync> {
        let registration: Arc<dyn std::any::Any + Send + Sync> = self.registration.clone();
        Arc::downgrade(&registration)
    }
    /// The move ended before its switch: from now on this device gets no notice.
    pub(crate) fn stop_moving(&self) {
        if !self.state.end_moving() {
            return;
        }
        // Behind a registration that is being made at this moment.
        let _registered = self.registered.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(physical) = self.physical.upgrade() {
            physical.lifecycle.remove(&self.id);
        }
    }
    /// The switch of a move that its stored record drives begins
    /// (`canonical_replacement/movement/managed_final.rs`, the only caller).
    /// From here on that device is told of its own camera too. A move of a
    /// live Session never comes here: it stays in preparation until
    /// [`Self::announce`].
    pub(crate) fn begin_movement(&self) {
        if self
            .state
            .phase
            .compare_exchange(PREPARATION, MOVING, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.registration.policy_changed();
        }
    }
    /// The installed successor this device now is. The Session has not saved
    /// that fact yet, so no right can be proved for it and it stays silent
    /// until [`Self::announce`].
    pub(crate) fn adopt(&self, entry: Arc<Connection>) -> connect_protocol::Result<()> {
        if self
            .physical
            .upgrade()
            .is_none_or(|p| p.lifetime.is_cancelled())
        {
            return Err(connect_protocol::Error::forbidden());
        }
        if entry.origin.runtime_connection_id() != self.id.as_str() {
            return Err(connect_protocol::Error::forbidden());
        }
        if let Some(old) = self.state.entry.get() {
            if !Arc::ptr_eq(old, &entry) {
                return Err(connect_protocol::Error::forbidden());
            }
        } else {
            self.state
                .entry
                .set(entry)
                .map_err(|_| connect_protocol::Error::forbidden())?;
        }
        Ok(())
    }
    /// The Session now names the adopted device as the current one.
    pub(crate) fn announce(&self) -> connect_protocol::Result<()> {
        if self.state.entry.get().is_none() {
            return Err(connect_protocol::Error::forbidden());
        }
        // A device that ended since it was adopted stays silent.
        let before = self
            .state
            .phase
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |phase| {
                (phase != ENDED).then_some(ORDINARY)
            })
            .map_err(|_| connect_protocol::Error::forbidden())?;
        if before != ORDINARY {
            self.registration.policy_changed();
        }
        self.register()
    }
    pub(crate) fn activate(&self, entry: Arc<Connection>) -> connect_protocol::Result<()> {
        self.adopt(entry)?;
        self.announce()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_uctp::v2::native_lifecycle::LifecycleSelection;

    /// Until the switch a device is told of nothing but the pictures it gets:
    /// not of its own camera, and not that its connection is ready.
    #[test]
    fn a_device_being_moved_asks_for_no_notice_of_its_own_camera() {
        let state = Arc::new(State {
            entry: OnceLock::new(),
            target: OnceLock::new(),
            moving: OnceLock::new(),
            phase: Arc::new(AtomicU8::new(PREPARATION)),
        });
        let policy = ReplacementPolicy {
            runtime: Default::default(),
            state: state.clone(),
            physical: CancellationToken::new(),
        };
        state.moving.set(Default::default()).ok().unwrap();
        assert!(policy.selection() == LifecycleSelection::ReceiverEpochs);
        state.phase.store(ENDED, Ordering::Release);
        assert!(policy.selection() == LifecycleSelection::ReceiverEpochs);
        state.phase.store(ORDINARY, Ordering::Release);
        assert!(policy.selection() == LifecycleSelection::Ordinary);
    }

    fn state() -> State {
        State {
            entry: OnceLock::new(),
            target: OnceLock::new(),
            moving: OnceLock::new(),
            phase: Arc::new(AtomicU8::new(PREPARATION)),
        }
    }

    /// A move that ends before its switch ends the notices once and for all.
    /// A device that prepares without such a move, and one that has switched,
    /// are not touched.
    #[test]
    fn a_move_that_ends_before_its_switch_ends_the_notices_once() {
        let other = state();
        assert!(!other.end_moving());
        assert!(other.phase.load(Ordering::Acquire) == PREPARATION);

        let moving = state();
        moving.moving.set(Default::default()).ok().unwrap();
        assert!(moving.end_moving());
        assert!(moving.phase.load(Ordering::Acquire) == ENDED);
        assert!(!moving.end_moving());

        let switched = state();
        switched.moving.set(Default::default()).ok().unwrap();
        switched.phase.store(ORDINARY, Ordering::Release);
        assert!(!switched.end_moving());
        assert!(switched.phase.load(Ordering::Acquire) == ORDINARY);
    }

    struct Shown(std::sync::atomic::AtomicBool);
    impl rvoip_core::staged_streams::PacketEpoch for Shown {
        fn current(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    /// A notice that was allowed is not written once the move ended, the
    /// picture is no longer shown, or the connection or the server ended.
    #[test]
    fn an_allowed_notice_is_not_written_after_any_of_its_reasons_ended() {
        let fresh = || {
            let phase = AtomicU8::new(PREPARATION);
            let shown = Shown(true.into());
            (
                phase,
                shown,
                CancellationToken::new(),
                CancellationToken::new(),
            )
        };
        let (phase, shown, physical, stop) = fresh();
        assert!(preview_current(&phase, &shown, &physical, &stop));
        shown.0.store(false, Ordering::Release);
        assert!(!preview_current(&phase, &shown, &physical, &stop));

        for after in [MOVING, ORDINARY, ENDED] {
            let (phase, shown, physical, stop) = fresh();
            phase.store(after, Ordering::Release);
            assert!(!preview_current(&phase, &shown, &physical, &stop));
        }
        let (phase, shown, physical, stop) = fresh();
        physical.cancel();
        assert!(!preview_current(&phase, &shown, &physical, &stop));
        let (phase, shown, physical, stop) = fresh();
        stop.cancel();
        assert!(!preview_current(&phase, &shown, &physical, &stop));
    }
}
