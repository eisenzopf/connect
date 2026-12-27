//! C1 preparation over rvoip (obligations C1a, C1b): [`RvoipParticipantControl`]
//! answers `connect_media`'s [`ParticipantControl`] preparation calls
//! (attach, plan, activate, preroll, observe) with the rvoip participant
//! control calls the old path made (canonical_replacement/preparation.rs),
//! without its Store writes, and turns rvoip callbacks into owner events.
//!
//! - **State.** Each staged replacement is registered once ([`Staged`]) by
//!   whoever prepared it (C2 `prepare`). The control keeps, per replace,
//!   only rvoip handles: the activation plan, the audience handle, the
//!   private audio preroll and the endpoint decoder preparation. Nothing is
//!   read from or written to the Store.
//! - **Authority.** Every Core call passes the held value
//!   [`HeldAuthority::held`] builds for that phase from owner memory; rvoip's
//!   participant policy validates it under its own locks.
//! - **Events (C1b).** No timer, no polling, no sleep. A Core call refused
//!   `MetadataBusy` arms one wait on rvoip's metadata release signal (read
//!   before the call, so a release that races the refusal is not lost) and
//!   delivers `OwnerEvent::CoreAvailable` when it fires. Duplex I/O, remote
//!   audio delivery and confirmation changes come from rvoip's own
//!   notifications and are delivered as `OwnerEvent::EndpointMedia` edges;
//!   the decoder report comes from the readiness handler through
//!   [`RvoipParticipantControl::decoder_observed`]. Events go through an
//!   [`OwnerEventPump`]: the callback side only enqueues.
//! - **Blocking.** The trait is synchronous and two rvoip calls are async:
//!   call the preparation methods from a blocking-pool thread (the
//!   preparation driver does), never from a runtime worker.
// Wired when the replace media path is assembled (RvoipReplaceMedia).
#![cfg_attr(not(test), allow(dead_code))]
use crate::lock_release;
use connect_media::replace::{
    Confirmation, ControlError, EndpointSignal, LiveRefusal, OwnerEvent, ParticipantControl, Plan,
    Revisions, SlotRef,
};
use connect_session_runtime::CutPlan;
use rvoip_core::ids::{ConnectionId, SessionId};
use rvoip_core::orchestrator::participant_control::{
    DeviceReplacementEndpointEvent, DeviceReplacementPreparation, DeviceReplacementSignalSource,
    ParticipantControlError,
};
use rvoip_core::orchestrator::Orchestrator;
use rvoip_core::participant_transitions::EndpointConfirmationObservation;
use rvoip_core::peer_admission::PeerAdmission;
use rvoip_core::staged_streams::audience::{
    AudioAudienceCommit, AudioAudienceHandle, AudioAudiencePlan,
};
use rvoip_core::staged_streams::audio_subscriptions::{
    AudioReplacementPreparation, AudioReplacementPreparationAttempt,
};
use rvoip_core::staged_streams::endpoint_preparation::AudioEndpointPreparation;
use rvoip_core::staged_streams::metadata_release;
use rvoip_core::staged_streams::{StreamControlError, StreamController};
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

/// Callbacks only enqueue. A full queue invalidates the entire preparation
/// because an unobserved loss of permission or duplex cannot be ignored.
#[derive(Clone)]
pub(crate) struct OwnerEventPump {
    tx: tokio::sync::mpsc::Sender<(SlotRef, OwnerEvent)>,
    pub(super) overflow: CancellationToken,
}

pub(super) type EventReceiver = tokio::sync::mpsc::Receiver<(SlotRef, OwnerEvent)>;

impl OwnerEventPump {
    pub(super) fn channel() -> (Self, EventReceiver) {
        let (tx, rx) = tokio::sync::mpsc::channel(128);
        (
            Self {
                tx,
                overflow: CancellationToken::new(),
            },
            rx,
        )
    }

    #[cfg(test)]
    pub(crate) fn start(owner: Arc<dyn OwnerEvents>) -> Self {
        let (pump, mut rx) = Self::channel();
        tokio::spawn(async move {
            while let Some((slot, event)) = rx.recv().await {
                owner.deliver(slot, event);
            }
        });
        pump
    }

    pub(crate) fn send(&self, slot: SlotRef, event: OwnerEvent) {
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) =
            self.tx.try_send((slot, event))
        {
            self.overflow.cancel();
        }
    }
}

#[cfg(test)]
use connect_media::replace::OwnerEvents;

/// The preparation phase a held authority is built for (was the old
/// `continuation::Phase` of the Store invocation).
#[derive(Clone)]
pub(crate) enum HeldPhase {
    Attach,
    Activate(AudioAudiencePlan),
    BridgeVideo(rvoip_core::orchestrator::participant_control::ManagedAudioDeviceReplacementPlan),
    WarmVideo(rvoip_core::orchestrator::participant_control::ManagedAudioDeviceReplacementPlan),
    FreezeVideo(rvoip_core::orchestrator::participant_control::ManagedAudioDeviceReplacementPlan),
    Commit(rvoip_core::orchestrator::participant_control::ManagedAudioDeviceReplacementPlan),
    /// The private audio preroll, at the replacement controller's revision.
    AudioPreroll {
        expected_revision: u64,
    },
    ReserveVideo,
    VideoPreroll {
        request: rvoip_core::staged_streams::device_replacement::ReplacementVideoRequest,
        expected_revision: u64,
    },
    Signal,
}

/// Builds, from owner memory, the held value rvoip's participant policy
/// accepts for one phase. Implemented by the owner side (A6); a refusal
/// means nothing is sent to Core.
pub(crate) trait HeldAuthority: Send + Sync + 'static {
    fn video(&self, worker: &tokio::runtime::Handle) -> Result<Option<()>, LiveRefusal>;
    fn held(&self, phase: HeldPhase) -> Result<Box<dyn Any + Send + Sync>, LiveRefusal>;
}

/// Media host lookups the old path took from the canonical runtime.
pub(crate) trait ControllerHost: Send + Sync + 'static {
    fn controller(&self, id: &ConnectionId) -> Option<Arc<StreamController>>;
    fn observe_audience(&self, id: &ConnectionId, commit: &AudioAudienceCommit) -> bool;
}

impl ControllerHost for crate::canonical_runtime::Runtime {
    fn controller(&self, id: &ConnectionId) -> Option<Arc<StreamController>> {
        self.connection_media_controller(id).ok()
    }
    fn observe_audience(&self, id: &ConnectionId, commit: &AudioAudienceCommit) -> bool {
        self.observe_native_audio_audience_commit(id, commit)
            .is_ok()
    }
}

/// One staged replacement, as its preparer registers it.
pub(crate) struct Staged {
    pub(crate) slot: SlotRef,
    pub(crate) core: Arc<Orchestrator>,
    pub(crate) session: SessionId,
    pub(crate) handle: Arc<DeviceReplacementPreparation>,
    pub(crate) peer: Option<Arc<PeerAdmission>>,
    /// The replacement connection's staged controller.
    pub(crate) controller: Arc<StreamController>,
    pub(crate) authority: Arc<dyn HeldAuthority>,
    pub(crate) host: Arc<dyn ControllerHost>,
}

impl Staged {
    /// Only stage names and bounded result codes. The original record joins
    /// these control calls to the signed start, without logging peer material.
    fn trace(&self, stage: &'static str, code: &'static str) {
        tracing::debug!(target: "connect_service::session_runtime::replacement",
            record = %self.handle.intent().operation_id, stage, code, "Replacement audio control");
    }
}

/// A registered replace's Core handle, as another adapter uses it.
#[derive(Clone)]
pub(crate) struct CoreReplacement {
    pub(crate) slot: SlotRef,
    pub(crate) core: Arc<Orchestrator>,
    pub(crate) session: SessionId,
    pub(crate) handle: Arc<DeviceReplacementPreparation>,
    pub(crate) authority: Arc<dyn HeldAuthority>,
    /// The replacement's runtime connection.
    pub(crate) connection: String,
}

struct Entry {
    original: String,
    connection: String,
    staged: Staged,
    plan: Mutex<Option<AudioAudiencePlan>>,
    activation: Mutex<Option<Arc<AudioAudienceHandle>>>,
    audio: Mutex<Option<Arc<AudioReplacementPreparation>>>,
    endpoint: Mutex<Option<Arc<AudioEndpointPreparation>>>,
    probe: Mutex<Option<CancellationToken>>,
    /// The last duplex state delivered, so only edges are sent.
    duplex: Arc<Mutex<Option<bool>>>,
    /// Ends this replace's watchers and interrupts its release waits.
    cancel: CancellationToken,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// What a refused rvoip call means for C1.
fn kind(error: &ParticipantControlError) -> &'static str {
    use ParticipantControlError as E;
    match error {
        E::Transition(_) => "transition",
        E::Core(_) => "core",
        E::Media(_) => "media",
        E::Unsupported => "unsupported",
        E::Authority => "authority",
        E::Cancelled => "cancelled",
        E::Deadline => "deadline",
    }
}

fn preroll_kind(error: &ParticipantControlError) -> &'static str {
    use ParticipantControlError::Media;
    match error {
        Media(StreamControlError::Authority) => "media-authority",
        Media(StreamControlError::NotReady) => "media-not-ready",
        Media(StreamControlError::MetadataBusy) => "media-busy",
        Media(StreamControlError::Model(_)) => "media-model",
        Media(StreamControlError::Cancelled) => "media-cancelled",
        Media(StreamControlError::Deadline) => "media-deadline",
        _ => kind(error),
    }
}

fn busy(error: &ParticipantControlError) -> bool {
    matches!(
        error,
        ParticipantControlError::Media(StreamControlError::MetadataBusy)
    )
}

fn refusal(error: &ParticipantControlError) -> LiveRefusal {
    match error {
        _ if busy(error) => LiveRefusal::Busy,
        ParticipantControlError::Cancelled => LiveRefusal::Stale,
        ParticipantControlError::Deadline => LiveRefusal::Expired,
        _ => LiveRefusal::Forbidden,
    }
}

/// Core's observation, reduced to C1's decision: only `NotRequired` lets
/// readiness proceed (MediaOnly confirmation); everything else is pending.
pub(crate) fn confirmation(observed: EndpointConfirmationObservation) -> Confirmation {
    match observed {
        EndpointConfirmationObservation::NotRequired => Confirmation::NotRequired,
        _ => Confirmation::Pending,
    }
}

/// C1b: after a Core call was refused `MetadataBusy`, deliver one
/// `CoreAvailable` for `original` once rvoip released a control metadata
/// lock that refused this call. Replaces the old 20 ms
/// try-lock retry; nothing fires on a timer.
pub(crate) fn core_available_on_release(
    runtime: &tokio::runtime::Handle,
    events: OwnerEventPump,
    slot: SlotRef,
    original: String,
    refused: metadata_release::Refused,
    cancel: CancellationToken,
) {
    runtime.spawn(async move {
        // A cancelled replace raises nothing, even when a release is ready.
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {}
            _ = refused.released() => {
                events.send(slot, OwnerEvent::CoreAvailable { original });
            }
        }
    });
}

/// [`ParticipantControl`] over rvoip participant control.
pub(crate) struct RvoipParticipantControl {
    runtime: tokio::runtime::Handle,
    events: OwnerEventPump,
    entries: Mutex<BTreeMap<String, Arc<Entry>>>,
}

impl RvoipParticipantControl {
    pub(crate) fn new(runtime: tokio::runtime::Handle, events: OwnerEventPump) -> Self {
        Self {
            runtime,
            events,
            entries: Mutex::default(),
        }
    }

    /// Registers the staged replacement of `original` on `connection` and
    /// starts its confirmation watcher. A second registration of the same
    /// replace is refused.
    pub(crate) fn register(
        &self,
        original: &str,
        connection: &str,
        staged: Staged,
    ) -> Result<(), LiveRefusal> {
        let mut entries = lock(&self.entries);
        if entries.contains_key(original) {
            return Err(LiveRefusal::Busy);
        }
        let entry = Arc::new(Entry {
            original: original.to_owned(),
            connection: connection.to_owned(),
            cancel: staged.handle.cancellation(),
            staged,
            plan: Mutex::default(),
            activation: Mutex::default(),
            audio: Mutex::default(),
            endpoint: Mutex::default(),
            probe: Mutex::default(),
            duplex: Arc::default(),
        });
        self.watch_confirmation(&entry);
        entries.insert(original.to_owned(), entry);
        Ok(())
    }

    /// The Core replacement handle of `original`, for the telephone legs
    /// (C4 `SipLegs`): the canonical Core, the Session, the staged device
    /// replacement and the owner's held authority, so the SIP adapter can
    /// allocate, invite, run resources and phases and cut on the same
    /// handle C1 prepared. `None` until the replace is registered.
    pub(crate) fn core_replacement(&self, original: &str) -> Option<CoreReplacement> {
        let entry = self.entry(original, None)?;
        let s = &entry.staged;
        Some(CoreReplacement {
            slot: s.slot,
            core: s.core.clone(),
            session: s.session.clone(),
            handle: s.handle.clone(),
            authority: s.authority.clone(),
            connection: entry.connection.clone(),
        })
    }

    /// Ends a replace: stops its probe and watchers and drops its rvoip
    /// handles (which closes the private preroll and decoder preparation).
    pub(crate) fn forget(&self, original: &str) {
        if let Some(entry) = lock(&self.entries).remove(original) {
            entry.cancel.cancel();
            if let Some(probe) = lock(&entry.probe).take() {
                probe.cancel();
            }
        }
    }

    /// Interrupts the replace's outstanding release waits (the owner's
    /// deadline passed); the call in flight returns `Expired`.
    pub(crate) fn interrupt(&self, original: &str) {
        if let Some(entry) = lock(&self.entries).get(original) {
            entry.cancel.cancel();
        }
    }

    pub(crate) fn preparation_operation(&self, original: &str) -> Option<String> {
        let entry = self.entry(original, None)?;
        let id = lock(&entry.activation).as_ref()?.operation_id().to_owned();
        Some(id)
    }

    /// The exact live preroll the signed decoder challenge must prove.
    pub(crate) fn audio_preparation(
        &self,
        original: &str,
    ) -> Option<Arc<AudioReplacementPreparation>> {
        let entry = self.entry(original, None)?;
        let audio = lock(&entry.audio).clone();
        audio
    }

    pub(crate) fn decoder_observed(&self, original: &str, on: bool) {
        if let Some(entry) = self.entry(original, None) {
            self.endpoint_event(&entry, EndpointSignal::DecoderObserved, on);
        }
    }

    fn entry(&self, original: &str, connection: Option<&str>) -> Option<Arc<Entry>> {
        lock(&self.entries)
            .get(original)
            .filter(|e| connection.is_none_or(|c| c == e.connection))
            .cloned()
    }

    fn endpoint_event(&self, entry: &Entry, signal: EndpointSignal, on: bool) {
        self.events.send(
            entry.staged.slot,
            OwnerEvent::EndpointMedia {
                original: entry.original.clone(),
                connection: entry.connection.clone(),
                signal,
                on,
            },
        );
    }

    /// After a busy refusal: one `CoreAvailable` once Core's metadata is
    /// released. Refuse an unobservable wait instead of spinning.
    fn on_release(&self, entry: &Arc<Entry>, refused: metadata_release::Refused) -> ControlError {
        if refused.is_empty() {
            return ControlError::Refused("unobserved metadata contention");
        }
        core_available_on_release(
            &self.runtime,
            self.events.clone(),
            entry.staged.slot,
            entry.original.clone(),
            refused,
            entry.cancel.clone(),
        );
        ControlError::MetadataBusy
    }

    /// Runs `call` until it is not refused busy, waiting only for Core's
    /// metadata release between attempts. Interrupted: `Expired`.
    fn on_release_retry<T>(
        &self,
        entry: &Entry,
        mut call: impl FnMut() -> Result<Option<T>, LiveRefusal>,
    ) -> Result<T, LiveRefusal> {
        loop {
            let (result, refused) = metadata_release::recording(&mut call);
            if let Some(value) = result? {
                return Ok(value);
            }
            if refused.is_empty() {
                return Err(LiveRefusal::Missing("metadata release"));
            }
            let cancel = entry.cancel.clone();
            let interrupted = self.runtime.block_on(async move {
                tokio::select! {
                    _ = cancel.cancelled() => true,
                    _ = refused.released() => false,
                }
            });
            if interrupted {
                return Err(LiveRefusal::Expired);
            }
        }
    }

    fn on_lock_release_retry<T>(
        &self,
        entry: &Entry,
        mut call: impl FnMut() -> Result<T, ParticipantControlError>,
    ) -> Result<T, LiveRefusal> {
        loop {
            match lock_release::attempt(lock_release::held_lock_conflict, &mut call) {
                lock_release::Step::Ready(value) => return Ok(value),
                lock_release::Step::Refuse(error) => return Err(refusal(&error)),
                lock_release::Step::Wait(refused) => {
                    let cancel = entry.cancel.clone();
                    self.runtime
                        .block_on(
                            async move { lock_release::released(refused, &[&cancel], None).await },
                        )
                        .map_err(|stop| match stop {
                            lock_release::Stop::NoSignal => {
                                LiveRefusal::Missing("metadata release")
                            }
                            _ => LiveRefusal::Expired,
                        })?;
                }
            }
        }
    }

    fn held(
        &self,
        entry: &Entry,
        phase: HeldPhase,
    ) -> Result<Box<dyn Any + Send + Sync>, LiveRefusal> {
        entry.staged.authority.held(phase)
    }

    fn watch_confirmation(&self, entry: &Arc<Entry>) {
        let events = self.events.clone();
        let handle = entry.staged.handle.clone();
        let (slot, original, connection, cancel) = (
            entry.staged.slot,
            entry.original.clone(),
            entry.connection.clone(),
            entry.cancel.clone(),
        );
        self.runtime.spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = handle.confirmation_changed() => {}
                }
                events.send(
                    slot,
                    OwnerEvent::EndpointMedia {
                        original: original.clone(),
                        connection: connection.clone(),
                        signal: EndpointSignal::ConfirmationChanged,
                        on: true,
                    },
                );
            }
        });
    }

    /// Duplex I/O edges from the endpoint's decoded/delivered notifications.
    fn watch_duplex(&self, entry: &Arc<Entry>, endpoint: Arc<AudioEndpointPreparation>) {
        let events = self.events.clone();
        let last = entry.duplex.clone();
        let (slot, original, connection, cancel) = (
            entry.staged.slot,
            entry.original.clone(),
            entry.connection.clone(),
            entry.cancel.clone(),
        );
        self.runtime.spawn(async move {
            loop {
                let changed = endpoint.duplex_changed();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let now = endpoint.has_duplex_io();
                let edge = {
                    let mut last = lock(&last);
                    let edge = *last != Some(now);
                    *last = Some(now);
                    edge
                };
                if edge {
                    events.send(
                        slot,
                        OwnerEvent::EndpointMedia {
                            original: original.clone(),
                            connection: connection.clone(),
                            signal: EndpointSignal::DuplexIo,
                            on: now,
                        },
                    );
                }
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = &mut changed => {}
                }
            }
        });
    }

    /// The first real remote audio delivered on the private preroll.
    fn watch_delivery(&self, entry: &Arc<Entry>, audio: Arc<AudioReplacementPreparation>) {
        let events = self.events.clone();
        let (slot, original, connection, cancel) = (
            entry.staged.slot,
            entry.original.clone(),
            entry.connection.clone(),
            entry.cancel.clone(),
        );
        self.runtime.spawn(async move {
            loop {
                let changed = audio.delivered_changed();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if audio.has_delivered_remote_audio() {
                    events.send(
                        slot,
                        OwnerEvent::EndpointMedia {
                            original,
                            connection,
                            signal: EndpointSignal::RemoteAudioDelivered,
                            on: true,
                        },
                    );
                    return;
                }
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = &mut changed => {}
                }
            }
        });
    }

    /// Start the private decoder preparation for this replace (C1
    /// `StartEndpoint`) and its duplex watcher.
    pub(crate) fn start_endpoint(
        &self,
        original: &str,
        connection: &str,
    ) -> Result<(), LiveRefusal> {
        let entry = self
            .entry(original, Some(connection))
            .ok_or(LiveRefusal::Missing("staged replacement"))?;
        let operation = lock(&entry.activation)
            .as_ref()
            .map(|a| a.operation_id().to_owned())
            .ok_or(LiveRefusal::Missing("activation"))?;
        let s = &entry.staged;
        // Core reports a held preparation lock as `Conflict`; wait for the
        // lock it recorded, as for `MetadataBusy`.
        let endpoint = self.on_lock_release_retry(&entry, || {
            s.core.prepare_staged_audio_endpoint(
                &s.session,
                s.handle.prepared_binding().binding().connection(),
                &operation,
            )
        })?;
        let endpoint = Arc::new(endpoint);
        *lock(&entry.endpoint) = Some(endpoint.clone());
        self.watch_duplex(&entry, endpoint);
        s.trace("endpoint", "prepared");
        Ok(())
    }

    /// Neutral preparation audio on or off (C1 `Probe`). The probe is a
    /// paced media stream of host-generated silence on the replacement's
    /// negotiated audio binding, switched only by C1's events.
    pub(crate) fn probe(&self, original: &str, connection: &str, on: bool) {
        let Some(entry) = self.entry(original, Some(connection)) else {
            return;
        };
        let mut slot = lock(&entry.probe);
        if !on {
            if let Some(stop) = slot.take() {
                stop.cancel();
            }
            return;
        }
        if slot.is_some() {
            return;
        }
        let Some(operation) = lock(&entry.activation)
            .as_ref()
            .map(|a| a.operation_id().to_owned())
        else {
            return;
        };
        let stop = entry.cancel.child_token();
        *slot = Some(stop.clone());
        let controller = entry.staged.controller.clone();
        self.runtime
            .spawn(super::replace_probe::silence(controller, operation, stop));
    }
}

impl ParticipantControl for RvoipParticipantControl {
    // C2 and C3 control: not part of C1; still refused, nothing is sent.
    fn prepare(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn takeover(&self, _: &str, _: &CutPlan) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn discard(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn drain(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn retire(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn fence(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }

    fn attach(&self, original: &str, connection: &str) -> Result<(), ControlError> {
        let entry = self
            .entry(original, Some(connection))
            .ok_or(ControlError::Refused("staged replacement"))?;
        let held = self
            .held(&entry, HeldPhase::Attach)
            .map_err(|_| ControlError::Refused("authority"))?;
        let s = &entry.staged;
        let (result, refused) = self.runtime.block_on(metadata_release::recording_async(
            s.core
                .attach_staged_device_replacement_with_held(&s.handle, s.peer.clone(), &*held),
        ));
        s.trace("attach", result.as_ref().err().map_or("attached", kind));
        match result {
            Ok(()) => Ok(()),
            Err(e) if busy(&e) => Err(self.on_release(&entry, refused)),
            Err(e) => Err(ControlError::Refused(kind(&e))),
        }
    }

    fn plan(&self, original: &str, connection: &str) -> Result<Plan, LiveRefusal> {
        let entry = self
            .entry(original, Some(connection))
            .ok_or(LiveRefusal::Missing("staged replacement"))?;
        let s = &entry.staged;
        let plan = s
            .core
            .plan_staged_device_replacement_muted_activation(&s.handle)
            .inspect_err(|e| s.trace("plan", kind(e)))
            .map_err(|e| refusal(&e))?;
        let muted_only = plan.is_muted_endpoint_preparation();
        *lock(&entry.plan) = Some(plan);
        Ok(Plan { muted_only })
    }

    fn activate(
        &self,
        original: &str,
        connection: &str,
        plan: Plan,
    ) -> Result<Revisions, ControlError> {
        let entry = self
            .entry(original, Some(connection))
            .ok_or(ControlError::Refused("staged replacement"))?;
        let planned = lock(&entry.plan)
            .take()
            .filter(|p| p.is_muted_endpoint_preparation() == plan.muted_only)
            .ok_or(ControlError::Refused("plan"))?;
        let held = self
            .held(&entry, HeldPhase::Activate(planned.clone()))
            .map_err(|_| ControlError::Refused("authority"))?;
        let s = &entry.staged;
        let (result, refused) = self.runtime.block_on(metadata_release::recording_async(
            s.core
                .activate_staged_device_replacement_with_held(&s.handle, planned, &*held),
        ));
        s.trace(
            "activate",
            result.as_ref().err().map_or("activated", preroll_kind),
        );
        let handle = match result {
            Ok(handle) => handle,
            Err(e) if busy(&e) => {
                return Err(self.on_release(&entry, refused));
            }
            Err(e) => return Err(ControlError::Refused(kind(&e))),
        };
        let mut revisions = Revisions::default();
        for id in handle.commit().connections() {
            let controller = s
                .host
                .controller(id)
                .ok_or(ControlError::Refused("revision controller"))?;
            let pair = handle
                .commit()
                .revisions_for(&controller)
                .map_err(|_| ControlError::Refused("revision tuple"))?;
            revisions.by_connection.insert(id.as_str().to_owned(), pair);
        }
        *lock(&entry.activation) = Some(Arc::new(handle));
        Ok(revisions)
    }

    fn preroll(&self, original: &str, connection: &str) -> Result<(), LiveRefusal> {
        let entry = self
            .entry(original, Some(connection))
            .ok_or(LiveRefusal::Missing("staged replacement"))?;
        let activation = lock(&entry.activation)
            .clone()
            .ok_or(LiveRefusal::Missing("activation"))?;
        let s = &entry.staged;
        for id in activation.commit().connections() {
            if !s.host.observe_audience(id, activation.commit()) {
                s.trace("audience", "refused");
                return Err(LiveRefusal::Forbidden);
            }
        }
        self.on_release_retry(&entry, || s.authority.video(&self.runtime))?;
        let audio = self.on_release_retry(&entry, || {
            let held = self.held(
                &entry,
                HeldPhase::AudioPreroll {
                    expected_revision: s.controller.revision(),
                },
            )?;
            match s
                .core
                .prepare_staged_device_replacement_audio_with_held(&s.handle, &*held)
                .inspect_err(|e| s.trace("preroll", preroll_kind(e)))
            {
                Ok(AudioReplacementPreparationAttempt::Prepared(prepared)) => Ok(Some(prepared)),
                Ok(AudioReplacementPreparationAttempt::MetadataBusy { .. }) => Ok(None),
                Err(e) if busy(&e) => Ok(None),
                Err(e) => Err(refusal(&e)),
            }
        })?;
        let audio = Arc::new(audio);
        *lock(&entry.audio) = Some(audio.clone());
        self.watch_delivery(&entry, audio);
        s.trace("preroll", "prepared");
        Ok(())
    }

    fn observe(&self, original: &str, connection: &str) -> Result<Confirmation, ControlError> {
        let entry = self
            .entry(original, Some(connection))
            .ok_or(ControlError::Refused("staged replacement"))?;
        let held = self
            .held(&entry, HeldPhase::Signal)
            .map_err(|_| ControlError::Refused("authority"))?;
        let s = &entry.staged;
        let peer = s.peer.clone().ok_or(ControlError::Refused("peer"))?;
        let (observed, refused) = metadata_release::recording(|| {
            s.core
                .capture_device_replacement_event(
                    &s.handle,
                    DeviceReplacementSignalSource::NativePeer(peer),
                    DeviceReplacementEndpointEvent::MediaObserved,
                )
                .and_then(|event| event.observe_with_held(&*held))
        });
        match observed {
            Ok(observed) => {
                if observed == EndpointConfirmationObservation::BeforeAnswerOrMedia {
                    // Core does not see duplex media: send the duplex wait
                    // back, and let the next decoded packet re-raise it.
                    *lock(&entry.duplex) = Some(false);
                    self.endpoint_event(&entry, EndpointSignal::DuplexIo, false);
                }
                Ok(confirmation(observed))
            }
            Err(e) if busy(&e) => Err(self.on_release(&entry, refused)),
            Err(e) => Err(ControlError::Refused(kind(&e))),
        }
    }
}

#[cfg(test)]
#[path = "replace_participant_control_tests.rs"]
mod tests;
