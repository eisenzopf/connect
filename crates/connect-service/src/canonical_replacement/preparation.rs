//! Owned local continuation and discard-only duplex readiness before movement.
use super::*;
use super::{
    continuation::{Invocation, Phase},
    start::StartedReplacement,
};
mod audio;
mod audio_clock;
mod video;
use audio_clock::PreparationAudioClock;
use connect_store::{NativeReplacementMediaCapture, NativeReplacementMediaPhase as Step};
use rvoip_core::{
    orchestrator::participant_control::{
        DeviceReplacementEndpointEvent, DeviceReplacementSignalSource,
    },
    peer_admission::PeerAdmission,
    staged_streams::local_audio::LocalAudioPurpose,
};
#[cfg(feature = "test-support")]
fn preparation_custody_observation(
    invocation: &Invocation,
    phase: crate::canonical_media::preparation_custody_fixture::PreparationCustodyPhase,
) -> Option<crate::canonical_media::preparation_custody_fixture::PreparationCustodyObservation> {
    use crate::canonical_media::preparation_custody_fixture::{
        PreparationCustodyObservation, PreparationCustodyPhase,
    };
    if !matches!(
        (phase, &invocation.phase),
        (PreparationCustodyPhase::Attach, Phase::Attach)
            | (PreparationCustodyPhase::Signal, Phase::Signal(_))
            | (PreparationCustodyPhase::Activate, Phase::Activate(_))
    ) {
        return None;
    }
    let context = invocation.read.media().source().context();
    let source = invocation.entries.get(&ConnectionId::from_string(
        context.source_runtime_connection_id.clone(),
    ))?;
    let target = invocation.entries.get(&ConnectionId::from_string(
        context.retained_runtime_connection_id.clone(),
    ))?;
    Some(PreparationCustodyObservation {
        phase,
        operation_id: invocation.root.origin.request().operation_id.clone(),
        record_id: invocation.root.origin.record_id().into(),
        target: target.origin.clone(),
        source: source.origin.clone(),
        expires_at: invocation.read.expires_at(),
        cutoff: invocation.root.deadline.min(invocation.deadline),
    })
}
// Fixed enum labels only; never format nested/private error payloads. These
// cold error-only events preserve the existing admitted frame and drop order.
fn muted_core_kind(
    error: &rvoip_core::orchestrator::participant_control::ParticipantControlError,
) -> &'static str {
    use rvoip_core::orchestrator::participant_control::ParticipantControlError as E;
    use rvoip_core::participant_transitions::ParticipantTransitionError as T;
    use rvoip_core::staged_streams::StreamControlError as S;
    use rvoip_core::stream_lifecycle::MediaTransitionError as M;
    match error {
        E::Transition(error) => match error {
            T::Invalid => "participant-transition-invalid",
            T::Conflict => "participant-transition-conflict",
            T::Inactive => "participant-transition-inactive",
            T::OwnerMismatch => "participant-transition-owner-mismatch",
            T::NotReady => "participant-transition-not-ready",
            T::Capacity => "participant-transition-capacity",
            T::Ended => "participant-transition-ended",
        },
        E::Core(_) => "participant-core",
        E::Media(error) => match error {
            S::Model(error) => match error {
                M::Invalid => "media-model-invalid",
                M::Conflict => "media-model-conflict",
                M::Unsupported => "media-model-unsupported",
                M::Capacity => "media-model-capacity",
                M::Authority => "media-model-authority",
                M::NotReady => "media-model-not-ready",
                M::Expired => "media-model-expired",
            },
            S::Unsupported => "media-unsupported",
            S::Authority => "media-authority",
            S::NotRecipient => "media-not-recipient",
            S::Cancelled => "media-cancelled",
            S::Deadline => "media-deadline",
            S::NotReady => "media-not-ready",
            S::MetadataBusy => "media-metadata-busy",
            S::Backpressure => "media-backpressure",
            S::CleanupUnconfirmed => "media-cleanup-unconfirmed",
        },
        E::Unsupported => "participant-unsupported",
        E::Authority => "participant-authority",
        E::Cancelled => "participant-cancelled",
        E::Deadline => "participant-deadline",
    }
}
fn muted_stream_kind(error: &rvoip_core::staged_streams::StreamControlError) -> &'static str {
    use rvoip_core::staged_streams::StreamControlError as E;
    match error {
        E::Model(_) => "media-model",
        E::Unsupported => "media-unsupported",
        E::Authority => "media-authority",
        E::NotRecipient => "media-not-recipient",
        E::Cancelled => "media-cancelled",
        E::Deadline => "media-deadline",
        E::NotReady => "media-not-ready",
        E::MetadataBusy => "media-metadata-busy",
        E::Backpressure => "media-backpressure",
        E::CleanupUnconfirmed => "media-cleanup-unconfirmed",
    }
}
fn muted_refusal(
    root: &PreparedReplacement,
    stage: &'static str,
    kind: &str,
    effect_stage: &'static str,
) {
    tracing::debug!(target:"connect_service::original_replacement_terminal",
        boundary="muted-activation-refusal",stage,error_kind=kind,effect_stage,
        operation=%root.origin.request().operation_id,record=%root.origin.record_id(),
        connection=%root.handle.intent().replacement,"Original replacement terminal boundary");
}
// Registry custody follows the original tracked native media future.
struct NativeReplayCustody {
    runtime: crate::back_reference::BackRef<Runtime>,
    root: crate::back_reference::BackRef<PreparedReplacement>,
    #[cfg(feature = "test-support")]
    identity_probe: Option<Arc<crate::canonical_media::registry_probe::RegistryProbe>>,
}
impl Drop for NativeReplayCustody {
    fn drop(&mut self) {
        if std::thread::panicking() {
            if let Some(runtime) = self.runtime.upgrade() {
                runtime.retirement_failed.store(true, Ordering::Release);
            }
        }
        let Some(root) = self.root.upgrade() else {
            return;
        };
        // Uncommitted cancellation leaves custody with the existing watcher,
        // which records the exact stopped or uncertain target afterward.
        if root.handle.cancel() {
            return;
        }
        if let Some(runtime) = self.runtime.upgrade() {
            // The scoped pointer probe shares only the original committed
            // history and records registry identity rather than cleanup success.
            #[cfg(feature = "test-support")]
            let shadow = self.identity_probe.as_ref().map(|_| {
                Arc::new(PreparedReplacement {
                    role_projection: root.role_projection.clone(),
                    packet_cancellation: root.packet_cancellation.clone(),
                    handle: root.handle.clone(),
                    operator: root.operator.clone(),
                    receipt: root.receipt.clone(),
                    origin: root.origin.clone(),
                    plan: root.plan.clone(),
                    recorded: AtomicBool::new(root.recorded.load(Ordering::Acquire)),
                    wake: Default::default(),
                    failed_allocation: root.failed_allocation.clone(),
                    owner_shadow: Default::default(),
                    original_cleanup_facts: root.original_cleanup_facts.clone(),
                    public_discard: root.public_discard.clone(),
                    public_video: root.public_video.clone(),
                    deadline: root.deadline,
                    telephone: std::sync::Mutex::new(
                        root.telephone
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .clone(),
                    ),
                    allocated: std::sync::Mutex::new(
                        root.allocated
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .clone(),
                    ),
                })
            });
            let mut registry = runtime
                .replacements
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            #[cfg(feature = "test-support")]
            let original_present = registry
                .get(root.origin.record_id())
                .is_some_and(|current| Arc::ptr_eq(current, &root));
            #[cfg(feature = "test-support")]
            if original_present {
                if let Some(shadow) = &shadow {
                    registry.insert(root.origin.record_id().into(), shadow.clone());
                }
            }
            registry.retain(|_, current| {
                !std::sync::Weak::ptr_eq(&Arc::downgrade(current), &self.root)
            });
            #[cfg(feature = "test-support")]
            if let (Some(shadow), Some(probe)) = (&shadow, &self.identity_probe) {
                let key = root.origin.record_id();
                let survived = registry
                    .get(key)
                    .is_some_and(|current| Arc::ptr_eq(current, shadow));
                if survived {
                    registry.remove(key);
                }
                probe.store(
                    usize::from(original_present) | (usize::from(survived) << 1),
                    Ordering::Release,
                );
            }
        }
    }
}
impl Runtime {
    pub(super) fn queue_replacement_media(
        self: &Arc<Self>,
        root: Arc<PreparedReplacement>,
        started: Arc<StartedReplacement>,
        peer: Arc<PeerAdmission>,
    ) {
        let Ok(mut work) = self.work.lock() else {
            root.handle.cancel();
            return;
        };
        self.reap_control_work(&mut work);
        let native_custody = matches!(
            &started.lifecycle,
            super::webrtc::ReplacementLifecycle::Native(_)
        )
        .then(|| NativeReplayCustody {
            runtime: Arc::downgrade(self),
            root: Arc::downgrade(&root),
            #[cfg(feature = "test-support")]
            identity_probe: self
                .media
                .take_preparation_registry_probe_for_test(&format!(
                    "native-replay-identity:{}",
                    root.origin.request().operation_id
                )),
        });
        #[cfg(feature = "test-support")]
        let owner_probe = ["native-replay-unpolled", "native-replay-panic"]
            .into_iter()
            .enumerate()
            .find_map(|(kind, prefix)| {
                self.media
                    .take_preparation_registry_probe_for_test(&format!(
                        "{prefix}:{}",
                        root.origin.request().operation_id
                    ))
                    .map(|probe| (kind, probe))
            });
        #[cfg(feature = "test-support")]
        let worker_probe = owner_probe.clone();
        let runtime = self.clone();
        let future = async move {
            let _native_custody = native_custody;
            #[cfg(feature = "test-support")]
            if let Some((1, probe)) = worker_probe {
                probe.store(1, Ordering::Release);
                panic!("scoped original native preparation owner panic");
            }
            let diagnostic_started = tokio::time::Instant::now();
            let mut diagnostic_stage = "attach";
            let result = runtime
                .prepare_replacement_media(&root, &started, &peer, &mut diagnostic_stage)
                .await;
            // The preparation future returned; this event owns no invocation guards.
            tracing::debug!(target:"connect_service::original_replacement_terminal", boundary="service-preparation-return",
                operation=%root.origin.request().operation_id, record=%root.origin.record_id(),
                connection=%root.handle.intent().replacement,stage=diagnostic_stage,
                elapsed_us=diagnostic_started.elapsed().as_micros() as u64,
                result_code=?result.as_ref().err().map(|error|error.code.as_str()),
                "Original replacement terminal boundary");
            // The original preparation future and all its guards are gone.
            // A successful snapshot may include writes after public movement.
            started
                .policy
                .receive_diagnostics
                .terminal(&started.policy, result.is_ok());
            if let Err(error) = result {
                tracing::debug!(target:"connect_service::canonical_replacement",operation=%root.origin.request().operation_id,code=%error.code,"Private replacement preparation stopped");
                root.handle.cancel();
            }
        };
        #[cfg(feature = "test-support")]
        if let Some((0, probe)) = owner_probe {
            drop(work);
            drop(future);
            probe.store(1, Ordering::Release);
            return;
        }
        work.spawn(future);
    }
    pub(super) async fn continuation_read(
        &self,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        phase: Phase,
    ) -> Result<Invocation> {
        retry_metadata(&self.media.store, &self.stop, || {
            self.continuation_read_once(root, started, phase.clone())
        })
        .await
    }
    pub(super) async fn continuation_read_once(
        &self,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        phase: Phase,
    ) -> Result<Invocation> {
        // This Activate comes only from Core's strict muted singleton plan.
        // It preserves every original rule/controller and advances only the
        // dormant candidate. General movement Commit retains Write custody.
        let mutation = match &phase {
            Phase::Activate(plan) => !plan.is_muted_endpoint_preparation(),
            Phase::Commit(_) => true,
            // Freeze owns no durable/publication mutation; retain compatible
            // Readers, never OLD+NEW Writer over physical drain.
            Phase::FreezeVideo(_) => false,
            _ => false,
        };
        self.continuation_read_with_custody(root, started, phase, mutation)
            .await
    }
    /// Real compatible planning Readers only, never a final publication Writer.
    /// Used solely by grant-free managed-cut fact capture.
    pub(super) async fn continuation_read_for_commit_preparation(
        &self,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        plan: rvoip_core::orchestrator::participant_control::ManagedAudioDeviceReplacementPlan,
    ) -> Result<Invocation> {
        self.continuation_read_with_custody(root, started, Phase::Commit(plan), false)
            .await
    }
    async fn continuation_read_with_custody(
        &self,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        phase: Phase,
        mutation: bool,
    ) -> Result<Invocation> {
        let entries = self
            .media
            .scene_entries(&root.origin.request().session_id)
            .map_err(|_| Error::forbidden())?;
        let sources = entries
            .values()
            .map(|entry| entry.origin.clone())
            .collect::<Vec<_>>();
        let store = self.media.store.clone();
        let origin = started
            .policy
            .origin
            .get()
            .cloned()
            .ok_or_else(Error::forbidden)?;
        let commit_entry = mutation && matches!(&phase, Phase::Commit(_));
        let read = store_call(move || {
            if commit_entry {
                store.try_native_replacement_commit_scene_write(&origin, &sources)
            } else if mutation {
                store.try_native_replacement_scene_write(&origin, &sources)
            } else {
                store.try_native_replacement_scene_read(&origin, &sources)
            }
        }).await.map_err(|error| {tracing::debug!(target:"connect_service::canonical_replacement",code=%error.code,detail=%error.message,"Replacement scene read deferred");error})?;
        let deadline = tokio::time::Instant::now()
            + Duration::from_secs(
                (read.media().source().expires_at() - chrono::Utc::now().timestamp()).max(0) as u64,
            );
        let source_phone = self
            .media
            .replacement_telephone_source(read.media().source())
            .map_err(|_| Error::forbidden())?;
        Ok(Invocation {
            entries,
            source_phone,
            policy: started.policy.clone(),
            root: root.clone(),
            read: Arc::new(read),
            phase,
            deadline,
            final_turn: false,
            managed_capture: false,
            final_sip_route: None,
            retained_sip: Arc::default(),
        })
    }
    async fn begin_continuation(
        &self,
        started: &StartedReplacement,
        i: &Invocation,
        phase: Step,
    ) -> Result<connect_store::NativeReplacementMediaAttempt> {
        tracing::debug!(target: "connect_service::replacement_phase_trace",
            operation = %i.root.origin.request().operation_id, ?phase, "Replacement phase begin requested");
        let store = self.media.store.clone();
        let origin = started
            .policy
            .origin
            .get()
            .cloned()
            .ok_or_else(Error::forbidden)?;
        let read = i.read.clone();
        let candidate_only =
            matches!(&i.phase, Phase::Activate(plan) if plan.is_muted_endpoint_preparation());
        let result = store_call(move || {
            if phase == Step::Activate && candidate_only {
                store.begin_native_replacement_candidate_activation(origin, &read)
            } else {
                store.begin_native_replacement_scene_media_phase(origin, phase, &read)
            }
        })
        .await;
        tracing::debug!(target: "connect_service::replacement_phase_trace",
            operation = %i.root.origin.request().operation_id, ?phase,
            code = ?result.as_ref().err().map(|error| error.code.as_str()), "Replacement phase begin returned");
        result
    }
    async fn save_continuation(
        &self,
        root: &PreparedReplacement,
        started: &StartedReplacement,
        phase: Step,
        capture: NativeReplacementMediaCapture,
    ) -> Result<()> {
        let capture = Arc::new(capture);
        started
            .phases
            .lock()
            .map_err(|_| Error::storage())?
            .push(capture.clone());
        tracing::debug!(target: "connect_service::replacement_phase_trace",
            operation = %root.origin.request().operation_id, ?phase, "Replacement phase recording requested");
        let result = retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let capture = capture.clone();
            store_call(move || store.record_native_replacement_media_phase(&capture))
        })
        .await;
        tracing::debug!(target: "connect_service::replacement_phase_trace",
            operation = %root.origin.request().operation_id, ?phase,
            code = ?result.as_ref().err().map(|error| error.code.as_str()), "Replacement phase recording returned");
        result?;
        if phase == Step::Readiness {
            if let Some(shadow) = root.owner_shadow.get() {
                shadow.ready();
            }
        }
        Ok(())
    }
    async fn muted_activation_read<'a>(
        &self,
        root: &'a Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        until: tokio::time::Instant,
    ) -> Result<(tokio::sync::MutexGuard<'a, ()>, Invocation)> {
        super::projection::read(
            crate::canonical_consultation::MovementWait::new(&self.media.store),
            &root.role_projection,
            &self.stop,
            until,
            || async {
                let plan = self
                    .core
                    .plan_staged_device_replacement_muted_activation(&root.handle)
                    .map_err(super::projection::core_plan_error)?;
                self.continuation_read_once(root, started, Phase::Activate(plan))
                    .await
            },
        )
        .await
        .map_err(|error| {
            muted_refusal(
                root,
                "muted-planning-admission",
                &error.code,
                "before-core-activate",
            );
            error
        })
    }

    async fn prepare_replacement_media(
        self: &Arc<Self>,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        peer: &Arc<PeerAdmission>,
        diagnostic_stage: &mut &'static str,
    ) -> Result<()> {
        {
            *diagnostic_stage = "attach-initial-admission";
            tracing::debug!(target:"connect_service::canonical_replacement",operation=%root.origin.request().operation_id,stage="attach-fence","Replacement continuation");
            // One cutoff covers both admissions and the actual Core attach.
            // Neither fresh authority nor a metadata retry renews this phase.
            let until = root
                .deadline
                .min(tokio::time::Instant::now() + Duration::from_secs(5));
            let (roles, i) = super::projection::read(
                crate::canonical_consultation::MovementWait::new(&self.media.store),
                &root.role_projection,
                &self.stop,
                until,
                || self.continuation_read_once(root, started, Phase::Attach),
            )
            .await?;
            tracing::debug!(target:"connect_service::canonical_replacement",operation=%root.origin.request().operation_id,stage="attach-begin","Replacement continuation");
            *diagnostic_stage = "attach-effect-reservation";
            let attempt = self.begin_continuation(started, &i, Step::Attach).await?;
            let expected = attempt.expected()?;
            let until = until.min(i.deadline);
            // The original SQL/effect reservation is durable. Release every
            // read alias and the coordinator before fresh current acquisition.
            drop(i);
            drop(roles);
            *diagnostic_stage = "attach-current-admission";
            let admission = super::projection::read(
                crate::canonical_consultation::MovementWait::new(&self.media.store),
                &root.role_projection,
                &self.stop,
                until,
                || self.continuation_read_once(root, started, Phase::Attach),
            )
            .await;
            let (roles, mut i) = match admission {
                Ok(admitted) => admitted,
                Err(error) => {
                    // No Core attach was entered. Retain only this original
                    // attempt's conservative capture; never issue another ID.
                    if let Err(record_error) = self
                        .save_continuation(root, started, Step::Attach, attempt.uncertain())
                        .await
                    {
                        tracing::debug!(target:"connect_service::canonical_replacement",
                            operation=%root.origin.request().operation_id,code=%record_error.code,
                            "Original unentered attach capture remains owned after recording refusal");
                    }
                    return Err(error);
                }
            };
            i.deadline = i.deadline.min(until);
            #[cfg(feature = "test-support")]
            if let Some(probe) = self.media.take_preparation_custody_probe_for_test(
                &root.origin.request().operation_id,
                crate::canonical_media::preparation_custody_fixture::PreparationCustodyPhase::Attach,
            ) {
                probe.pause(&self.stop, &root.handle.cancellation(), root.deadline.min(i.deadline),
                    preparation_custody_observation(&i, crate::canonical_media::preparation_custody_fixture::PreparationCustodyPhase::Attach)).await;
            }
            *diagnostic_stage = "attach-core";
            let result = self
                .core
                .attach_staged_device_replacement_with_held(&root.handle, Some(peer.clone()), &i)
                .await;
            drop(i);
            let capture = if result.is_ok() {
                attempt.applied(expected)?
            } else {
                attempt.uncertain()
            };
            *diagnostic_stage = "attach-outcome-recording";
            super::projection::record(
                roles,
                self.save_continuation(root, started, Step::Attach, capture),
            )
            .await?;
            *diagnostic_stage = "attach-core-result";
            result.map_err(|e|{tracing::debug!(target:"connect_service::canonical_replacement",?e,"Replacement attach refused");Error::forbidden()})?;
        }
        *diagnostic_stage = "muted-activation";

        let (context, source_phone) = {
            let planning_until = root
                .deadline
                .min(tokio::time::Instant::now() + Duration::from_secs(5));
            let (mut roles, mut i) = self
                .muted_activation_read(root, started, planning_until)
                .await?;
            let Phase::Activate(mut plan) = i.phase.clone() else {
                return Err(Error::forbidden());
            };
            let candidate_only = plan.is_muted_endpoint_preparation();
            let until = root.deadline.min(i.deadline);
            i.deadline = until;
            let attempt = self
                .begin_continuation(started, &i, Step::Activate)
                .await
                .map_err(|error| {
                    muted_refusal(root, "muted-begin", &error.code, "activate-begin-called");
                    error
                })?;
            let expected = attempt.expected().map_err(|error| {
                muted_refusal(root, "muted-expected", &error.code, "after-activate-begin");
                error
            })?;
            #[cfg(feature = "test-support")]
            if let Some(probe) = self.media.take_preparation_custody_probe_for_test(
                &root.origin.request().operation_id,
                crate::canonical_media::preparation_custody_fixture::PreparationCustodyPhase::Activate,
            ) {
                probe.pause(&self.stop, &root.handle.cancellation(), root.deadline.min(i.deadline),
                    preparation_custody_observation(&i, crate::canonical_media::preparation_custody_fixture::PreparationCustodyPhase::Activate)).await;
            }
            let mut events = crate::canonical_consultation::MovementWait::new(&self.media.store);
            let result = loop {
                if let Err(error) = events.arm() {
                    drop(i);
                    drop(roles);
                    self.save_continuation(root, started, Step::Activate, attempt.uncertain())
                        .await?;
                    return Err(error);
                }
                let result = events
                    .turn(self.core.activate_staged_device_replacement_with_held(
                        &root.handle,
                        plan,
                        &i,
                    ))
                    .await;
                let Err(error) = &result else { break result };
                muted_refusal(
                    root,
                    "muted-core-activate",
                    muted_core_kind(error),
                    "activate-called",
                );
                // In the sealed singleton, MetadataBusy can only precede
                // publication. Keep the original ledger attempt, and release
                // both readers before waiting for fresh current authority.
                if !candidate_only || !super::projection::is_core_metadata_busy(error) {
                    break result;
                }
                drop(i);
                drop(roles);
                let cancel = root.handle.cancellation();
                let fresh = tokio::select! { biased;
                    _ = self.stop.cancelled() => Err(Error::forbidden()),
                    _ = cancel.cancelled() => Err(Error::forbidden()),
                    _ = tokio::time::sleep_until(until) =>
                        Err(super::projection::busy()),
                    _ = events.changed(true) =>
                        self.muted_activation_read(root, started, until).await,
                };
                let (next_roles, mut next) = match fresh {
                    Ok(current) => current,
                    Err(error) => {
                        self.save_continuation(root, started, Step::Activate, attempt.uncertain())
                            .await?;
                        return Err(error);
                    }
                };
                next.deadline = next.deadline.min(until);
                match &next.phase {
                    Phase::Activate(fresh_plan) if fresh_plan.is_muted_endpoint_preparation() => {
                        plan = fresh_plan.clone();
                    }
                    _ => {
                        drop(next);
                        drop(next_roles);
                        self.save_continuation(root, started, Step::Activate, attempt.uncertain())
                            .await?;
                        return Err(Error::forbidden());
                    }
                }
                roles = next_roles;
                i = next;
            };
            let revisions = match &result {
                Ok(context) => (|| -> Result<_> {
                    let mut observed = std::collections::BTreeMap::new();
                    for id in context.commit().connections() {
                        let controller = if id.as_str()
                            == i.read
                                .media()
                                .source()
                                .context()
                                .source_runtime_connection_id
                            && i.source_phone.is_some()
                        {
                            i.source_phone
                                .as_ref()
                                .ok_or_else(Error::forbidden)?
                                .controller()
                                .map_err(|_| Error::forbidden())?
                        } else {
                            self.connection_media_controller(id).map_err(|error| {
                                muted_refusal(
                                    root,
                                    "muted-revision-controller",
                                    &error.code,
                                    "after-activate-returned",
                                );
                                error
                            })?
                        };
                        let revisions =
                            context
                                .commit()
                                .revisions_for(&controller)
                                .map_err(|error| {
                                    muted_refusal(
                                        root,
                                        "muted-revision-tuple",
                                        muted_stream_kind(&error),
                                        "after-activate-returned",
                                    );
                                    Error::forbidden()
                                })?;
                        observed.insert(id.as_str().to_owned(), revisions);
                    }
                    if candidate_only {
                        i.read.capture_candidate_only_activation_revisions(observed)
                    } else {
                        i.read.capture_activation_revisions(
                            observed
                                .into_iter()
                                .map(|(id, (_, after))| (id, after))
                                .collect(),
                        )
                    }
                    .map_err(|error| {
                        muted_refusal(
                            root,
                            "muted-audience-capture",
                            &error.code,
                            "after-activate-returned",
                        );
                        error
                    })
                })()
                .map(Some),
                Err(_) => Ok(None),
            };
            let source_phone = i.source_phone.clone();
            drop(i);
            let (capture, revision_error) = match revisions {
                Ok(Some(revisions)) => (
                    attempt
                        .applied(expected)
                        .map_err(|error| {
                            muted_refusal(
                                root,
                                "muted-applied-capture",
                                &error.code,
                                "after-activate-returned",
                            );
                            error
                        })?
                        .with_audience_revisions(revisions)
                        .map_err(|error| {
                            muted_refusal(
                                root,
                                "muted-audience-attribution",
                                &error.code,
                                "after-activate-returned",
                            );
                            error
                        })?,
                    None,
                ),
                Ok(None) => (attempt.uncertain(), None),
                Err(error) => {
                    muted_refusal(
                        root,
                        "muted-revision-capture-return",
                        &error.code,
                        "after-activate-returned",
                    );
                    (attempt.uncertain(), Some(error))
                }
            };
            super::projection::record(
                roles,
                self.save_continuation(root, started, Step::Activate, capture),
            )
            .await
            .map_err(|error| {
                muted_refusal(
                    root,
                    "muted-historical-record",
                    &error.code,
                    "activation-capture-record-called",
                );
                error
            })?;
            if let Some(error) = revision_error {
                return Err(error);
            }
            let context=result.map_err(|e|{tracing::debug!(target:"connect_service::canonical_replacement",?e,"Replacement private activation refused");Error::forbidden()})?;
            (context, source_phone)
        };
        *diagnostic_stage = "audience-observation";

        for id in context.commit().connections() {
            if let Some(phone) = source_phone
                .as_ref()
                .filter(|p| p.connection().is_ok_and(|connection| &connection == id))
            {
                phone
                    .observe_audience(context.commit())
                    .map_err(|_| Error::forbidden())?;
            } else {
                self.observe_native_audio_audience_commit(id, context.commit())
                    .map_err(|_| Error::forbidden())?;
            }
        }
        *diagnostic_stage = "public-video-reservation";

        self.prepare_public_video_reservation(root, started, peer)
            .await?;
        if let Some(gate) = &started.policy.readiness {
            if let Some(request) = super::movement::replacement_video(&root.plan)? {
                let request = root.public_video.private_preview_request(request)?;
                if !request.receivers.is_empty() {
                    *diagnostic_stage = "private-video";

                    let preparation = self.prepare_private_video(root, started, &request).await?;
                    for source in preparation.sources() {
                        retry_metadata(&self.media.store, &self.stop, || async {
                            started.policy.enroll_private_source(source)
                        })
                        .await?;
                    }
                    gate.preroll
                        .set(Arc::new(preparation))
                        .map_err(|_| Error::forbidden())?;
                }
            }
        }
        if let Some(gate) = &started.policy.readiness {
            *diagnostic_stage = "private-audio";

            let prepared = self.prepare_private_audio(root, started).await?;
            for source in prepared.sources() {
                retry_metadata(&self.media.store, &self.stop, || async {
                    started.policy.enroll_private_source(source)
                })
                .await?;
            }
            gate.audio_preroll
                .set(Arc::new(prepared))
                .map_err(|_| Error::forbidden())?;
        }
        let input = started
            .policy
            .origin
            .get()
            .cloned()
            .ok_or_else(Error::forbidden)?;
        let snapshot = retry_metadata(&self.media.store, &self.stop, || async {
            self.media
                .store
                .try_register_native_preparation_snapshot(input.clone())
        })
        .await?;
        let snapshot = Arc::new(snapshot);
        retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let snapshot = snapshot.clone();
            store_call(move || store.try_prepare_replacement_preparation(&snapshot))
        })
        .await?;
        self.follow_in_session_owner(root);
        started
            .policy
            .preparation_snapshot
            .set(snapshot)
            .map_err(|_| Error::forbidden())?;
        started
            .policy
            .preparation_operation
            .set(context.operation_id().to_owned())
            .map_err(|_| Error::forbidden())?;
        *diagnostic_stage = "start-private-lifecycle";

        started.lifecycle.start_private(&started.policy)?;
        tracing::debug!(target: "connect_service::replacement_phase_trace",
            operation = %root.origin.request().operation_id, "Replacement decoder preparation requested");
        *diagnostic_stage = "endpoint-decoder-preparation";

        let preparation = retry_metadata(&self.media.store, &self.stop, || async {
            self.core
                .prepare_staged_audio_endpoint(
                    &SessionId::from_string(root.origin.request().session_id.clone()),
                    root.handle.prepared_binding().binding().connection(),
                    context.operation_id(),
                )
                .map_err(|error| {
                    tracing::debug!(target:"connect_service::canonical_replacement",?error,"Private replacement decoder deferred");
                    Error::new("authority-busy","Private endpoint decoder is not yet available")
                })
        })
        .await?;
        tracing::debug!(target: "connect_service::replacement_phase_trace",
            operation = %root.origin.request().operation_id, "Replacement decoder preparation returned");
        let preparation = Arc::new(preparation);
        started
            .preparation
            .set(preparation.clone())
            .map_err(|_| Error::forbidden())?;
        *diagnostic_stage = "endpoint-audio-binding";

        let binding = started
            .controller
            .active_bindings()
            .into_iter()
            .find(|b| b.negotiated.requested.medium == rvoip_core::stream_lifecycle::Medium::Audio)
            .ok_or_else(Error::forbidden)?;
        let rvoip_core::stream_lifecycle::MediaFormat::Encoded { clock_rate_hz, .. } =
            &binding.negotiated.format
        else {
            return Err(Error::forbidden());
        };
        let rate = *clock_rate_hz;
        let mut audio_clock = PreparationAudioClock::new(rate, tokio::time::Instant::now())?;

        *diagnostic_stage = "wait-private-duplex";

        let cancellation = root.handle.cancellation();
        let mut waiting_reported = false;
        let mut duplex_reported = false;
        loop {
            tokio::select! { biased;
                _ = self.stop.cancelled() => { *diagnostic_stage = "runtime-cancelled"; return Ok(()); },
                _ = cancellation.cancelled() => { *diagnostic_stage = "root-cancelled"; return Ok(()); },
                _ = tokio::time::sleep_until(root.deadline) => {
                    *diagnostic_stage = "private-duplex-deadline";
                    return Err(Error::new("expired", "Original replacement preparation deadline elapsed"));
                },
                _ = tokio::time::sleep_until(audio_clock.next_due()) => {},
            }
            let Some(timestamp_rtp) = audio_clock.take_due(tokio::time::Instant::now()) else {
                continue;
            };
            // Core's first successful writer completion can precede the new
            // peer's decoded-media observation. Keep the same purpose-scoped
            // preparation audio available while that original report is pending;
            // otherwise the peer can wait for packets that we stopped sending.
            let waiting_for_decoder = started
                .policy
                .readiness
                .as_ref()
                .is_some_and(|gate| !gate.observed());
            if !preparation.has_duplex_io() || waiting_for_decoder {
                if !waiting_reported {
                    waiting_reported = true;
                    tracing::debug!(target: "connect_service::replacement_phase_trace",
                        operation = %root.origin.request().operation_id, "Replacement endpoint waiting for duplex activity");
                }
                // Neutral probes cannot compete with the same receiver's real
                // remote mix once its existing guarded writer actually delivered.
                // This metadata is not enqueue, a grant, or decoder readiness.
                let has_remote_audio = started
                    .policy
                    .readiness
                    .as_ref()
                    .and_then(|gate| gate.audio_preroll.get())
                    .is_some_and(|p| p.has_delivered_remote_audio());
                if !has_remote_audio {
                    let _ = started.controller.try_queue_local_silence(
                        &binding.negotiated.requested.logical_id,
                        LocalAudioPurpose::EndpointPreparation {
                            operation_id: context.operation_id().into(),
                        },
                        timestamp_rtp,
                    );
                }
                continue;
            }
            // The original endpoint remains public until its new peer has
            // actually decoded this challenge's audio and first video frame.
            // The signed report alone cannot bypass Core private route pins.
            if !duplex_reported {
                duplex_reported = true;
                tracing::debug!(target: "connect_service::replacement_phase_trace",
                    operation = %root.origin.request().operation_id, "Replacement endpoint duplex activity observed");
            }
            *diagnostic_stage = "duplex-signal-current-read";

            let i = self
                .continuation_read(
                    root,
                    started,
                    Phase::Signal(DeviceReplacementEndpointEvent::MediaObserved),
                )
                .await?;
            #[cfg(feature = "test-support")]
            if let Some(probe) = self.media.take_preparation_custody_probe_for_test(
                &root.origin.request().operation_id,
                crate::canonical_media::preparation_custody_fixture::PreparationCustodyPhase::Signal,
            ) {
                probe.pause(&self.stop, &cancellation, root.deadline.min(i.deadline),
                    preparation_custody_observation(&i, crate::canonical_media::preparation_custody_fixture::PreparationCustodyPhase::Signal)).await;
            }
            *diagnostic_stage = "duplex-signal-observe";

            let observed = self
                .core
                .capture_device_replacement_event(
                    &root.handle,
                    DeviceReplacementSignalSource::NativePeer(peer.clone()),
                    DeviceReplacementEndpointEvent::MediaObserved,
                )
                .and_then(|event| event.observe_with_held(&i));
            let observed = match observed {
                Ok(observed) => observed,
                Err(error) if super::projection::is_core_metadata_busy(&error) => {
                    // Readiness uses try-locks while holding connection fences.
                    // Release this invocation before the next bounded poll and
                    // capture a fresh event with fresh current authority. The
                    // original root/deadline remain unchanged; no media phase
                    // or movement has been recorded by this observation.
                    drop(i);
                    tracing::debug!(target:"connect_service::canonical_replacement","Replacement readiness observation deferred by media contention");
                    continue;
                }
                Err(error) => {
                    tracing::debug!(target:"connect_service::canonical_replacement",?error,"Replacement actual media observation refused");
                    return Err(Error::forbidden());
                }
            };
            if !matches!(
                observed,
                rvoip_core::participant_transitions::EndpointConfirmationObservation::NotRequired
            ) {
                drop(i);
                continue;
            }
            // `observed` is the original Core observation, not an IO grant.
            // Positive journal reservation still needs fresh complete scene
            // custody; the observation itself is not an authorization grant.
            let until = root.deadline.min(i.deadline);
            drop(i);
            *diagnostic_stage = "duplex-signal-record";

            let (roles, mut recording) = super::projection::read(
                crate::canonical_consultation::MovementWait::new(&self.media.store),
                &root.role_projection,
                &self.stop,
                until,
                || {
                    self.continuation_read_once(
                        root,
                        started,
                        Phase::Signal(DeviceReplacementEndpointEvent::MediaObserved),
                    )
                },
            )
            .await?;
            recording.deadline = recording.deadline.min(until);
            let attempt = self
                .begin_continuation(started, &recording, Step::Readiness)
                .await?;
            let expected = attempt.expected()?;
            let capture = attempt.applied(expected)?;
            drop(recording);
            super::projection::record(
                roles,
                self.save_continuation(root, started, Step::Readiness, capture),
            )
            .await?;
            tracing::debug!(target:"connect_service::canonical_replacement",?observed,"Replacement actual private duplex readiness captured");
            *diagnostic_stage = "public-video-cut";

            self.activate_pre_cut_webrtc_bridge(root, started, peer)
                .await?;
            self.prepare_public_video_cut(root, started).await?;
            *diagnostic_stage = "managed-movement";

            return self.move_native_replacement(root, started).await;
        }
    }
}
