//! One actual managed switch followed only by captured metadata projection.
use super::*;
use super::{
    capture_recording::KnownCapture,
    continuation::{Invocation, Phase},
    start::StartedReplacement,
};
mod cold;
pub(super) mod cold_metadata;
mod final_current;
mod managed_final;
use connect_store::{NativeReplacementCommitNotSubmitted, NativeReplacementCommitUncertain};
use rvoip_core::{
    adapter::EndReason, participant_transitions::EndpointConfirmationPolicy,
    staged_streams::StreamControlError,
};
#[derive(Clone)]
pub(super) enum Capture {
    Known(Arc<KnownCapture>),
    Unknown(Arc<NativeReplacementCommitUncertain>),
    Refused(Arc<NativeReplacementCommitUncertain>),
    NotSubmitted(Arc<NativeReplacementCommitNotSubmitted>),
}
async fn reconcile_selected_metadata<T, F, Fut>(
    mut events: crate::canonical_consultation::MovementWait<'_>,
    lost: impl std::future::Future<Output = ()>,
    stop: &tokio_util::sync::CancellationToken,
    retain: impl Fn() -> bool,
    mut call: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    tokio::pin!(lost);
    loop {
        events.arm()?;
        let error = match events.turn(call()).await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if !matches!(
            error.code.as_str(),
            "authority-busy" | "storage-unavailable"
        ) || !retain()
        {
            return Err(error);
        }
        tokio::select! { biased;
            _ = stop.cancelled() => return Err(Error::forbidden()),
            _ = &mut lost => return Err(error),
            _ = events.changed(true) => {},
        }
        if !retain() {
            return Err(error);
        }
    }
}

impl Runtime {
    async fn stage_dormant_replacement_routes(
        &self,
        root: &Arc<PreparedReplacement>,
        adoption: &Arc<crate::canonical_media::replacement::ReplacementAdoption>,
        request: &rvoip_core::staged_streams::device_replacement::AudioDeviceReplacementRequest,
        until: tokio::time::Instant,
    ) {
        let result = async {
            let old = &request.source;
            let candidate = &request.admitted;
            let routes = self
                .core
                .staged_media_route_preparation_hints(
                    &rvoip_core::ids::SessionId::from_string(&root.origin.request().session_id),
                    old,
                )
                .map_err(super::projection::core_plan_error)?;
            // Existing OLD-selected hints only, with exact prospective ID
            // substitution. No authority, final-route or complete-set claim.
            let replace =
                |id: rvoip_core::ids::ConnectionId| if &id == old { candidate.clone() } else { id };
            let routes = routes
                .into_iter()
                .map(|(target, source)| (replace(target), source.map(&replace)))
                .collect();
            let adoption = adoption.clone();
            let stop = self.stop.clone();
            store_call(move || adoption.stage_dormant_media_routes(&routes, until, &stop)).await
        }
        .await;
        if let Err(error) = result {
            tracing::debug!(target:"connect_service::canonical_replacement",code=%error.code,
            "Cold dormant route hints deferred; original routing unchanged");
        }
    }

    async fn activate_dormant_replacement_routes(
        &self,
        adoption: &Arc<crate::canonical_media::replacement::ReplacementAdoption>,
        until: tokio::time::Instant,
    ) {
        let adoption = adoption.clone();
        let stop = self.stop.clone();
        if let Err(error) =
            store_call(move || adoption.activate_dormant_media_routes(until, &stop)).await
        {
            tracing::debug!(target:"connect_service::canonical_replacement",code=%error.code,
                "Dormant route activation deferred to the current control owner");
        }
    }

    async fn prepare_current_replacement_routes(
        &self,
        root: &Arc<PreparedReplacement>,
        adoption: &Arc<crate::canonical_media::replacement::ReplacementAdoption>,
        candidate: &rvoip_core::ids::ConnectionId,
    ) {
        // This returns only owned IDs. No Core, role or map guard enters SQL.
        let routes = self.core.staged_media_route_preparation_hints(
            &rvoip_core::ids::SessionId::from_string(&root.origin.request().session_id),
            candidate,
        );
        let result = match routes {
            Ok(routes) => {
                let adoption = adoption.clone();
                let stop = self.stop.clone();
                let until = root.deadline;
                store_call(move || adoption.prepare_current_media_routes(&routes, until, &stop))
                    .await
            }
            Err(error) => Err(super::projection::core_plan_error(error)),
        };
        // A known moved effect must still be recorded after any warmup refusal.
        // No success here is retained as a packet grant or readiness event.
        if let Err(error) = result {
            tracing::debug!(target:"connect_service::canonical_replacement",
                operation=%root.origin.request().operation_id, code=%error.code,
                "Current replacement route preparation deferred");
        }
    }

    /// After exact physical publication, retry only the same historical work.
    /// Retaining the already-selected route lends no further movement or Ready
    /// authority. Temporary SQL/role exclusion can outlast preparation.
    async fn reconcile_native_cut_metadata<T, F, Fut>(
        &self,
        adoption: &crate::canonical_media::replacement::ReplacementAdoption,
        admitted: &rvoip_core::ids::ConnectionId,
        mut call: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        reconcile_selected_metadata(
            crate::canonical_consultation::MovementWait::new(&self.media.store),
            watch::optional(self.native_release(admitted)),
            &self.stop,
            || adoption.retains_published_media_cut() && self.native_connection_live(admitted),
            &mut call,
        )
        .await
    }

    pub(super) async fn move_native_replacement(
        self: &Arc<Self>,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
    ) -> Result<()> {
        // One absolute phase bound, pinned before any fresh-plan retry. The
        // original root/source expiry and current Core/Store checks still cap it.
        let until = self.managed_publication_cutoff(
            root.origin.record_id(),
            root.deadline
                .min(tokio::time::Instant::now() + Duration::from_secs(5)),
        )?;
        let commit_began = std::time::Instant::now();
        let (attempt, outcome, handle, revisions, adoption, observed, cleanup) = match self
            .commit_prepared_native_cut(root, started, until)
            .await?
        {
            managed_final::Outcome::NeverInvoked { attempt, error } => {
                let capture = Arc::new(attempt.not_submitted());
                *started.commit.lock().map_err(|_| Error::storage())? =
                    Some(Capture::NotSubmitted(capture.clone()));
                root.observation_changed();
                self.stop_unsubmitted_replacement(root, started, capture)
                    .await;
                return Err(error);
            }
            outcome @ (managed_final::Outcome::Refused { .. }
            | managed_final::Outcome::Uncertain { .. }) => {
                let (attempt, error, refused) = match outcome {
                    managed_final::Outcome::Refused { attempt, error } => (attempt, error, true),
                    managed_final::Outcome::Uncertain { attempt, error } => (attempt, error, false),
                    _ => unreachable!(),
                };
                let capture = Arc::new(attempt.uncertain());
                *started.commit.lock().map_err(|_| Error::storage())? = Some(if refused {
                    Capture::Refused(capture.clone())
                } else {
                    Capture::Unknown(capture.clone())
                });
                root.observation_changed();
                retry_metadata(&self.media.store, &self.stop, || {
                    let store = self.media.store.clone();
                    let capture = capture.clone();
                    store_call(move || store.native_replacement_commit_uncertain(&capture))
                })
                .await?;
                return Err(error);
            }
            managed_final::Outcome::Published {
                attempt,
                outcome,
                handle,
                revisions,
                adoption,
                observed,
                cleanup,
            } => (
                attempt, outcome, handle, revisions, adoption, observed, cleanup,
            ),
        };
        let revisions = match revisions {
            Ok(revisions) => revisions,
            Err(error) => {
                let capture = Arc::new(attempt.uncertain());
                *started.commit.lock().map_err(|_| Error::storage())? =
                    Some(Capture::Unknown(capture.clone()));
                root.observation_changed();
                retry_metadata(&self.media.store, &self.stop, || {
                    let store = self.media.store.clone();
                    let capture = capture.clone();
                    store_call(move || store.native_replacement_commit_uncertain(&capture))
                })
                .await?;
                return Err(error);
            }
        };
        #[cfg(feature = "test-support")]
        self.media
            .await_replacement_projection_for_test(
                root.origin.record_id(),
                false,
                root.deadline,
                &self.stop,
            )
            .await?;
        let actual = outcome
            .media
            .participant_replacement
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        if !root.handle.is_committed() {
            return Err(Error::forbidden());
        }
        let role = match &actual.role {
            rvoip_core::participant::ParticipantRole::Observer => "observer".into(),
            rvoip_core::participant::ParticipantRole::Custom(s) => s.clone(),
            _ => return Err(Error::forbidden()),
        };
        let confirmation = match &actual.confirmation {
            EndpointConfirmationPolicy::MediaOnly => serde_json::json!({"type":"media-only"}),
            EndpointConfirmationPolicy::AnsweredDtmf { digits } => {
                serde_json::json!({"type":"answered-dtmf","digits":digits})
            }
        };
        let movement = serde_json::json!({"operation_id":actual.operation_id,"session":actual.session.as_str(),"participant":actual.participant.as_str(),"membership_epoch":actual.membership_epoch,"source":actual.replaced.as_str(),"candidate":actual.admitted.as_str(),"retained":actual.retained.as_str(),"endpoint":actual.endpoint.as_str(),"device":actual.device.as_str(),"generation":actual.generation,"participant_revision":actual.revision,"role":role,"confirmation":confirmation});
        let ready = connect_store::NativeReadyObservation {
            private_consultation: handle
                .private_successor()
                .map(|successor| successor.audience().operation_id().to_owned()),
            handoff_preparation: false,
            conversation_id: root.origin.request().conversation_id.clone(),
            session_id: actual.session.as_str().into(),
            runtime_connection_id: actual.admitted.as_str().into(),
            participant_id: actual.participant.as_str().into(),
            membership_epoch: actual.membership_epoch,
            endpoint_id: actual.endpoint.as_str().into(),
            device_id: actual.device.as_str().into(),
            generation: actual.generation,
            stream_revision: *outcome
                .media
                .receiver_revisions
                .get(&actual.admitted)
                .ok_or_else(Error::forbidden)?,
            participant_revision: actual.revision,
            // Immutable identities from actual resource negotiation. Video
            // remains muted; this does not assert decoded video IO readiness.
            streams: started.resource_streams.clone(),
        };
        let mut committed = attempt
            .committed(movement, &ready)?
            .with_audience_revisions(revisions)?;
        // No new conversion failure may erase an actual moved effect. The
        // exact original capture remains intact until this attachment succeeds.
        let activation_result = (|| -> Result<bool> {
            let boundary = outcome
                .media
                .replacement_activation
                .as_ref()
                .ok_or_else(Error::forbidden)?;
            if boundary.operation() != actual.operation_id
                || boundary.source() != &actual.replaced
                || boundary.target() != &actual.admitted
                || boundary.generation() != actual.generation
                || boundary.revision() != ready.stream_revision
            {
                return Err(Error::forbidden());
            }
            use connect_protocol::replacement_activation::{
                NativeActivationAudience as WireScope, NativeSequenceCut,
            };
            use rvoip_core::staged_streams::ReplacementActivationScope as CoreScope;
            let audience = match boundary.scope() {
                CoreScope::PublicNative => WireScope::Public {
                    streams: boundary
                        .streams()
                        .iter()
                        .map(|cut| {
                            let id = cut.identity();
                            NativeSequenceCut {
                                stream_id: id.logical().as_str().to_owned(),
                                stream_local_id: id.handle(),
                                stream_generation: id.generation(),
                                physical_incarnation: format!("{:032x}", id.incarnation()),
                                sequence_space: "native-outer-u32".into(),
                                public_sequence_floor: cut.public_sequence_floor(),
                                cursor_ordinal: cut.ordinal(),
                                submission_observed: false,
                            }
                        })
                        .collect(),
                },
                CoreScope::PrivateConsultation { original_operation } => {
                    WireScope::PrivateConsultation {
                        original_operation: original_operation.clone(),
                    }
                }
                CoreScope::UnsupportedAdapter => WireScope::Unsupported {
                    reason: "non-native-adapter".into(),
                },
            };
            committed.capture_native_activation(audience)?;
            Ok(matches!(boundary.scope(), CoreScope::PublicNative))
        })();
        let captured_public_native = activation_result.as_ref().is_ok_and(|public| *public);
        let capture = Arc::new(KnownCapture::new(committed));
        *started.commit.lock().map_err(|_| Error::storage())? =
            Some(Capture::Known(capture.clone()));
        root.observation_changed();
        // Exact Known custody supersedes the outer raw published observation.
        // All final aliases already ended before terminal cleanup was submitted.
        observed.recorded();
        #[cfg(feature = "test-support")]
        let route_fixture = self.media.prepare_route_enrollment_fixture(
            root.origin.record_id(),
            crate::canonical_media::route_enrollment_fixture::RouteEnrollmentBoundary::Pending,
            || {
                Ok((
                    adoption.route_fixture_continuation(),
                    self.connection_media_controller(&outcome.admitted)?
                        .original_ingress_owner_for_test(),
                ))
            },
        )?;
        #[cfg(feature = "test-support")]
        let route_fixture = self
            .media
            .begin_route_enrollment_fixture(route_fixture)
            .await?;
        #[cfg(feature = "test-support")]
        let route_fixture = self
            .media
            .finish_prepared_pending_route_fixture(route_fixture, root.deadline, &self.stop)
            .await?;
        self.prepare_current_replacement_routes(root, &adoption, &outcome.admitted)
            .await;
        #[cfg(feature = "test-support")]
        self.media
            .finish_route_enrollment_fixture(route_fixture, root.deadline, &self.stop)
            .await?;

        // Carry the exact signed resources through the actual Core audience
        // commit for both surviving peers and the admitted target. Moving
        // epoch metadata still needs fresh current continuation authority;
        // ordinary readiness remains gated by inactive-origin publication.
        let activation_result = activation_result.and(cleanup).and_then(|()| {
            for id in handle.audience().commit().connections() {
                if id != &outcome.replaced
                    && self.native_connection_live(id)
                    && self
                        .observe_native_audio_audience_commit(id, handle.audience().commit())
                        .is_err()
                {
                    return Err(Error::new(
                        "reconciliation-required",
                        "Known movement lost surviving native audience confirmation",
                    ));
                }
            }
            Ok(())
        });
        // A confirmation refusal is propagated only after this Known effect
        // has been recorded, just like a refused activation boundary.
        let video_cutover = root.public_video.required();
        let prefer_pending_unary = !video_cutover
            && captured_public_native
            && capture.value.supports_native_quic_successor_projection();
        let preserve_successor_snapshot = video_cutover || prefer_pending_unary;
        let recording = self
            .reconcile_native_cut_metadata(&adoption, &outcome.admitted, || {
                super::diagnostics::metadata(
                    &self.media.store,
                    &self.stop,
                    &capture.value,
                    super::diagnostics::Phase::Capture,
                    Some(&capture.recording),
                    video_cutover,
                    || {
                        let store = self.media.store.clone();
                        let capture = capture.value.clone();
                        move || {
                            if preserve_successor_snapshot {
                                store
                                    .record_native_replacement_with_successor_projection(capture)
                                    .map(Some)
                            } else {
                                store
                                    .record_native_replacement_committed(&capture)
                                    .map(|_| None)
                            }
                        }
                    },
                )
            })
            .await;
        let successor_projection = match recording {
            Ok(projection) => projection,
            Err(error) => {
                self.stop_unactivated_replacement(&capture).await;
                return Err(error);
            }
        };
        if let Err(error) = activation_result {
            tracing::debug!(target:"connect_service::canonical_replacement",stage="native-activation-capture-refused",code=%error.code,
                "Actual moved capture retained; refusing activation and reconciling exact target");
            self.stop_unactivated_replacement(&capture).await;
            return Err(error);
        }
        tracing::debug!(target:"connect_service::canonical_replacement", connection=%outcome.admitted,
            stage="capture-recorded", elapsed_us=commit_began.elapsed().as_micros() as u64,
            "Replacement commit phase observed");
        // Install control metadata under the role coordinator with no Store
        // guard. The exact Core-selected Native packet route is already live;
        // this installs the registry and lifecycle state for the Ready receipt.
        let installed = self
            .reconcile_native_cut_metadata(&adoption, &outcome.admitted, || {
                let until = tokio::time::Instant::now() + Duration::from_secs(5);
                let until = if adoption.has_published_media_cut() {
                    until
                } else {
                    root.deadline.min(until)
                };
                super::projection::read(
                    crate::canonical_consultation::MovementWait::new(&self.media.store),
                    &root.role_projection,
                    &self.stop,
                    until,
                    || async {
                        if let Some(projection) = &successor_projection {
                            adoption
                                .capture_committed_projection(
                                    projection.clone(),
                                    prefer_pending_unary,
                                )
                                .map_err(|error| match error {
                                    StreamControlError::MetadataBusy
                                    | StreamControlError::NotReady => Error::new(
                                        "authority-busy",
                                        "Committed successor physical metadata busy",
                                    ),
                                    _ => Error::forbidden(),
                                })?;
                        }
                        // Install only the actual committed private successor. Repeated
                        // metadata observation can recognize that same capability;
                        // neither an ID nor a historical receipt can substitute for it.
                        if let Some(successor) = handle.private_successor() {
                            let mut audiences = self
                                .consultation_audiences
                                .lock()
                                .map_err(|_| Error::storage())?;
                            let original = audiences
                                .get_mut(successor.audience().operation_id())
                                .ok_or_else(Error::forbidden)?;
                            if original.session != root.origin.request().session_id {
                                return Err(Error::forbidden());
                            }
                            if !successor.same_restoration(&original.handle) {
                                if !successor.succeeds(&original.handle) {
                                    return Err(Error::forbidden());
                                }
                                original.handle = successor.clone();
                                if original
                                    .original_receivers
                                    .remove(outcome.replaced.as_str())
                                {
                                    original
                                        .original_receivers
                                        .insert(outcome.admitted.as_str().into());
                                }
                            }
                        }
                        for id in handle.audience().commit().connections() {
                            if id != &outcome.replaced
                                && self.native_connection_live(id)
                                && self
                                    .observe_native_audio_audience_commit(
                                        id,
                                        handle.audience().commit(),
                                    )
                                    .is_err()
                            {
                                return Err(Error::new(
                                    "reconciliation-required",
                                    "Known movement lost native audience confirmation",
                                ));
                            }
                        }
                        if !self.native_connection_live(&outcome.admitted) {
                            return Err(Error::forbidden());
                        }
                        adoption.install().map_err(|error| match error {
                            rvoip_core::staged_streams::StreamControlError::NotReady
                            | rvoip_core::staged_streams::StreamControlError::MetadataBusy => {
                                Error::new(
                                    "authority-busy",
                                    "Replacement installation metadata is busy",
                                )
                            }
                            _ => Error::forbidden(),
                        })
                    },
                )
            })
            .await;
        match installed {
            Ok((roles, ())) => drop(roles),
            Err(error) => {
                self.stop_unactivated_replacement(&capture).await;
                return Err(error);
            }
        }
        // The private audience moved with the agent, and the wait for its first
        // sound ended with the old one.
        if let Some(successor) = handle.private_successor() {
            self.listen_for_private_sound(successor.audience().operation_id());
        }
        tracing::debug!(target:"connect_service::canonical_replacement", connection=%outcome.admitted,
            stage="installed-inactive", elapsed_us=commit_began.elapsed().as_micros() as u64,
            "Replacement commit phase observed");
        let installed = Arc::new(Installed {
            runtime: self.clone(),
            root: root.clone(),
            started: started.clone(),
            adoption,
        });
        #[cfg(feature = "test-support")]
        self.media
            .await_replacement_projection_for_test(
                root.origin.record_id(),
                true,
                root.deadline,
                &self.stop,
            )
            .await?;
        let projected = self
            .reconcile_native_cut_metadata(&installed.adoption, &outcome.admitted, || {
                super::diagnostics::metadata(
                    &self.media.store,
                    &self.stop,
                    &capture.value,
                    super::diagnostics::Phase::Activation,
                    None,
                    root.public_video.required(),
                    || {
                        let store = self.media.store.clone();
                        let capture = capture.value.clone();
                        let installed = installed.clone();
                        move || {
                            store.project_native_replacement_committed(&capture, installed.as_ref())
                        }
                    },
                )
            })
            .await;
        let origin = match projected {
            Ok(origin) => origin,
            Err(error) => {
                self.stop_unactivated_replacement(&capture).await;
                return Err(error);
            }
        };
        #[cfg(feature = "test-support")]
        let ordinary_route_fixture = self.media.prepare_route_enrollment_fixture(
            root.origin.record_id(),
            crate::canonical_media::route_enrollment_fixture::RouteEnrollmentBoundary::Ordinary,
            || {
                Ok((
                    installed.adoption.route_fixture_continuation(),
                    self.connection_media_controller(&outcome.admitted)?
                        .original_ingress_owner_for_test(),
                ))
            },
        )?;
        #[cfg(feature = "test-support")]
        let ordinary_route_fixture = self
            .media
            .begin_route_enrollment_fixture(ordinary_route_fixture)
            .await?;
        #[cfg(feature = "test-support")]
        let observe_committed_alias = ordinary_route_fixture
            .as_ref()
            .is_some_and(|fixture| fixture.observes_committed_alias());
        #[cfg(not(feature = "test-support"))]
        let observe_committed_alias = false;
        // Ordinary has a distinct route key: prepare it after the actual SQL
        // publication, independently of the earlier pending-phase preparation.
        if !observe_committed_alias {
            self.prepare_current_replacement_routes(root, &installed.adoption, &outcome.admitted)
                .await;
        }
        // Publication establishes the ordinary origin used by each fresh
        // lifecycle authorization. The original captured writer can now emit
        // packet epochs; cached metadata alone never publishes private media.
        // Attach through the exact entry whose installation Store just
        // published. This lends no current authority: lifecycle delivery still
        // validates the original physical lifetime and fresh Store/media facts.
        let activate = || {
            started
                .lifecycle
                .activate(&installed.adoption, capture.value.activation())
        };
        #[cfg(feature = "test-support")]
        let activated = self
            .media
            .probe_lifecycle_registry_for_test(
                &root.origin.request().operation_id,
                &outcome.admitted,
                &activate,
            )
            .unwrap_or_else(&activate);
        #[cfg(not(feature = "test-support"))]
        let activated = activate();
        if let Err(error) = activated {
            self.stop_unactivated_replacement(&capture).await;
            return Err(error);
        }
        #[cfg(feature = "test-support")]
        self.media
            .finish_route_enrollment_fixture(ordinary_route_fixture, root.deadline, &self.stop)
            .await?;
        #[cfg(feature = "test-support")]
        if observe_committed_alias {
            self.prepare_current_replacement_routes(root, &installed.adoption, &outcome.admitted)
                .await;
        }
        tracing::debug!(target:"connect_service::canonical_replacement", generation=origin.generation(),
            connection=%outcome.admitted, stage="adopted", elapsed_us=commit_began.elapsed().as_micros() as u64,
            "Replacement actual managed movement activated");
        if crate::canonical_media::source_binding_witness::enabled() {
            // One control-path metadata snapshot after the original Store/Core
            // publication and activation, never a packet-path authority read.
            let bindings = started.controller.active_bindings();
            crate::canonical_media::source_binding_witness::emit(
                &origin,
                &bindings,
                &root.origin.request().operation_id,
                crate::canonical_media::source_binding_witness::Phase::ReplacementPublished,
            );
        }
        self.watch_moved_replacement(origin).await;
        Ok(())
    }
    /// Retain and record a live pre-Core refusal through metadata contention.
    /// Cancel only its prepared candidate; source and retained never moved.
    async fn stop_unsubmitted_replacement(
        self: &Arc<Self>,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        capture: Arc<NativeReplacementCommitNotSubmitted>,
    ) {
        root.handle.cancel();
        if root.public_video.required() {
            // Persist the SAME definite no-Core capture before selecting its
            // typed cleanup lineage. Generic Unknown is never an alternative.
            let recorded = retry_metadata(&self.media.store, &self.stop, || {
                let store = self.media.store.clone();
                let captured = capture.clone();
                store_call(move || store.record_native_replacement_commit_not_submitted(&captured))
            })
            .await;
            if recorded.is_ok() {
                if let Err(error) = self.finish_original_public_video_abort(root).await {
                    tracing::debug!(target:"connect_service::canonical_replacement",code=%error.code,
                        "Original NotSubmitted public candidate cleanup remains owned by watcher");
                }
            }
            return; // watcher retains exact Root/capture through final settlement
        }
        let id = root.handle.intent().replacement.clone();
        let mut events = crate::canonical_consultation::MovementWait::new(&self.media.store);
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut ending = false;
        loop {
            if events.arm().is_err() {
                return;
            }
            let removed = self.native_release(&id);
            if !ending && self.native_connection_live(&id) {
                ending = true;
                let _ = self
                    .core
                    .end_connection(id.clone(), EndReason::Normal)
                    .await;
            }
            let store = self.media.store.clone();
            let receipt = started.receipt.clone();
            let capture = capture.clone();
            let absent = crate::canonical_native::Absent {
                natives: self.media_adapters(),
                id: id.clone(),
                generation: root.handle.prepared_binding().generation(),
            };
            let settled = store_call(move || {
                store.record_native_replacement_commit_not_submitted(&capture)?;
                store.record_native_replacement_started_candidate_stopped(&receipt, &absent)
            })
            .await;
            if settled.is_ok() || self.stop.is_cancelled() {
                break;
            }
            // A wake only invites another absence check. An unconfirmed
            // retirement retains its original evidence for recovery.
            if tokio::time::Instant::now() >= until || self.stop.is_cancelled() {
                return;
            }
            tokio::select! {biased;
                _=self.stop.cancelled()=>return,
                _=watch::optional(removed)=>(),
                _=events.changed(true)=>(),
                _=tokio::time::sleep_until(until)=>(),
            }
        }
        self.media.remove(&id);
    }

    async fn stop_unactivated_replacement(&self, capture: &Arc<KnownCapture>) {
        let origin = capture.value.activation().origin().clone();
        let id = ConnectionId::from_string(origin.runtime_connection_id());
        let mut events = crate::canonical_consultation::MovementWait::new(&self.media.store);
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut ending = false;
        loop {
            if events.arm().is_err() {
                return;
            }
            let removed = self.native_release(&id);
            if !ending && self.native_connection_live(&id) {
                ending = true;
                let _ = self
                    .core
                    .end_connection(id.clone(), EndReason::Normal)
                    .await;
            }
            let store = self.media.store.clone();
            let value = capture.value.clone();
            let origin = origin.clone();
            let absent = crate::canonical_native::Absent {
                natives: self.media_adapters(),
                id: id.clone(),
                generation: origin.generation(),
            };
            let finished = capture
                .recording
                .cleanup_attempt(&self.stop, move || {
                    store.record_native_replacement_committed(&value)?;
                    // A final transaction may have committed despite an uncertain
                    // return. Settle that exact lifetime first; otherwise project
                    // the known move directly as stopped, without a Ready event.
                    match store.settle_native_replacement_cleanup(&origin, &absent) {
                        Ok(()) => Ok(()),
                        Err(error) if error.code == "forbidden" => store
                            .project_native_replacement_stopped(&value, &absent)
                            .map(|_| ()),
                        Err(error) => Err(error),
                    }
                })
                .await;
            if finished {
                break;
            }
            // A wake only invites another absence check. An unconfirmed
            // retirement retains its original evidence for recovery.
            if tokio::time::Instant::now() >= until || self.stop.is_cancelled() {
                return;
            }
            tokio::select! {biased;
                _=self.stop.cancelled()=>return,
                _=watch::optional(removed)=>(),
                _=events.changed(true)=>(),
                _=tokio::time::sleep_until(until)=>(),
            }
        }
        self.media.remove(&id);
    }

    async fn watch_moved_replacement(&self, origin: Arc<connect_store::NativeMediaOrigin>) {
        let id = ConnectionId::from_string(origin.runtime_connection_id());
        let mut reconciled_role = None;
        let mut events = crate::canonical_consultation::MovementWait::new(&self.media.store);
        loop {
            if events.arm().is_err() {
                break;
            }
            let removed = self.native_release(&id);
            if self.stop.is_cancelled() || !self.native_connection_live(&id) {
                break;
            }
            let Ok(entry) = self.media.entry(&id) else {
                break;
            };
            if entry.origin.generation() != origin.generation() {
                return;
            }
            let retirement = entry.physical_retirement.clone();
            let replaced = retirement.changed.notified();
            tokio::pin!(replaced);
            replaced.as_mut().enable();
            if !self
                .media
                .entry(&id)
                .is_ok_and(|installed| Arc::ptr_eq(&installed, &entry))
            {
                continue;
            }
            let retired = retirement.notice();
            let mut role = None;
            let (until, observed, selected, status, registered) = events
                .turn(async {
                    let (expiry, observed) = entry.custody_lifetime(&self.media.store);
                    let session = SessionId::from_string(entry.origin.session_id());
                    let mut selected = self
                        .core
                        .staged_media_selection_clock(&session)
                        .ok()
                        .map(|clock| Box::pin(clock.notifier().notified_owned()));
                    if let Some(wake) = &mut selected {
                        wake.as_mut().enable();
                    }
                    let status = self.media.connection_lifetime_current(&entry.origin, None);
                    let registered = matches!(status, Ok(true))
                        && self
                            .reconcile_connection_role_generation(
                                &id,
                                &mut reconciled_role,
                                &mut role,
                            )
                            .await;
                    (
                        watch::deadline(expiry.div_euclid(1000)),
                        observed,
                        selected,
                        status,
                        registered,
                    )
                })
                .await;
            drop(entry);
            let busy = match status {
                Ok(true) => !registered,
                Ok(false) => break,
                Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized") => break,
                Err(_) => true,
            };
            tokio::select! {biased;
                _=self.stop.cancelled()=>break,
                _=watch::optional(removed)=>(),
                _=watch::optional(retired.map(|token|token.cancelled_owned()))=>(),
                _=&mut replaced=>reconciled_role=None,
                _=watch::optional(observed)=>reconciled_role=None,
                _=watch::optional(selected)=>(),
                _=watch::optional(role)=>(),
                _=events.changed(busy)=>(),
                _=tokio::time::sleep_until(until)=>break,
            }
        }
        self.retire_moved_replacement(origin).await;
    }
    async fn retire_moved_replacement(&self, origin: Arc<connect_store::NativeMediaOrigin>) {
        let id = ConnectionId::from_string(origin.runtime_connection_id());
        let mut events = crate::canonical_consultation::MovementWait::new(&self.media.store);
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut ending = false;
        loop {
            if events.arm().is_err() {
                return;
            }
            let removed = self.native_release(&id);
            if !ending && self.native_connection_live(&id) {
                ending = true;
                let _ = self
                    .core
                    .end_connection(id.clone(), EndReason::Normal)
                    .await;
            }
            let store = self.media.store.clone();
            let origin = origin.clone();
            let absent = crate::canonical_native::Absent {
                natives: self.media_adapters(),
                id: id.clone(),
                generation: origin.generation(),
            };
            if store_call(move || store.settle_native_replacement_cleanup(&origin, &absent))
                .await
                .is_ok()
            {
                break;
            }
            if self.stop.is_cancelled() {
                break;
            }
            // A wake only invites another absence check. An unconfirmed
            // retirement retains its original evidence for recovery.
            if tokio::time::Instant::now() >= until || self.stop.is_cancelled() {
                return;
            }
            tokio::select! {biased;
                _=self.stop.cancelled()=>return,
                _=watch::optional(removed)=>(),
                _=events.changed(true)=>(),
                _=tokio::time::sleep_until(until)=>(),
            }
        }
        self.media.remove(&id);
    }
}

struct Installed {
    runtime: Arc<Runtime>,
    root: Arc<PreparedReplacement>,
    started: Arc<StartedReplacement>,
    adoption: Arc<crate::canonical_media::replacement::ReplacementAdoption>,
}
impl connect_store::NativeReplacementInstallationObservation for Installed {
    fn hold_installed(
        &self,
        expected: &connect_store::NativeReplacementActivation,
    ) -> Result<Option<Box<dyn connect_store::NativeReplacementInstallationGuard + '_>>> {
        let installed = self.adoption.hold_installed(expected)?;
        if !self
            .runtime
            .native_connection_live(&ConnectionId::from_string(
                expected.origin().runtime_connection_id(),
            ))
        {
            return Err(Error::forbidden());
        }
        Ok(installed.map(|inner| {
            Box::new(super::public_video::installation::Guard {
                inner,
                root: &self.root,
                started: &self.started,
            }) as Box<dyn connect_store::NativeReplacementInstallationGuard + '_>
        }))
    }
}

pub(super) fn replacement_video(
    plan: &serde_json::Value,
) -> Result<Option<rvoip_core::staged_streams::device_replacement::ReplacementVideoRequest>> {
    use rvoip_core::staged_streams::device_replacement::{
        ReplacementVideoRequest, ReplacementVideoStream,
    };
    let Some(value) = plan.get("video") else {
        return Ok(None);
    };
    let video: connect_protocol::replacement_video::ReplacementVideo =
        serde_json::from_value(value.clone()).map_err(|_| Error::storage())?;
    video.validate()?;
    let mapping =
        |v: connect_protocol::replacement_video::ReplacementVideoStream| ReplacementVideoStream {
            previous: rvoip_core::ids::StreamId::from_string(v.previous),
            replacement: rvoip_core::ids::StreamId::from_string(v.replacement),
        };
    Ok(Some(ReplacementVideoRequest {
        publications: video.publications.into_iter().map(mapping).collect(),
        receivers: video.receivers.into_iter().map(mapping).collect(),
    }))
}

#[cfg(test)]
mod metadata_reconciliation_tests {
    use super::*;
    use std::cell::Cell;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn shutdown_interrupts_historical_retry_without_a_new_attempt() {
        let stop = CancellationToken::new();
        let first = CancellationToken::new();
        let attempts = Cell::new(0);
        let retry = reconcile_selected_metadata(
            crate::canonical_consultation::MovementWait::Inject(true),
            std::future::pending(),
            &stop,
            || true,
            || {
                attempts.set(attempts.get() + 1);
                first.cancel();
                std::future::ready(Err::<(), _>(Error::storage()))
            },
        );
        let stopped = async {
            first.cancelled().await;
            stop.cancel();
        };
        let (result, ()) = tokio::join!(retry, stopped);
        assert_eq!(attempts.get(), 1);
        assert_eq!(result.unwrap_err().code, "forbidden");
    }

    #[tokio::test]
    async fn terminal_selected_route_does_not_attempt_another_receipt() {
        let stop = CancellationToken::new();
        let retained = Cell::new(true);
        let first = CancellationToken::new();
        let attempts = Cell::new(0);
        let retry = reconcile_selected_metadata(
            crate::canonical_consultation::MovementWait::Inject(true),
            std::future::pending(),
            &stop,
            || retained.get(),
            || {
                attempts.set(attempts.get() + 1);
                first.cancel();
                std::future::ready(Err::<(), _>(Error::storage()))
            },
        );
        let revoked = async {
            first.cancelled().await;
            retained.set(false);
        };
        let (result, ()) = tokio::join!(retry, revoked);
        assert_eq!(attempts.get(), 1);
        assert_eq!(result.unwrap_err().code, "storage-unavailable");
    }
}
