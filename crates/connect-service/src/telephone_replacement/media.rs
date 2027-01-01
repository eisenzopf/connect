//! Actual negotiated SIP resources. Input/output remains quarantined until the
//! independently journaled private preparation/confirmation phases are installed.
use super::*;
use crate::{
    canonical_consultation::{retry_metadata, store_call},
    canonical_replacement::PreparedReplacement,
};
use connect_store::{
    TelephoneAudioResources, TelephoneReplacementMediaOrigin, TelephoneReplacementMediaRead,
    TelephoneReplacementResourcesAttempt, TelephoneReplacementResourcesCapture,
};
use rvoip_core::{capability::CodecInfo, ids::StreamId, staged_streams::*, stream_lifecycle::*};
use std::{
    any::Any,
    collections::BTreeSet,
    sync::{Mutex, OnceLock},
};

fn refused(stage: &'static str, error: StreamControlError) -> Error {
    tracing::debug!(target:"connect_service::telephone_replacement",stage,?error,"Actual SIP resources refused");
    Error::forbidden()
}
pub(crate) struct Started {
    pub policy: Arc<Policy>,
    pub controller: Arc<StreamController>,
    pub capture: Arc<TelephoneReplacementResourcesCapture>,
    pub phases: Mutex<Vec<Arc<connect_store::TelephoneReplacementPhaseCapture>>>,
    pub commit: Mutex<Option<super::movement::Capture>>,
    pub preparation:
        OnceLock<Arc<rvoip_core::staged_streams::endpoint_preparation::AudioEndpointPreparation>>,
}
pub(crate) struct Policy {
    pub(crate) dtmf_registration: String,
    pub(crate) tone_order: crate::canonical_native_dtmf::order::Order,
    pub(crate) registry: OnceLock<crate::canonical_media::TelephoneRegistration>,
    pub(super) runtime: crate::back_reference::BackRef<Runtime>,
    pub(super) root: crate::back_reference::BackRef<PreparedReplacement>,
    pub(super) leg: crate::back_reference::BackRef<allocation::Allocated>,
    pub origin: Arc<TelephoneReplacementMediaOrigin>,
    codec: CodecInfo,
    pub pending: rvoip_core::participant_transitions::PreparedParticipantReplacement,
    pub(super) proof: OnceLock<Arc<PreparedMediaObservation>>,
    proof_activation: Mutex<()>,
    pub(super) established: OnceLock<Arc<super::established::Established>>,
    pub(super) programme: arc_swap::ArcSwapOption<super::programme::Programme>,
    pub(super) incumbent_projection: tokio_util::sync::CancellationToken,
    pub(super) binding: OnceLock<ReadyMediaBinding>,
    pub preparation_operation: OnceLock<String>,
    pub(super) preparation_snapshot: OnceLock<Arc<connect_store::ReplacementPreparationSnapshot>>,
    pub resources: OnceLock<Arc<TelephoneReplacementResourcesCapture>>,
}
#[derive(Clone)]
struct Invocation {
    policy: Arc<Policy>,
    read: Arc<TelephoneReplacementMediaRead>,
    attempt: Arc<TelephoneReplacementResourcesAttempt>,
}
impl Policy {
    pub(crate) fn controller(&self) -> ControlResult<Arc<StreamController>> {
        let leg = self.leg.upgrade().ok_or(StreamControlError::Cancelled)?;
        let resources = leg
            .resources
            .lock()
            .map_err(|_| StreamControlError::Authority)?
            .clone()
            .ok_or(StreamControlError::NotReady)?;
        if !std::ptr::eq(self, Arc::as_ptr(&resources.policy)) {
            return Err(StreamControlError::Authority);
        }
        Ok(resources.controller.clone())
    }
    pub(crate) fn observe_audience(
        &self,
        commit: &rvoip_core::staged_streams::audience::AudioAudienceCommit,
    ) -> ControlResult<()> {
        if !self.physical_current() {
            return Err(StreamControlError::NotReady);
        }
        let controller = self.controller()?;
        let (_, revision) = commit.revisions_for(&controller)?;
        if controller.revision() != revision {
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }
    pub(crate) fn physical_current(&self) -> bool {
        self.leg.upgrade().is_some_and(|leg| {
            leg.context
                .negotiated_audio_codec()
                .is_ok_and(|codec| codec == self.codec)
        })
    }
    pub(crate) fn principal(&self) -> ControlResult<rvoip_core::AuthenticatedPrincipal> {
        Ok(self
            .leg
            .upgrade()
            .ok_or(StreamControlError::Cancelled)?
            .target
            .principal
            .clone())
    }
    pub(crate) fn base(&self) -> ControlResult<Arc<crate::canonical_media::Policy>> {
        Ok(self
            .runtime
            .upgrade()
            .ok_or(StreamControlError::Cancelled)?
            .media
            .clone())
    }
    pub(crate) fn connection(&self) -> ControlResult<rvoip_core::ids::ConnectionId> {
        Ok(self
            .root
            .upgrade()
            .ok_or(StreamControlError::Cancelled)?
            .handle
            .intent()
            .replacement
            .clone())
    }
    fn preparation_authority(
        &self,
        scope: &MediaScope<'_>,
        purpose: &local_audio::LocalAudioPurpose,
        output: bool,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.scope(scope)?;
        let local_audio::LocalAudioPurpose::EndpointPreparation { operation_id } = purpose;
        if self.preparation_operation.get() != Some(operation_id) {
            return Err(StreamControlError::Authority);
        }
        let read = self
            .preparation_snapshot
            .get()
            .ok_or(StreamControlError::NotReady)?
            .admit()
            .map_err(crate::canonical_media::packet_authority_error)?;
        let mut owner = self.owner(read.telephone().ok_or(StreamControlError::Authority)?)?;
        owner.may_route_source = output;
        Ok(Box::new(
            crate::canonical_media::preparation::CandidateAudio { owner, read },
        ))
    }

    fn desired(&self) -> DesiredStream {
        DesiredStream {
            logical_id: StreamId::from_string("telephone-audio"),
            medium: Medium::Audio,
            direction: StreamDirection::Both,
        }
    }
    fn scope(&self, scope: &MediaScope<'_>) -> ControlResult<Arc<PreparedReplacement>> {
        let root = self.root.upgrade().ok_or(StreamControlError::Cancelled)?;
        let leg = self.leg.upgrade().ok_or(StreamControlError::Cancelled)?;
        if root.handle.is_committed()
            || root.packet_cancellation.is_cancelled()
            || tokio::time::Instant::now() >= root.deadline
            || scope.connection != &root.handle.intent().replacement
            || scope.session != self.pending.appearance().session()
            || scope.conversation != leg.target.member.conversation()
            || !rvoip_core::staged_streams::reliable_data::same_credential(
                scope.principal,
                &leg.target.principal,
            )
        {
            return Err(StreamControlError::Authority);
        }
        Ok(root)
    }
    fn raw_owners(
        &self,
        read: &TelephoneReplacementMediaRead,
    ) -> ControlResult<(MediaOwner, MediaOwner)> {
        self.raw_owners_in(read, None)
    }
    fn raw_owners_in(
        &self,
        read: &TelephoneReplacementMediaRead,
        final_route: Option<(&rvoip_sip::adapter::SipFinalRouteView, &str)>,
    ) -> ControlResult<(MediaOwner, MediaOwner)> {
        let runtime = self
            .runtime
            .upgrade()
            .ok_or(StreamControlError::Cancelled)?;
        let root = self.root.upgrade().ok_or(StreamControlError::Cancelled)?;
        let leg = self.leg.upgrade().ok_or(StreamControlError::Cancelled)?;
        if runtime.stop.is_cancelled()
            || !read.current()
            || root.packet_cancellation.is_cancelled()
            || root.handle.is_committed()
            || tokio::time::Instant::now() >= root.deadline
            || match final_route {
                Some((view, record)) => !self.final_route_current(
                    view,
                    record,
                    rvoip_sip::adapter::SipManagedRouteRole::ReplacementTarget,
                ),
                None => {
                    leg.context
                        .negotiated_audio_codec()
                        .map_err(|_| StreamControlError::NotReady)?
                        != self.codec
                }
            }
            || !read.allows_audio(&self.codec.name)
            || read
                .candidate()
                .map_err(|_| StreamControlError::Authority)?
                != root.handle.intent().replacement.as_str()
            || read
                .generation()
                .map_err(|_| StreamControlError::Authority)?
                != self.pending.generation()
            || read.call_id() != leg.receipt.call_id()
        {
            return Err(StreamControlError::Authority);
        }
        // Store facts were acquired before entering Core. Do not acquire SQL
        // or nest another route permission reader under controller fences.
        let old = runtime
            .media
            .replacement_source_owner(read.source())
            .map_err(|_| StreamControlError::Authority)?;
        let target = &leg.target;
        let ctx = read.source().context();
        if target.principal.subject != read.route_actor().identity_id
            || target.principal.is_expired()
            || target.member.identity().as_str() != read.target_member().identity_id
            || target.member.participant().as_str() != ctx.participant_id
            || target.member.epoch() != ctx.membership_epoch
            || target.endpoint.endpoint().as_str() != ctx.target_endpoint_id
            || target.endpoint.device().as_str() != ctx.target_device_id
            || target.endpoint.address()
                != read
                    .destination()
                    .map_err(|_| StreamControlError::Authority)?
        {
            return Err(StreamControlError::Authority);
        }
        let pending = &self.pending;
        let format = MediaFormat::Encoded {
            // Core's decoder factory uses the RTP codec names. SIP metadata
            // reports the equivalent G.711 names; retain the actual PT/layout.
            name: match self.codec.name.to_ascii_lowercase().as_str() {
                "g.711-mu" => "pcmu".into(),
                "g.711-a" => "pcma".into(),
                _ => self.codec.name.clone(),
            },
            clock_rate_hz: self.codec.clock_rate_hz,
            channels: self.codec.channels,
            fmtp: self.codec.fmtp.clone(),
        };
        let caps = EndpointMediaCapabilities {
            send: vec![MediaCapability {
                medium: Medium::Audio,
                formats: vec![format.clone()],
            }],
            receive: vec![MediaCapability {
                medium: Medium::Audio,
                formats: vec![format],
            }],
            max_streams: 1,
            renegotiation: false,
        };
        let owner = MediaOwner {
            actor: target.member.clone(),
            member: target.member.clone(),
            presence: pending.appearance().clone(),
            endpoint: target.endpoint.clone(),
            connection: pending.binding().clone(),
            local: caps.clone(),
            remote: caps,
            send_media: BTreeSet::from([Medium::Audio]),
            receive_media: BTreeSet::from([Medium::Audio]),
            may_control: true,
            may_route_source: false,
        };
        Ok((owner, old))
    }
    pub(crate) fn final_route_current(
        &self,
        view: &rvoip_sip::adapter::SipFinalRouteView,
        record: &str,
        role: rvoip_sip::adapter::SipManagedRouteRole,
    ) -> bool {
        self.leg.upgrade().is_some_and(|leg| {
            view.scope().attempt_binding().0 == record
                && view.scope().role() == role
                && view.is_current_for(&leg.context, view.scope())
                && view.codec() == &self.codec
        })
    }
    pub(crate) fn final_route_context(
        &self,
    ) -> ControlResult<Arc<rvoip_sip::adapter::SipDeviceReplacementContext>> {
        Ok(self
            .leg
            .upgrade()
            .ok_or(StreamControlError::Cancelled)?
            .context
            .clone())
    }
    pub(crate) fn owner_with_final_route(
        &self,
        read: &TelephoneReplacementMediaRead,
        view: &rvoip_sip::adapter::SipFinalRouteView,
        record: &str,
    ) -> ControlResult<MediaOwner> {
        let (owner, old) = self.raw_owners_in(read, Some((view, record)))?;
        self.owner_from_current_resources(owner, old)
    }
    pub(super) fn owner(&self, read: &TelephoneReplacementMediaRead) -> ControlResult<MediaOwner> {
        let (owner, old) = self.raw_owners(read)?;
        self.owner_from_current_resources(owner, old)
    }
    fn owner_from_current_resources(
        &self,
        owner: MediaOwner,
        old: MediaOwner,
    ) -> ControlResult<MediaOwner> {
        let proof = self.proof.get();
        match proof.filter(|p| p.is_committed()) {
            Some(proof) => proof.current_replacement_resources(owner, &old, &self.pending),
            None => Ok(owner),
        }
    }
}
struct Held {
    invocation: Invocation,
    owner: MediaOwner,
}
impl MediaAuthorityLease for Held {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        self.invocation
            .read
            .requires_resources_attempt(&self.invocation.attempt)
            .map_err(|_| StreamControlError::Authority)?;
        self.invocation
            .policy
            .owner(&self.invocation.read)
            .map(Box::new)
    }
    fn control_prepared(
        &self,
        proof: &Arc<PreparedMediaObservation>,
    ) -> ControlResult<Box<MediaOwner>> {
        self.invocation
            .read
            .requires_resources_attempt(&self.invocation.attempt)
            .map_err(|_| StreamControlError::Authority)?;
        let policy = &self.invocation.policy;
        let (owner, old) = policy.raw_owners(&self.invocation.read)?;
        let _writer = policy
            .proof_activation
            .try_lock()
            .map_err(|_| StreamControlError::NotReady)?;
        if policy
            .proof
            .get()
            .is_some_and(|old| !Arc::ptr_eq(old, proof))
        {
            return Err(StreamControlError::Authority);
        }
        let owner = proof.activate_replacement_resources(owner, &old, &policy.pending)?;
        policy.proof.get_or_init(|| proof.clone());
        Ok(Box::new(owner))
    }
}
struct Fresh {
    owner: MediaOwner,
    _read: TelephoneReplacementMediaRead,
}
impl MediaAuthorityLease for Fresh {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
}
impl MediaPolicy for Policy {
    fn current_established_rtp_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: rvoip_core::Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        use crate::canonical_media::sip_installed::Direction;
        if self
            .installed_routes()
            .is_ok_and(|routes| routes.private_audio_is_retired())
        {
            return Some(Err(StreamControlError::Authority));
        }
        if let Some(private) = self.runtime.upgrade().and_then(|runtime| {
            runtime
                .media
                .current_private_rtp_packet(scope, transport, binding)
        }) {
            return Some(private);
        }
        if let Some(programme) = self.selected_programme_packet(scope, transport, binding) {
            return Some(programme);
        }
        if !self.uses_installed_rtp() {
            return None;
        }
        let direction = match scope.purpose {
            MediaPurpose::Publish => Direction::Publish,
            MediaPurpose::Receive { .. } => Direction::IntoSip,
            MediaPurpose::Control => return None,
        };
        Some(self.installed_rtp(direction, scope, transport, binding))
    }

    fn current_audio_preparation(
        &self,
        scope: &MediaScope<'_>,
        purpose: &local_audio::LocalAudioPurpose,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.preparation_authority(scope, purpose, false)
    }
    fn current_local_audio(
        &self,
        scope: &MediaScope<'_>,
        purpose: &local_audio::LocalAudioPurpose,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.preparation_authority(scope, purpose, true)
    }
    fn current(&self, scope: &MediaScope<'_>) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if !matches!(scope.purpose, MediaPurpose::Control) {
            if let Some(programme) = self.programme.load_full() {
                return programme.boxed_packet(scope);
            }
        }
        if self.established.get().is_some() {
            return self.established_current(scope);
        }
        self.scope(scope)?;
        if !matches!(scope.purpose, MediaPurpose::Control) {
            return Err(StreamControlError::NotReady);
        }
        let runtime = self
            .runtime
            .upgrade()
            .ok_or(StreamControlError::Cancelled)?;
        let read = runtime
            .media
            .store
            .try_telephone_replacement_media_read(self.origin.clone())
            .map_err(|_| StreamControlError::Authority)?;
        let owner = self.owner(&read)?;
        Ok(Box::new(Fresh { owner, _read: read }))
    }
    fn current_control(
        &self,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<MediaControl> {
        if let Some(i) =
            held.downcast_ref::<crate::canonical_media::consultation::AudienceInvocation>()
        {
            self.established_scope(scope)?;
            return i.telephone_control(self, scope, intent);
        }
        if let Some(i) = held.downcast_ref::<crate::canonical_media::handoff::HandoffInvocation>() {
            self.established_scope(scope)?;
            return i.audience().telephone_control(self, scope, intent);
        }
        if let Some(i) =
            held.downcast_ref::<crate::canonical_replacement::continuation::Invocation>()
        {
            if !i.controls_telephone(self) {
                return Err(StreamControlError::Authority);
            }
            self.established_scope(scope)?;
            return i.media_control(scope, intent);
        }
        let root = self.scope(scope)?;
        if let Some(i) = held.downcast_ref::<super::continuation::Invocation>() {
            if !std::ptr::eq(self, Arc::as_ptr(&i.started.policy)) {
                return Err(StreamControlError::Authority);
            }
            return i.media_control(scope, intent);
        }
        let i = held
            .downcast_ref::<Invocation>()
            .filter(|i| std::ptr::eq(self, Arc::as_ptr(&i.policy)))
            .ok_or(StreamControlError::Authority)?;
        i.read
            .requires_resources_attempt(&i.attempt)
            .map_err(|_| StreamControlError::Authority)?;
        let allowed = match intent {
            MediaControlIntent::Initialize => true,
            MediaControlIntent::Change {
                expected,
                desired,
                replace,
            } => *expected == 0 && replace.is_empty() && **desired == [self.desired()],
            MediaControlIntent::Gate {
                expected,
                streams,
                action,
            } => {
                *expected == 1
                    && *action == StreamGateAction::Mute
                    && **streams == BTreeSet::from([self.desired().logical_id])
            }
            _ => false,
        };
        if !allowed {
            return Err(StreamControlError::Authority);
        }
        let owner = self.owner(&i.read)?;
        let expiry = tokio::time::Instant::now()
            + std::time::Duration::from_secs(
                (i.read.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64,
            );
        MediaControl::new(
            Box::new(Held {
                invocation: i.clone(),
                owner,
            }),
            root.handle.cancellation(),
            root.deadline.min(expiry),
        )
    }
}
impl Runtime {
    pub(crate) async fn prepare_telephone_resources(
        self: &Arc<Self>,
        root: &Arc<PreparedReplacement>,
        leg: &Arc<allocation::Allocated>,
        submitted: Arc<connect_store::TelephoneReplacementSubmitted>,
    ) -> Result<()> {
        let _roles = root.role_projection.lock().await;
        let previous = { leg.resources.lock().map_err(|_| Error::storage())?.clone() };
        if let Some(previous) = previous {
            return self.record_telephone_resources(&previous).await;
        }
        let admission =
            admission::Admission::new(root.deadline, root.handle.cancellation(), i64::MAX);
        let original_submission = submitted.clone();
        let (origin, read) = admission
            .read(self, move |store, until, wait| {
                store.telephone_replacement_media_origin_with_wait(
                    original_submission.clone(),
                    until,
                    wait,
                )
            })
            .await?;
        let codec = leg.context.negotiated_audio_codec().map_err(|_| {
            Error::new(
                "unsupported-media-profile",
                "SIP audio negotiation is not available",
            )
        })?;
        if !read.allows_audio(&codec.name) || codec.payload_type.is_none() {
            return Err(Error::new(
                "unsupported-media-profile",
                "Negotiated SIP audio is outside Session acceptance",
            ));
        }
        let policy = Arc::new(Policy {
            dtmf_registration: format!("dtmfsip_{}", uuid::Uuid::new_v4().simple()),
            tone_order: Default::default(),
            registry: OnceLock::new(),
            runtime: Arc::downgrade(self).into(),
            root: Arc::downgrade(root).into(),
            leg: Arc::downgrade(leg).into(),
            origin: origin.clone(),
            codec,
            pending: root.handle.prepared_binding(),
            proof: OnceLock::new(),
            proof_activation: Mutex::new(()),
            established: OnceLock::new(),
            programme: arc_swap::ArcSwapOption::empty(),
            incumbent_projection: tokio_util::sync::CancellationToken::new(),
            binding: OnceLock::new(),
            preparation_operation: OnceLock::new(),
            preparation_snapshot: OnceLock::new(),
            resources: OnceLock::new(),
        });
        self.media
            .register_telephone_target(&policy, &read.source().context().session_id)
            .map_err(|_| Error::forbidden())?;
        let original_until = read.expires_at();
        drop(read);
        // Retry only before reservation. Every fresh admission is clipped to
        // the original interval; begin consumes it before acquiring its Writer.
        let original_origin = origin.clone();
        let attempt = admission
            .run(self, move |store, until, wait| {
                *until = (*until).min(original_until);
                let read = match store.telephone_replacement_media_read_with_wait(
                    original_origin.clone(),
                    until,
                    wait,
                ) {
                    Ok(read) => read,
                    Err(error) if error.code == "authority-busy" => return Ok(None),
                    Err(error) => return Err(error),
                };
                store.try_begin_telephone_replacement_resources_with_wait(read, *until, wait)
            })
            .await?;
        // Once reserved, all failures retain this exact attempt and no begin
        // or transport/codec operation can be retried.
        let result = async {
            let original_attempt = attempt.clone();
            let read = admission
                .read(self, move |store, _, wait| {
                    store.telephone_replacement_resources_attempt_read_with_wait(
                        original_attempt.clone(),
                        wait,
                    )
                })
                .await?;
            let i = Arc::new(Invocation {
                policy: policy.clone(),
                read: Arc::new(read),
                attempt: attempt.clone(),
            });
            let controller = leg
                .context
                .prepare_media_controller(self.media.clone(), 4, i.as_ref())
                .map_err(|error| refused("controller", error))?;
            controller
                .change_with_held(
                    0,
                    &[policy.desired()],
                    &BTreeSet::new(),
                    root.deadline,
                    root.handle.cancellation(),
                    i.clone(),
                )
                .await
                .map_err(|error| refused("configure-or-mute", error))?;
            controller
                .set_media_gate_with_held(
                    1,
                    &BTreeSet::from([policy.desired().logical_id]),
                    StreamGateAction::Mute,
                    root.deadline,
                    i.clone(),
                )
                .await
                .map_err(|error| refused("configure-or-mute", error))?;
            let bindings = controller.active_bindings();
            if bindings.len() != 1 || controller.revision() != 2 || !i.read.current() {
                return Err(Error::forbidden());
            }
            let b = &bindings[0];
            policy
                .binding
                .set(b.clone())
                .map_err(|_| Error::forbidden())?;
            let MediaFormat::Encoded {
                name,
                clock_rate_hz,
                channels,
                fmtp,
            } = &b.negotiated.format
            else {
                return Err(Error::forbidden());
            };
            let observation = TelephoneAudioResources {
                candidate: root
                    .handle
                    .prepared_binding()
                    .binding()
                    .connection()
                    .as_str()
                    .into(),
                generation: b.connection_generation,
                call_id: leg.receipt.call_id().into(),
                stream_id: b.negotiated.requested.logical_id.as_str().into(),
                stream_local_id: u32::from(b.stream_local_id),
                stream_generation: b.generation,
                stream_revision: controller.revision(),
                codec: name.to_ascii_lowercase(),
                clock_rate_hz: *clock_rate_hz,
                channels: *channels,
                fmtp: fmtp.clone(),
                payload_type: policy.codec.payload_type.ok_or_else(Error::forbidden)?,
                prepared_muted: true,
                media_ready: false,
            };
            let capture = Arc::new(attempt.prepared(observation)?);
            Ok((controller, capture))
        }
        .await;
        match result {
            Ok((controller, capture)) => {
                policy
                    .resources
                    .set(capture.clone())
                    .map_err(|_| Error::forbidden())?;
                let started = Arc::new(Started {
                    policy,
                    controller,
                    capture,
                    phases: Mutex::new(Vec::new()),
                    commit: Mutex::new(None),
                    preparation: OnceLock::new(),
                });
                *leg.resources.lock().map_err(|_| Error::storage())? = Some(started.clone());
                self.record_telephone_resources(&started).await?;
                drop(_roles);
                self.prepare_telephone_private(root, leg, &started).await
            }
            Err(error) => {
                root.handle.cancel();
                let capture = Arc::new(attempt.uncertain());
                *leg.resource_failure.lock().map_err(|_| Error::storage())? = Some(capture.clone());
                retry_metadata(&self.media.store, &self.stop, || {
                    let store = self.media.store.clone();
                    let capture = capture.clone();
                    store_call(move || store.record_telephone_replacement_resources(&capture))
                })
                .await?;
                Err(error)
            }
        }
    }
    async fn record_telephone_resources(&self, started: &Started) -> Result<()> {
        retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let capture = started.capture.clone();
            store_call(move || store.record_telephone_replacement_resources(&capture))
        })
        .await?;
        Ok(())
    }
}
