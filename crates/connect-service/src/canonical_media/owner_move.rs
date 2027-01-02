//! Native device replacement under the Session owner. Preparation is local
//! to Core. Only the executor can promote a still-current preparation.
#[path = "owner_admission.rs"]
mod admission;
#[path = "owner_candidate.rs"]
mod candidate;
#[path = "owner_setup.rs"]
mod setup;
use super::*;
use crate::canonical_runtime::Runtime;
use crate::session_runtime::replace_submit::Admission;
use connect_protocol::{Error, Result};
use connect_session_runtime::{OriginalId, SlotRef};
use connect_store::VerifiedEndpoint;
use rvoip_core::ids::ParticipantId;
use rvoip_core::orchestrator::participant_control::{
    ControlResult as ParticipantResult, DeviceReplacementPreparation, ParticipantControlError,
    ParticipantReplacementAuthority, ParticipantReplacementControl, ParticipantReplacementLease,
    ParticipantReplacementScope, ReplacementPhase,
};
use rvoip_core::participant_transitions::{
    EndpointConfirmationPolicy, ParticipantReplacementMutation,
};
use std::sync::OnceLock;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(crate) struct NativeMove {
    pub(super) runtime: crate::back_reference::BackRef<Runtime>,
    pub(super) retirement: super::owner_retirement::Retirement,
    pub(super) watch: super::owner_revocation::Watch,
    pub(super) video: Option<Box<super::owner_video::Video>>,
    pub(super) private: Option<established_native::private_rtp::PrivateMove>,
    pub(crate) source: super::owner_source::Source,
    pub(crate) retained: super::owner_kept::Kept,
    pub(crate) endpoint: Arc<VerifiedEndpoint>,
    pub(crate) provisional: Option<Arc<crate::canonical_native::workers::Pending>>,
    pub(crate) credential: crate::StoreCredentialBinding,
    pub(super) controller: connect_store::RuntimeCredentialWitness,
    pub(super) membership: Arc<connect_store::RuntimeControllerMembership>,
    pub(super) edges: super::owner_routes::Directions,
    pub(super) sip: Option<super::sip_installed::Retained>,
    pub(crate) slot: SlotRef,
    pub(crate) original: OriginalId,
    pub(super) operation: String,
    pub(super) expected_revision: u64,
    pub(super) conversation_k: i64,
    pub(crate) candidate: ConnectionId,
    pub(crate) deadline: Instant,
    pub(crate) cancel: CancellationToken,
    setup_admission: OnceLock<(String, u64)>,
    pub(crate) prepared: OnceLock<Arc<DeviceReplacementPreparation>>,
    pub(super) allocated: OnceLock<super::owner_allocation::Allocation>,
    pub(super) started: OnceLock<Arc<super::owner_start::Started>>,
    pub(super) audio:
        OnceLock<Arc<crate::session_runtime::replace_participant_control::RvoipParticipantControl>>,
}

impl std::fmt::Debug for NativeMove {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeMove").finish_non_exhaustive()
    }
}

impl NativeMove {
    /// Resolve the caller, both media owners and the provisioned endpoint
    /// before the durable acceptance. The request cannot supply principals.
    pub(crate) async fn capture(
        runtime: &Arc<Runtime>,
        credential: &crate::StoreCredentialBinding,
        controller: connect_store::RuntimeCredentialWitness,
        membership: Option<Arc<connect_store::RuntimeControllerMembership>>,
        admission: &mut Admission,
    ) -> Result<()> {
        use connect_protocol::provisioning::EndpointTransport;
        let submit = &mut admission.submit;
        let request = submit.scope.request.as_ref().ok_or_else(Error::forbidden)?;
        let candidate::Destination {
            endpoint,
            provisional,
        } = runtime.replacement_destination(&request.intent)?;
        let authority = submit.authority.as_mut().ok_or_else(Error::forbidden)?;
        let actor = &credential.actor;
        if endpoint.tenant != credential.tenant_id
            || endpoint.identity != actor.identity_id
            || actor.identity_id != submit.key.owner
            || !actor.permits("connection.replace")
            || !actor.permits_recipient(&authority.initiator_identity)
            || !actor.permits_recipient(&authority.retained_identity)
            || !endpoint.permits_move(actor)
        {
            return Err(Error::forbidden());
        }
        // A device carries only the media it was provisioned for, in a move
        // as in an ordinary offer. Refuse before anything is reserved.
        let moves_video = matches!(
            &request.intent,
            connect_protocol::transitions::TransitionIntent::Replace { video: Some(_), .. }
        );
        let carries = |kind: &str| endpoint.capabilities.iter().any(|have| have == kind);
        if !carries("audio") || (moves_video && !carries("video")) {
            return Err(Error::forbidden());
        }
        use connect_durable::ReplacementTransport;
        authority.transport = Some(match endpoint.transport {
            EndpointTransport::Quic | EndpointTransport::Webtransport => {
                ReplacementTransport::Native
            }
            EndpointTransport::Webrtc => ReplacementTransport::Webrtc,
            EndpointTransport::Telephone => ReplacementTransport::Telephone,
            _ => return Err(Error::forbidden()),
        });
        let retained = super::owner_kept::Kept::find(
            runtime,
            &ConnectionId::from_string(
                submit
                    .scope
                    .retained
                    .as_ref()
                    .ok_or_else(Error::forbidden)?
                    .as_str(),
            ),
        )?;
        let source = super::owner_source::Source::find(
            runtime,
            admission.slot,
            &request.session_id,
            &ConnectionId::from_string(submit.old.as_str()),
            &retained,
            super::owner_source::native_destination(
                &endpoint.transport,
                provisional.is_some() || authority.candidate_connection_id.is_some(),
                matches!(
                    &request.intent,
                    connect_protocol::transitions::TransitionIntent::Replace { video: Some(_), .. }
                ),
            ),
        )?;
        if source.original_view.session.actor.identity_id != actor.identity_id
            || (source.phone().is_none() && source.principal.subject != actor.identity_id)
            || retained.subject() != authority.retained_identity
            || source.origin.membership_epoch() != authority.actor_epoch
            || source.origin.participant_id() != authority.actor_participant_id
            || source.origin.connection_id() != authority.source_connection_id
            || retained.origin.connection_id() != authority.retained_connection_id
            || source.original_view.connection.endpoint_id == endpoint.id
        {
            return Err(Error::forbidden());
        }
        for (session, conversation) in [
            (source.origin.session_id(), source.origin.conversation_id()),
            (
                retained.origin.session_id(),
                retained.origin.conversation_id(),
            ),
        ] {
            if session != request.session_id || conversation != request.conversation_id {
                return Err(Error::forbidden());
            }
        }
        for view in std::iter::once(&source.original_view)
            .chain(retained.device().ok().map(|entry| &entry.original_view))
        {
            if view.session.initiator_identity != authority.initiator_identity {
                return Err(Error::forbidden());
            }
        }
        let original = submit.key.replacement_id().ok_or_else(Error::forbidden)?;
        let membership = membership.ok_or_else(Error::forbidden)?;
        let telephone = super::owner_telephone::Destination::resolve(
            runtime,
            &endpoint,
            &request.intent,
            &authority.retained_identity,
            Some(membership.clone()),
        )?;
        // The installed route supplies its own policy deadline.
        let window = telephone
            .as_ref()
            .map_or(30, |t| t.account.route.policy.timeout_seconds);
        let deadline = Instant::now() + std::time::Duration::from_secs(u64::from(window));
        let expected_revision = request.expected_revision;
        let private_audio = authority.transport == Some(ReplacementTransport::Native)
            && provisional.is_none()
            && authority.candidate_connection_id.is_none()
            && !matches!(
                &request.intent,
                connect_protocol::transitions::TransitionIntent::Replace { video: Some(_), .. }
            );
        let private = match retained.device() {
            Ok(_) if source.phone().is_some() => None,
            Ok(kept) => established_native::private_rtp::PrivateMove::capture(
                runtime,
                admission.slot,
                source.device().map_err(|_| Error::forbidden())?,
                kept,
                private_audio,
            )?,
            // A device of the mover's own or their own phone can take over
            // beside a called phone. Its account already lists the person kept.
            Err(_) if !private_audio && telephone.is_none() => return Err(Error::forbidden()),
            Err(_) => None,
        };
        if let Some(pair) = &private {
            authority.private_consultation = Some(pair.grant.consultation().to_owned());
        }
        let sip = if source.phone().is_none()
            && (private_audio || retained.is_phone())
            && private.is_none()
        {
            runtime
                .media
                .retained_sip(source.device().map_err(|_| Error::forbidden())?)
                .map_err(super::sip_installed::packet_prepare_error)?
        } else {
            None
        };
        // The right that names both people, in both directions, exists only
        // while these two are the Session's current pair.
        if retained.is_phone()
            && !sip.as_ref().is_some_and(|sip| {
                sip.names(&ConnectionId::from_string(
                    retained.origin.runtime_connection_id(),
                ))
            })
        {
            return Err(Error::forbidden());
        }
        let plan = Arc::new(Self {
            sip,
            private,
            runtime: Arc::downgrade(runtime).into(),
            retirement: Default::default(),
            watch: Default::default(),
            video: super::owner_video::Video::capture(runtime, submit, &endpoint.transport)?,
            source,
            retained,
            endpoint,
            provisional,
            credential: credential.clone(),
            controller,
            membership,
            edges: super::owner_routes::Directions::capture(
                runtime,
                admission.slot,
                &submit.old,
                submit
                    .scope
                    .retained
                    .as_ref()
                    .ok_or_else(Error::forbidden)?,
                moves_video,
            )?,
            slot: admission.slot,
            original,
            operation: submit.key.operation.clone(),
            expected_revision,
            conversation_k: submit.conversation_k,
            candidate: ConnectionId::from_string(submit.new.as_str()),
            deadline,
            cancel: runtime.stop.child_token(),
            setup_admission: OnceLock::new(),
            prepared: OnceLock::new(),
            allocated: OnceLock::new(),
            started: OnceLock::new(),
            audio: OnceLock::new(),
        });
        plan.admit_current_pair().await?;
        plan.phone_moves_alone(runtime)?;
        if let Some(destination) = telephone {
            submit.scope.telephone = Some(destination.attach(plan)?);
        } else {
            submit.scope.native = Some(plan);
        }
        Ok(())
    }

    /// The writer must not enter Core, acquire the endpoint directory, or
    /// refresh authority. Keep only the original admission's revocation pins.
    pub(crate) fn intent_guard(
        &self,
        route: Option<connect_store::RuntimeCredentialWitness>,
    ) -> impl Fn() -> bool + Send + Sync + 'static {
        let controller = self.controller.clone();
        let membership = self.membership.clone();
        let endpoint = self.endpoint.clone();
        let deadline = self.deadline;
        let private = self.private.as_ref().map(|p| p.witness());
        let phone = self.source.phone_guard();
        move || {
            Instant::now() < deadline
                && private.as_ref().is_none_or(|current| current())
                && phone.as_ref().is_none_or(|current| current())
                && controller.current()
                && membership.current()
                && !endpoint.withdrawn()
                && route.as_ref().is_none_or(|pin| pin.current())
        }
    }

    pub(crate) fn current(&self) -> Result<Arc<Runtime>> {
        let runtime = self.runtime.upgrade().ok_or_else(Error::forbidden)?;
        if self.private.as_ref().is_some_and(|p| !p.current())
            || self.cancel.is_cancelled()
            || Instant::now() >= self.deadline
            || self.credential.actor.expires_at <= chrono::Utc::now().timestamp()
            || !self.controller.current()
            || !self.membership.current()
            || !runtime.endpoints.current(&self.endpoint)
            || self.allocated.get().is_some_and(|a| {
                !a.session.current()
                    || !a.credentials.current()
                    || a.physical
                        .upgrade()
                        .is_none_or(|p| p.lifetime.is_cancelled())
            })
        {
            return Err(Error::forbidden());
        }
        self.current_pair(&runtime)?;
        Ok(runtime)
    }

    /// Independent incumbent and retained authority. This check never
    /// grants anything to the targeted or withdrawn Device.
    pub(super) fn current_pair(&self, runtime: &Runtime) -> Result<()> {
        if self.sip.as_ref().is_some_and(|sip| !sip.current()) {
            return Err(Error::forbidden());
        }
        if let Ok(source) = self.source.device() {
            self.current_member(runtime, source)?;
        } else {
            self.source.check_phone(
                runtime,
                self.slot,
                self.retained.device().map_err(|_| Error::forbidden())?,
            )?;
            self.phone_moves_alone(runtime)?;
        }
        match self.retained.device() {
            Ok(kept) => self.current_member(runtime, kept),
            Err(_) => {
                let source = ConnectionId::from_string(self.source.origin.runtime_connection_id());
                if runtime.media.in_private_audio(&source) {
                    return Err(Error::forbidden());
                }
                self.retained.phone_current(runtime, self.slot)
            }
        }
    }

    /// The same physical connection, membership and credential are still
    /// live in this Session.
    pub(super) fn current_member(&self, runtime: &Runtime, bound: &Arc<Connection>) -> Result<()> {
        let id = ConnectionId::from_string(bound.origin.runtime_connection_id());
        let entry = runtime.media.entry(&id).map_err(|_| Error::forbidden())?;
        let (slot, generation) = bound.session_attachment().ok_or_else(Error::forbidden)?;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let attachment = connect_session_runtime::ConnectionId::new(id.as_str())
            .map_err(|_| Error::forbidden())?;
        if slot != self.slot
            || owner
                .read(slot, |s| {
                    s.attachment(&attachment).is_some_and(|a| {
                        a.generation == generation
                            && a.participant.as_str() == bound.origin.participant_id()
                            && a.membership_epoch == bound.origin.membership_epoch()
                            && matches!(a.state, connect_session_runtime::AttachmentState::Active)
                            && s.permit_of(&a.participant)
                                .is_some_and(|p| p.epoch == bound.origin.membership_epoch())
                    })
                })
                .ok()
                != Some(true)
            || !Arc::ptr_eq(bound, &entry)
            || !runtime.native_connection_live(&id)
            || !runtime.media.connection_lifetime_current(
                &bound.origin,
                Some(&bound.lifetime_binding().map_err(|_| Error::forbidden())?),
            )?
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn private_consultation(&self) -> Option<&str> {
        self.private.as_ref().map(|p| p.grant.consultation())
    }

    pub(crate) fn retirement_started(&self) -> bool {
        self.retirement.started()
    }

    pub(crate) fn release_preparation(&self) {
        self.watch.finish();
        if let Some(audio) = self.audio.get() {
            audio.forget(self.original.as_str());
        }
    }

    pub(crate) fn discard(&self) {
        self.cancel.cancel();
        if let Some(video) = self.video.as_ref() {
            video.stop_bridge();
        }
        self.release_preparation();
        if let Some(started) = self.started.get().filter(|_| !self.committed()) {
            started.lifecycle.stop_moving();
        }
        if let Some(handle) = self.prepared.get() {
            handle.cancel();
        }
    }
}

#[derive(Clone)]
pub(super) struct Preparation {
    pub(super) plan: Arc<NativeMove>,
    intent: ParticipantReplacementMutation,
    role: String,
}

impl NativeMove {
    pub(crate) fn target(&self) -> connect_media::replace::TargetEndpoint {
        let endpoint = &self.endpoint;
        connect_media::replace::TargetEndpoint {
            endpoint_id: endpoint.id.clone(),
            endpoint_revision: endpoint.revision,
            device_id: endpoint.device.clone(),
            device_kind: endpoint.device_kind.clone(),
            device_platform: endpoint.device_platform.clone(),
            transport: endpoint.transport.clone(),
            address: endpoint.address.clone(),
            capabilities: endpoint.capabilities.clone(),
            secret_ref: endpoint.secret_ref.clone(),
            route_owner_id: endpoint.route_owner.clone(),
        }
    }

    /// The state of Core's participants that the reservation builds on. Another
    /// thread may hold it for a moment, which is no reason to refuse the move.
    /// Nothing is asked of Core here.
    pub(crate) async fn observe_participants(&self) -> Result<u64> {
        let runtime = self.current()?;
        let session = SessionId::from_string(self.source.origin.session_id());
        #[cfg(feature = "test-support")]
        runtime
            .media
            .await_core_reservation_for_test(&self.operation, self.deadline, &self.cancel)
            .await?;
        runtime
            .participant_revision_until(&session, self.deadline, &self.cancel)
            .await
    }

    pub(crate) fn reserve(
        self: &Arc<Self>,
        record_id: &str,
        role: &str,
        expected_revision: u64,
    ) -> Result<()> {
        let runtime = self.current()?;
        let session = SessionId::from_string(self.source.origin.session_id());
        let intent = ParticipantReplacementMutation {
            operation_id: record_id.to_owned(),
            correlation_id: record_id.to_owned(),
            expected_revision,
            participant: ParticipantId::from_string(self.source.origin.participant_id()),
            source: ConnectionId::from_string(self.source.origin.runtime_connection_id()),
            retained: ConnectionId::from_string(self.retained.origin.runtime_connection_id()),
            replacement: self.candidate.clone(),
            endpoint: EndpointId::from_string(self.endpoint.id.clone()),
            device: DeviceId::from_string(self.endpoint.device.clone()),
            confirmation: EndpointConfirmationPolicy::MediaOnly,
        };
        let held = Preparation {
            plan: self.clone(),
            intent: intent.clone(),
            role: role.to_owned(),
        };
        let handle=runtime.core.prepare_staged_device_replacement_with_held(
            &session,self.credential.principal().clone(),intent.clone(),self.deadline,self.cancel.clone(),&held
        ).map_err(|e| {
            tracing::debug!(target:"connect_service::session_runtime",?e,"Core declined native replacement preparation");
            Error::forbidden()
        })?;
        if handle.intent() != &intent
            || handle.is_committed()
            || handle.cancellation().is_cancelled()
            || handle.prepared_binding().appearance().role()
                != &crate::canonical_runtime::participant_role(role)
            || self.current().is_err()
        {
            handle.cancel();
            return Err(Error::forbidden());
        }
        self.prepared.set(handle).map_err(|other| {
            other.cancel();
            Error::new("conflict", "The original preparation was already installed")
        })?;
        if self.cancel.is_cancelled() {
            self.discard();
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

impl Preparation {
    pub(super) fn control(
        &self,
        policy: &Policy,
        scope: &ParticipantReplacementScope<'_>,
    ) -> ParticipantResult<ParticipantReplacementControl> {
        let runtime = self
            .plan
            .runtime
            .upgrade()
            .ok_or(ParticipantControlError::Authority)?;
        if !std::ptr::eq(policy, Arc::as_ptr(&runtime.media)) {
            return Err(ParticipantControlError::Authority);
        }
        self.current(scope)?;
        ParticipantReplacementControl::new(
            Box::new(self.clone()),
            self.plan.cancel.clone(),
            self.plan.deadline,
        )
    }
}

impl ParticipantReplacementLease for Preparation {
    fn current(
        &self,
        scope: &ParticipantReplacementScope<'_>,
    ) -> ParticipantResult<ParticipantReplacementAuthority> {
        let p = &self.plan;
        let deny = || ParticipantControlError::Authority;
        let runtime = p.current().map_err(|_| deny())?;
        let principal = p.credential.principal();
        let source = &p.source;
        if scope.phase != ReplacementPhase::Prepare
            || scope.plan.is_some()
            || scope.intent != &self.intent
            || scope.conversation.as_str() != source.origin.conversation_id()
            || scope.session.as_str() != source.origin.session_id()
            || !rvoip_core::staged_streams::reliable_data::same_credential(
                principal,
                scope.principal,
            )
        {
            return Err(deny());
        }
        let owner = runtime.session_owner.get().ok_or_else(deny)?;
        let source_id =
            connect_session_runtime::ConnectionId::new(source.origin.runtime_connection_id())
                .map_err(|_| deny())?;
        if owner.role_of(&source_id).as_deref() != Some(self.role.as_str()) {
            return Err(deny());
        }
        let current = |entry: &Connection| -> ParticipantResult<MediaOwner> {
            let owner = entry
                .owner(&entry.original_view, &entry.principal, false)
                .map_err(|_| deny())?;
            entry
                .activation()
                .map_err(|_| deny())?
                .ok_or_else(deny)?
                .current(owner)
                .map_err(|_| deny())
        };
        let old = source.active().map_err(|_| deny())?;
        match (p.retained.device(), &p.sip) {
            (Ok(kept), _) => drop(current(kept)?),
            (Err(_), Some(phone)) => drop(phone.control_owner().map_err(|_| deny())?),
            (Err(_), None) => return Err(deny()),
        }
        if old.member.participant() != &self.intent.participant
            || old.member.epoch() != source.origin.membership_epoch()
        {
            return Err(deny());
        }
        let binding = IdentityBinding::from_authenticated(
            if source.phone().is_some() {
                principal
            } else {
                &source.principal
            },
            IdentityId::from_string(p.endpoint.identity.clone()),
            chrono::Utc::now(),
        )
        .map_err(|_| deny())?;
        let mut endpoint = EndpointBinding::provision(
            binding.clone(),
            self.intent.endpoint.clone(),
            self.intent.device.clone(),
            crate::canonical_runtime::core_transport(&p.endpoint.transport).map_err(|_| deny())?,
            p.endpoint.address.clone(),
        )
        .map_err(|_| deny())?;
        endpoint
            .verify(&binding, "connect-store".into(), chrono::Utc::now())
            .map_err(|_| deny())?;
        Ok(ParticipantReplacementAuthority {
            actor: current_member(principal, &source.original_view.session).map_err(|_| deny())?,
            target: if source.phone().is_some() {
                current_member(principal, &source.original_view.session).map_err(|_| deny())?
            } else {
                old.member
            },
            endpoint,
            may_send_audio: self.role != "observer" && old.receive_media.contains(&Medium::Audio),
            may_receive_audio: old.send_media.contains(&Medium::Audio),
        })
    }
}
