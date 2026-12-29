//! Native target negotiation runs with one physical owner and a bounded,
//! resource-only exchange. Fresh signed proof is required for activation.
mod dispatch;
use super::{
    owner_move::NativeMove,
    owner_start_control::{Invocation, Proof},
    owner_webrtc::{Custody, Lifecycle},
    *,
};
use crate::{
    canonical_native::Reply,
    canonical_replacement::Activation,
    canonical_runtime::{Physical, Runtime},
    session_runtime::{
        replace::target::{GatePlan, StartWork},
        replace_submit,
    },
};
use connect_media::replace::target::{Direction, Medium as Kind, Stream};
use connect_protocol::{connection_control::OfferIntent, Error, Result};
use rvoip_core::{
    adapter::ConnectionAdapter, ids::ConversationId,
    participant_transitions::PreparedParticipantReplacement, staged_streams::StreamController,
    stream_lifecycle::StreamDirection,
};
use rvoip_uctp::{
    staged_media::StagedRtpScope,
    v2::native_negotiation::{NativeDataObserver, ReplacementReadinessChallenge},
};
use std::sync::OnceLock;
use tokio::time::Instant;

pub(super) struct Start {
    pub(super) root: crate::back_reference::BackRef<NativeMove>,
    pub(super) record: String,
    pub(super) nonce: String,
    pub(super) policy: Arc<Policy>,
    pub(super) principal: AuthenticatedPrincipal,
    pub(super) target: PeerConnectionProjection,
    pub(super) pending: PreparedParticipantReplacement,
    pub(super) plan: NativeOfferPlan,
    pub(super) profile: Arc<NativeMediaProfile>,
    pub(super) activation: OnceLock<Arc<Activation>>,
    pub(super) routes: Arc<super::owner_program::Routes>,
    pub(super) private: OnceLock<Arc<super::owner_packets::PrivateAudio>>,
}

pub(super) struct Started {
    pub(super) start: Arc<Start>,
    pub(super) controller: Arc<StreamController>,
    pub(super) lifecycle: Lifecycle,
    pub(super) accepted: Vec<String>,
    pub(super) observer: Option<Arc<data_writes::PendingObserver>>,
}

impl Start {
    pub(super) fn owners(&self) -> ControlResult<(MediaOwner, MediaOwner)> {
        let root = self.root.upgrade().ok_or(StreamControlError::Authority)?;
        root.current().map_err(denied)?;
        let source = &root.source;
        let old = source.owner(&source.original_view, &source.principal, false)?;
        let old = source
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(old)?;
        let target = crate::canonical_replacement::pending_owner(
            &self.principal,
            &self.pending,
            &self.profile,
            &self.plan,
            &self.target,
        )?;
        Ok((target, old))
    }

    fn new(
        runtime: &Arc<Runtime>,
        root: &Arc<NativeMove>,
        command: &AuthorizedEnvelope,
        intent: &OfferIntent,
    ) -> Result<Arc<Self>> {
        // The same rule as at allocation, before any plan is made.
        connect_protocol::replacement_readiness::validate_target_streams(&intent.offer)?;
        let view = root.view(runtime, intent)?;
        let session = root.source.original_view.session.clone();
        let pending = root
            .prepared
            .get()
            .ok_or_else(Error::forbidden)?
            .prepared_binding();
        // A Session handoff changes the live speaker role without changing
        // the original Conversation membership. The pending Core appearance
        // and this exact source's current Session role must still agree.
        let source =
            connect_session_runtime::ConnectionId::new(root.source.origin.runtime_connection_id())
                .map_err(|_| Error::forbidden())?;
        let presence_role = runtime
            .session_owner
            .get()
            .and_then(|owner| owner.role_of(&source))
            .ok_or_else(Error::forbidden)?;
        if pending.appearance().role()
            != &crate::canonical_runtime::participant_role(&presence_role)
        {
            return Err(Error::forbidden());
        }
        let target = PeerConnectionProjection {
            session_lifetime: Default::default(),
            presence_role: presence_role.to_string(),
            session,
            connection: view.connection,
            runtime_connection_id: root.candidate.as_str().to_owned(),
            device_id: root.endpoint.device.clone(),
            endpoint_address: root.endpoint.address.clone(),
            endpoint_transport: root.endpoint.transport.clone(),
            endpoint_capabilities: root.endpoint.capabilities.clone(),
            accepted_capabilities: view.accepted_capabilities,
            offer: intent.offer.clone(),
            private_consultation: None,
            handoff_preparation: false,
            publication_suspended: false,
        };
        let (profile, plan) = offer_plan(
            &target,
            &crate::canonical_native::base_profile()?,
            command.principal(),
        )
        .map_err(|_| {
            Error::new(
                "unsupported-media-profile",
                "Replacement target has no accepted audio codec",
            )
        })?;
        let allocated = root.allocated.get().ok_or_else(Error::forbidden)?;
        if let Some(original) = &allocated.video {
            original.validate_offer(&intent.offer)?;
            original.validate_selected(plan.selected())?;
        } else if intent
            .offer
            .get("webrtc_video_receive_reservation")
            .is_some()
        {
            return Err(Error::forbidden());
        }
        let start = Arc::new(Self {
            root: Arc::downgrade(root).into(),
            record: pending.intent().operation_id.clone(),
            nonce: format!("replacement-ready-{}", uuid::Uuid::new_v4()),
            policy: runtime.media.clone(),
            principal: command.principal().clone(),
            target,
            pending,
            plan,
            profile,
            activation: OnceLock::new(),
            routes: Default::default(),
            private: OnceLock::new(),
        });
        start.owners().map_err(|_| Error::forbidden())?;
        Ok(start)
    }

    fn gate(&self, root: &NativeMove) -> GatePlan {
        let streams = self
            .plan
            .selected()
            .iter()
            .map(|s| Stream {
                medium: match s.requested.medium {
                    Medium::Audio => Kind::Audio,
                    Medium::Video => Kind::Video,
                    _ => Kind::Other,
                },
                direction: match s.requested.direction {
                    StreamDirection::Both => Direction::Both,
                    StreamDirection::Send => Direction::Send,
                    StreamDirection::Receive => Direction::Receive,
                },
                logical_id: s.requested.logical_id.as_str().to_owned(),
            })
            .collect();
        GatePlan {
            streams,
            mapped: Some(
                root.video
                    .as_ref()
                    .map(|v| {
                        v.private()
                            .receivers
                            .into_iter()
                            .map(|r| r.replacement.as_str().to_owned())
                            .collect()
                    })
                    .unwrap_or_default(),
            ),
            counted_video_required: root.endpoint.transport
                != connect_protocol::provisioning::EndpointTransport::Webrtc,
            nonce: self.nonce.clone(),
        }
    }

    pub(super) fn planning(
        self: &Arc<Self>,
        command: &Arc<AuthorizedEnvelope>,
        physical: &Arc<Physical>,
        deadline: Instant,
    ) -> Result<Arc<Invocation>> {
        self.invocation(command, physical, deadline, Proof::Admission)
    }

    pub(super) async fn authorize(
        self: &Arc<Self>,
        command: &Arc<AuthorizedEnvelope>,
        physical: &Arc<Physical>,
        deadline: Instant,
    ) -> Result<Arc<Invocation>> {
        let proof = command
            .reauthorize_resource_preparation()
            .await
            .map_err(|_| Error::forbidden())?;
        self.invocation(command, physical, deadline, Proof::Activation(proof))
    }

    fn invocation(
        self: &Arc<Self>,
        command: &Arc<AuthorizedEnvelope>,
        physical: &Arc<Physical>,
        deadline: Instant,
        proof: Proof,
    ) -> Result<Arc<Invocation>> {
        let current = Arc::new(Invocation {
            start: self.clone(),
            command: command.clone(),
            physical: physical.clone(),
            proof,
            deadline,
        });
        current.current().map_err(|_| Error::forbidden())?;
        Ok(current)
    }

    // Narrow the original command in place. The caller keeps the exchange
    // alive through Start confirmation without retaining a Store admission.
    pub(super) fn prepare_resource(
        &self,
        command: Arc<AuthorizedEnvelope>,
        deadline: Instant,
    ) -> Result<Arc<AuthorizedEnvelope>> {
        let command = Arc::try_unwrap(command)
            .map_err(|_| Error::new("conflict", "Target invocation is still shared"))?;
        let streams = self
            .plan
            .selected()
            .iter()
            .map(|s| s.requested.logical_id.as_str().to_owned())
            .collect();
        Ok(Arc::new(
            command
                .into_resource_preparation(
                    self.target.connection.participant_id.clone(),
                    streams,
                    deadline,
                )
                .map_err(|_| Error::forbidden())?,
        ))
    }

    async fn activate(
        self: &Arc<Self>,
        runtime: &Arc<Runtime>,
        physical: &Arc<Physical>,
        a: Arc<AuthorizedEnvelope>,
        work: &StartWork,
        deadline: Instant,
        rtc: Option<&mut Custody>,
    ) -> Result<(Arc<Started>, Arc<AuthorizedEnvelope>)> {
        let gate = work.gate.as_ref().ok_or_else(Error::forbidden)?;
        let (source, target) = gate.generations();
        let challenge = ReplacementReadinessChallenge::new(
            self.record.clone(),
            gate.nonce().to_owned(),
            source,
            target,
        )
        .map_err(|_| Error::forbidden())?;
        if let Some(custody) = rtc {
            return Box::pin(self.activate_webrtc(runtime, physical, a, work, deadline, custody))
                .await;
        }
        let native = runtime.native_adapter(physical.binding.transport())?;
        let id = self.pending.binding().connection();
        let view = &self.target.connection;
        let scope = StagedRtpScope {
            session: SessionId::from_string(view.session_id.clone()),
            connection: id.clone(),
            owner: a.principal().ownership_key(),
            wire_conversation: Some(view.conversation_id.clone()),
            wire_session: view.session_id.clone(),
            wire_connection: view.connection_id.clone(),
        };
        let observer = self
            .profile
            .supports_data()
            .then(|| Arc::new(data_writes::PendingObserver::new(scope.clone())));
        let current = self.planning(&a, physical, deadline)?;
        self.register().map_err(|_| Error::forbidden())?;
        let controller = native
            .configure_negotiated_media_with_held(
                id,
                &a,
                ConversationId::from_string(view.conversation_id.clone()),
                scope,
                self.policy.clone(),
                self.profile.clone(),
                observer.clone().map(|o| o as Arc<dyn NativeDataObserver>),
                8,
                current.as_ref(),
            )
            .map_err(|_| Error::forbidden())?;
        let activation = native
            .native_media_activation(id, &a)
            .map_err(|_| Error::forbidden())?;
        self.activation
            .set(Arc::new(Activation::Native(activation.clone())))
            .map_err(|_| Error::forbidden())?;
        let candidate = controller
            .stage_initial_selected_with_held(
                self.plan.selected(),
                deadline,
                a.invocation_cancellation(),
                current.clone(),
            )
            .await
            .map_err(|_| Error::forbidden())?;
        drop(current);
        let a = self.prepare_resource(a, deadline)?;
        let prepared = native
            .prepare_quarantined_native_offer(id, a.clone(), candidate, Some(challenge))
            .await
            .map_err(|_| Error::forbidden())?;
        let fresh = self.authorize(&a, physical, deadline).await?;
        let outcome = prepared
            .activate_muted(fresh.clone())
            .await
            .map_err(|_| Error::forbidden())?;
        fresh.current().map_err(|_| Error::forbidden())?;
        if activation.confirmed_generation() != Some(self.pending.generation())
            || controller.revision() != 2
            || !native.is_connection_live(id)
            || outcome.accepted.len() != self.plan.selected().len()
            || self
                .plan
                .selected()
                .iter()
                .any(|s| !outcome.accepted.contains(&s.requested.logical_id))
        {
            return Err(Error::forbidden());
        }
        let lifecycle = runtime.prepare_replacement_native_lifecycle(id, &a, physical)?;
        let started = Arc::new(Started {
            start: self.clone(),
            controller,
            accepted: outcome
                .accepted
                .iter()
                .map(|s| s.as_str().to_owned())
                .collect(),
            lifecycle: Lifecycle::Native(lifecycle),
            observer,
        });
        Ok((started, a))
    }
}
