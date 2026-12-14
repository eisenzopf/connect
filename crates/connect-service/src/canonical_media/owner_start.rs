//! Native target negotiation runs with one physical owner and a bounded,
//! resource-only exchange. Fresh signed proof is required for activation.
use super::{owner_move::NativeMove, owner_start_control::Invocation, *};
use crate::{
    canonical_native::Reply,
    canonical_native_lifecycle::PreparedReplacementLifecycle,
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
    pub(super) root: Weak<NativeMove>,
    pub(super) record: String,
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
    pub(super) lifecycle: PreparedReplacementLifecycle,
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
        let view = root.view(runtime, intent)?;
        let session = root.source.original_view.session.clone();
        let pending = root
            .prepared
            .get()
            .ok_or_else(Error::forbidden)?
            .prepared_binding();
        let target = PeerConnectionProjection {
            presence_role: session.actor.role.clone(),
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
        let start = Arc::new(Self {
            root: Arc::downgrade(root),
            record: pending.intent().operation_id.clone(),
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

    fn gate(&self) -> GatePlan {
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
            mapped: None,
            counted_video_required: false,
            nonce: format!("replacement-ready-{}", uuid::Uuid::new_v4()),
        }
    }

    async fn authorize(
        self: &Arc<Self>,
        command: &Arc<AuthorizedEnvelope>,
        physical: &Arc<Physical>,
        deadline: Instant,
    ) -> Result<Arc<Invocation>> {
        let proof = command
            .reauthorize_resource_preparation()
            .await
            .map_err(|_| Error::forbidden())?;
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

    async fn activate(
        self: &Arc<Self>,
        runtime: &Arc<Runtime>,
        physical: &Arc<Physical>,
        command: Arc<AuthorizedEnvelope>,
        work: &StartWork,
        deadline: Instant,
    ) -> Result<Arc<Started>> {
        let gate = work.gate.as_ref().ok_or_else(Error::forbidden)?;
        let (source, target) = gate.generations();
        let challenge = ReplacementReadinessChallenge::new(
            self.record.clone(),
            gate.nonce().to_owned(),
            source,
            target,
        )
        .map_err(|_| Error::forbidden())?;
        let command = Arc::try_unwrap(command)
            .map_err(|_| Error::new("conflict", "Target invocation is still shared"))?;
        let streams = self
            .plan
            .selected()
            .iter()
            .map(|s| s.requested.logical_id.as_str().to_owned())
            .collect();
        let a = Arc::new(
            command
                .into_resource_preparation(
                    self.target.connection.participant_id.clone(),
                    streams,
                    deadline,
                )
                .map_err(|_| Error::forbidden())?,
        );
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
        let current = self.authorize(&a, physical, deadline).await?;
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
        Ok(Arc::new(Started {
            start: self.clone(),
            controller,
            accepted: outcome
                .accepted
                .iter()
                .map(|s| s.as_str().to_owned())
                .collect(),
            lifecycle,
            observer,
        }))
    }
}

impl Runtime {
    pub(crate) async fn start_session_target(
        self: &Arc<Self>,
        command: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
    ) -> Result<Reply> {
        let intent = crate::canonical_native::intent(command.envelope())?;
        let record = intent.offer["replacement_preparation"]["operation_record_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?
            .to_owned();
        let replacer = self.replacer.get().ok_or_else(Error::forbidden)?;
        let (key, original, slot, named) =
            replacer.find_record(&record).ok_or_else(Error::forbidden)?;
        let root = replacer.native_plan(&record).ok_or_else(Error::forbidden)?;
        let allocated = root.allocated.get().ok_or_else(|| {
            Error::new("not-ready", "Allocate the signed target before starting it")
        })?;
        allocated.current(&physical, &command)?;
        if key.operation != intent.operation_id
            || allocated.intent.connection_id != intent.connection_id
            || allocated.intent.session_id != intent.session_id
            || allocated.intent.conversation_id != intent.conversation_id
            || allocated.webrtc.is_some()
            || !self.native_connection_live(&root.candidate)
        {
            return Err(Error::forbidden());
        }
        let proof = command
            .authority::<StoreInvocationAuthority>()
            .and_then(|a| a.peer_guard())
            .ok_or_else(Error::forbidden)?;
        let expires = proof.expires_at();
        let start = Start::new(self, &root, &command, &intent)?;
        let arrival = root.arrival(self, &command, &physical, intent)?;
        let refused = |r: connect_media::replace::target::Refusal| Error::new(r.code, r.message);
        let work = replacer
            .begin_target_start(slot, &arrival, start.gate())
            .map_err(refused)?;
        let answered = work.is_some();
        if let Some(work) = work {
            let remaining = work
                .until
                .min(expires)
                .saturating_sub(chrono::Utc::now().timestamp())
                .max(0) as u64;
            let deadline = root
                .deadline
                .min(Instant::now() + Duration::from_secs(remaining));
            let cancel = command.invocation_cancellation();
            let outcome = tokio::select! { biased;
                _ = root.cancel.cancelled() => Err(Error::forbidden()),
                _ = cancel.cancelled() => Err(Error::forbidden()),
                _ = physical.lifetime.cancelled() => Err(Error::forbidden()),
                _ = tokio::time::sleep_until(deadline) => Err(Error::new("expired", "Replacement start deadline elapsed")),
                result = start.activate(self, &physical, command, &work, deadline) => result,
            };
            let current =
                outcome.is_ok() && root.current().is_ok() && !physical.lifetime.is_cancelled();
            let settle = replacer
                .finish_target_start(work, current, current)
                .map_err(refused);
            let installed = outcome.and_then(|started| {
                settle?;
                root.started.set(started).map_err(|_| Error::forbidden())?;
                root.begin_audio(self, &physical)
            });
            if let Err(error) = installed {
                root.discard();
                let _ = replacer
                    .owner()
                    .turn(slot, |s| ((), s.prepare_refused(&original)));
                return Err(error);
            }
        } else if root.started.get().is_none() {
            return Err(Error::new("not-ready", "Target activation is pending"));
        }
        root.current()?;
        let view = replacer
            .view(slot, &original)
            .ok_or_else(Error::forbidden)?;
        if view.record_id != record
            || !replacer
                .native_plan(&record)
                .is_some_and(|p| Arc::ptr_eq(&p, &root))
        {
            return Err(Error::forbidden());
        }
        let status = replacer.status(slot, &original);
        Ok(Reply {
            record: replace_submit::live_record(&key.operation, &named, &view, &status),
            answered,
        })
    }
}
