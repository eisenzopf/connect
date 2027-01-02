//! The signed target consumes its original Core reservation exactly once.
//! A replay must still own the same transport, device and signing identity.
use super::owner_move::NativeMove;
use super::*;
use crate::canonical_native::Reply;
use crate::canonical_runtime::{Physical, Runtime};
use crate::session_runtime::replace::target::{TargetArrival, TargetEndpoints, TargetView};
use crate::session_runtime::replace_submit;
use connect_durable::movement_ledger::Step;
use connect_media::replace::{
    target::{self, Observed, PhysicalTransport},
    TargetEndpoint,
};
use connect_protocol::{
    connection_control::{OfferIntent, PreparedConnection},
    provisioning::EndpointTransport,
    Error, Result,
};
use connect_store::PeerSigningKey;
use rvoip_core::orchestrator::peer_native::{PeerNativeAuthority, PeerNativeAuthorityLease};

pub(super) struct Allocation {
    pub(super) physical: crate::back_reference::BackRef<Physical>,
    pub(super) peer: Weak<rvoip_core::peer_admission::PeerAdmission>,
    pub(super) session: connect_store::RuntimeSessionWitness,
    pub(super) credentials: connect_store::RuntimeCredentialWitness,
    pub(super) webrtc: Option<Arc<rvoip_webrtc::canonical::WebRtcPhysicalBinding>>,
    pub(super) video: Option<Arc<crate::canonical_webrtc::ReservedReplacementVideo>>,
    pub(super) intent: OfferIntent,
    pub(super) signer: OriginalSigner,
}

#[derive(Clone)]
pub(super) struct OriginalSigner {
    credential: String,
    key_id: String,
    key: PeerSigningKey,
}
impl OriginalSigner {
    pub(super) fn matches(&self, authority: &StoreInvocationAuthority) -> bool {
        let Some(proof) = authority.peer_guard() else {
            return false;
        };
        proof.current()
            && self.credential == authority.binding().credential_id()
            && self.key_id == proof.key_id()
            && self.key.identity_id == proof.key.identity_id
            && self.key.device_id == proof.key.device_id
            && self.key.algorithm == proof.key.algorithm
            && self.key.public_key == proof.key.public_key
            && self.key.not_before == proof.key.not_before
            && self.key.expires_at == proof.key.expires_at
    }
}

impl Allocation {
    pub(super) fn current(&self, physical: &Arc<Physical>, a: &AuthorizedEnvelope) -> Result<()> {
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        self.authorized(physical, a, authority)
    }

    pub(super) fn authorized(
        &self,
        physical: &Arc<Physical>,
        a: &AuthorizedEnvelope,
        authority: &StoreInvocationAuthority,
    ) -> Result<()> {
        physical.validate(a, authority)?;
        if !self.credentials.current()
            || !self.session.current()
            || !self.physical.is(physical)
            || physical.lifetime.is_cancelled()
            || !self.signer.matches(authority)
            || a.invocation_cancellation().is_cancelled()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

struct TargetLease(PeerNativeAuthority);

impl PeerNativeAuthorityLease for TargetLease {
    fn authority(&self) -> &PeerNativeAuthority {
        &self.0
    }
}

impl TargetEndpoints for NativeMove {
    fn endpoint(&self, endpoint_id: &str) -> Option<(String, TargetEndpoint)> {
        if self.endpoint.id != endpoint_id || self.current().is_err() {
            return None;
        }
        Some((self.endpoint.identity.clone(), self.target()))
    }
}

/// The allocation's own signer says something else than it allocated with.
pub(super) fn changed_offer() -> Error {
    Error::new(
        "conflict",
        "Replacement target offer differs from its allocation",
    )
}

impl NativeMove {
    pub(super) fn arrival(
        &self,
        runtime: &Runtime,
        a: &AuthorizedEnvelope,
        physical: &Arc<Physical>,
        intent: OfferIntent,
    ) -> Result<TargetArrival> {
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        physical.validate(a, authority)?;
        let proof = authority.peer_guard().ok_or_else(Error::forbidden)?;
        let marker = intent.offer["replacement_preparation"]["operation_record_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?;
        if proof.replacement_record() != Some(marker)
            || self.endpoint.device != proof.key.device_id
            || !runtime
                .replacer
                .get()
                .and_then(|r| r.native_plan(marker))
                .is_some_and(|p| std::ptr::eq(self, Arc::as_ptr(&p)))
        {
            return Err(Error::forbidden());
        }
        // Compared last, so that only the signer of this allocation learns
        // that its words changed. Everybody else is refused like a stranger.
        if let Some(allocation) = self.allocated.get() {
            if !super::owner_video::same_offer(&allocation.intent, &intent) {
                return Err(if allocation.signer.matches(authority) {
                    changed_offer()
                } else {
                    Error::forbidden()
                });
            }
        }
        Ok(TargetArrival {
            original: self.original.clone(),
            intent,
            principal: a.principal().subject.clone(),
            device: proof.key.device_id.clone(),
            physical: target::Physical {
                id: physical.binding_id,
                transport: match physical.binding.transport() {
                    Transport::Quic => PhysicalTransport::Quic,
                    Transport::WebSocket => PhysicalTransport::WebSocket,
                    Transport::WebTransport => PhysicalTransport::WebTransport,
                    _ => return Err(Error::forbidden()),
                },
                native_media: physical.binding.media().is_some(),
            },
            physical_valid: true,
            webrtc: (self.endpoint.transport == EndpointTransport::Webrtc)
                .then_some(physical.binding_id),
            webrtc_host: runtime.webrtc.get().is_some(),
            now: chrono::Utc::now().timestamp(),
        })
    }

    pub(super) fn view(&self, runtime: &Runtime, intent: &OfferIntent) -> Result<TargetView> {
        let source = self.source.original_view.as_ref();
        let session = &source.session;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let candidate = connect_session_runtime::ConnectionId::new(self.candidate.as_str())
            .map_err(|_| Error::forbidden())?;
        let binding = self
            .prepared
            .get()
            .ok_or_else(Error::forbidden)?
            .prepared_binding();
        let generation = binding.binding().generation();
        if source.connection.generation.checked_add(1) != Some(generation) {
            return Err(Error::forbidden());
        }
        owner
            .read(self.slot, |s| {
                if !matches!(
                    s.phase(&self.original),
                    Some(connect_session_runtime::MovePhase::Preparing)
                ) {
                    return None;
                }
                let a = s.attachment(&candidate)?;
                let permit = s.permit_of(&a.participant)?;
                (a.participant.as_str() == session.actor.participant_id
                    && permit.epoch == session.actor.membership_epoch)
                    .then_some(())
            })
            .ok()
            .flatten()
            .ok_or_else(Error::forbidden)?;
        if session.session.id != intent.session_id
            || session.session.conversation_id != intent.conversation_id
            || session.actor.identity_id != self.endpoint.identity
            || !session.present
        {
            return Err(Error::forbidden());
        }
        Ok(TargetView {
            session: session.session.clone(),
            conversation_revision: session.conversation_revision,
            connection: PreparedConnection {
                conversation_id: session.session.conversation_id.clone(),
                session_id: session.session.id.clone(),
                connection_id: intent.connection_id.clone(),
                participant_id: session.actor.participant_id.clone(),
                membership_epoch: session.actor.membership_epoch,
                endpoint_id: self.endpoint.id.clone(),
                generation,
                revision: 1,
                state: "preparing".into(),
            },
            accepted_capabilities: source.accepted_capabilities.clone(),
            kind: session.actor.kind.clone(),
        })
    }

    fn allocate(
        &self,
        a: &AuthorizedEnvelope,
        physical: &Arc<Physical>,
        intent: &OfferIntent,
        video: Option<Arc<crate::canonical_webrtc::ReservedReplacementVideo>>,
    ) -> Result<Observed> {
        let runtime = self.current()?;
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        physical.validate(a, authority)?;
        let proof = authority.peer_guard().ok_or_else(Error::forbidden)?;
        let peer = a.peer_admission().ok_or_else(Error::forbidden)?.clone();
        let handle = self.prepared.get().ok_or_else(Error::forbidden)?;
        if self.allocated.get().is_some()
            || handle.cancellation().is_cancelled()
            || physical.lifetime.is_cancelled()
            || a.invocation_cancellation().is_cancelled()
            || proof.replacement_record() != Some(handle.intent().operation_id.as_str())
        {
            return Err(Error::forbidden());
        }
        let session_proof = proof
            .runtime_session_witness()
            .ok_or_else(Error::forbidden)?;
        let credentials = runtime.media.store.runtime_target_witness(proof)?;
        let session = &self.source.original_view.session;
        let actor = current_member(a.principal(), session)?;
        let identity = IdentityBinding::from_authenticated(
            a.principal(),
            IdentityId::from_string(self.endpoint.identity.clone()),
            chrono::Utc::now(),
        )
        .map_err(|_| Error::forbidden())?;
        let mut endpoint = EndpointBinding::provision(
            identity.clone(),
            handle.intent().endpoint.clone(),
            handle.intent().device.clone(),
            crate::canonical_runtime::core_transport(&self.endpoint.transport)?,
            self.endpoint.address.clone(),
        )
        .map_err(|_| Error::forbidden())?;
        endpoint
            .verify(&identity, "connect-store".into(), chrono::Utc::now())
            .map_err(|_| Error::forbidden())?;
        let lease = TargetLease(PeerNativeAuthority {
            actor,
            endpoint,
            may_prepare: true,
        });
        // allocate_with invokes this callback only for a newly claimed
        // lease, after releasing the Session and target maps.
        let checkpoint = if self.native_setup() {
            let record = handle.intent().operation_id.as_str();
            let replacer = runtime.replacer.get().ok_or_else(Error::forbidden)?;
            let generation = self.setup_generation()?;
            let setup = self.setup_request(
                Step::Allocate,
                record,
                generation,
                Some((physical.binding_id, intent)),
            )?;
            let ticket = replacer.reserve_native_setup(self, record, setup)?;
            self.check_setup_generation(generation)?;
            physical.validate(a, authority)?;
            if !proof.current()
                || !session_proof.current()
                || !credentials.current()
                || physical.lifetime.is_cancelled()
                || a.invocation_cancellation().is_cancelled()
                || handle.cancellation().is_cancelled()
            {
                return Err(Error::forbidden());
            }
            Some((replacer, generation, ticket))
        } else {
            None
        };
        runtime.attach(session, a.principal(), peer.clone(), authority.retained())?;
        let webrtc = if self.endpoint.transport == EndpointTransport::Webrtc {
            let host = runtime.webrtc.get().ok_or_else(Error::forbidden)?;
            let lifetime = physical.lifetime.child_token();
            Some(match &video {
                Some(original) => {
                    host.reserve_replacement_public_video(&peer, lifetime, original)?
                }
                None => host.reserve_physical(&peer, lifetime)?,
            })
        } else {
            None
        };
        if !proof.current() || a.invocation_cancellation().is_cancelled() {
            return Err(Error::forbidden());
        }
        self.current()?;
        if let Some(binding) = &webrtc {
            runtime
                .core
                .prepare_peer_webrtc_device_replacement(
                    handle,
                    peer,
                    a.principal(),
                    &lease,
                    binding.clone(),
                )
                .map_err(|_| Error::forbidden())?
                .retain(a.principal(), &lease)
                .map_err(|_| Error::forbidden())?;
        } else {
            runtime
                .core
                .prepare_peer_native_device_replacement(
                    handle,
                    peer,
                    a.principal(),
                    &lease,
                    physical.binding.clone(),
                )
                .map_err(|_| Error::forbidden())?
                .retain(a.principal(), &lease)
                .map_err(|_| Error::forbidden())?;
        }
        // Capture removal while the original reserved route is still
        // selected, before any durable confirmation or asynchronous wake.
        let removed = if webrtc.is_some() {
            None
        } else {
            Some(
                runtime
                    .native_adapter(physical.binding.transport())?
                    .route_removal(&self.candidate)
                    .ok_or_else(Error::forbidden)?,
            )
        };
        let saved = Allocation {
            session: session_proof,
            credentials,
            physical: Arc::downgrade(physical).into(),
            peer: Arc::downgrade(a.peer_admission().ok_or_else(Error::forbidden)?),
            webrtc,
            video,
            intent: intent.clone(),
            signer: OriginalSigner {
                credential: authority.binding().credential_id().to_owned(),
                key_id: proof.key_id().to_owned(),
                key: proof.key.clone(),
            },
        };
        self.current()?;
        saved.current(physical, a)?;
        let observed = Observed {
            replacement_live: runtime.native_connection_live(&self.candidate),
            same_credential: runtime
                .core
                .connection_principal(&self.candidate)
                .is_ok_and(|p| {
                    rvoip_core::staged_streams::reliable_data::same_credential(&p, a.principal())
                }),
        };
        if observed.replacement_live && observed.same_credential {
            if let Some((replacer, generation, ticket)) = checkpoint {
                replacer.record_native_setup(ticket)?;
                self.check_setup_generation(generation)?;
                saved.current(physical, a)?;
            }
            let grant = saved.credentials.clone();
            self.allocated.set(saved).map_err(|_| Error::forbidden())?;
            self.watch
                .allocated(grant, physical.lifetime.clone(), removed);
        }
        Ok(observed)
    }
}

impl Runtime {
    pub(crate) fn allocate_session_target(
        self: &Arc<Self>,
        a: &AuthorizedEnvelope,
        physical: &Arc<Physical>,
    ) -> Result<Reply> {
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        physical.validate(a, authority)?;
        let proof = authority.peer_guard().ok_or_else(Error::forbidden)?;
        let intent = crate::canonical_native::intent(a.envelope())?;
        // Before the record is looked up or anything is reserved for it.
        connect_protocol::replacement_readiness::validate_target_streams(&intent.offer)?;
        let record = intent.offer["replacement_preparation"]["operation_record_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?;
        if proof.replacement_record() != Some(record)
            || physical.lifetime.is_cancelled()
            || a.invocation_cancellation().is_cancelled()
        {
            return Err(Error::forbidden());
        }
        let replacer = self.replacer.get().ok_or_else(Error::forbidden)?;
        let (key, original, slot, named) =
            replacer.find_record(record).ok_or_else(Error::forbidden)?;
        let plan = replacer.native_plan(record).ok_or_else(Error::forbidden)?;
        if !Arc::ptr_eq(&plan.current()?, self)
            || original != plan.original
            || plan.slot != slot
            || key.operation != intent.operation_id
            || key.owner != a.principal().subject
            || plan.endpoint.device != proof.key.device_id
        {
            return Err(Error::forbidden());
        }
        if let Some(saved) = plan.allocated.get() {
            saved.current(physical, a)?;
            if saved.intent != intent || !self.native_connection_live(&plan.candidate) {
                return Err(Error::forbidden());
            }
        }
        let video = plan.negotiation(record, &intent.offer)?;
        let view = plan.view(self, &intent)?;
        let arrival = plan.arrival(self, a, physical, intent)?;
        let mut attempted = false;
        let result = replacer.allocate_with(slot, &arrival, plan.as_ref(), &view, |id, device| {
            attempted = true;
            if original.as_str() != id || plan.endpoint.device != device {
                return None;
            }
            plan.allocate(a, physical, &arrival.intent, video.clone())
                .ok()
        });
        if let Err(refusal) = result {
            if attempted {
                plan.discard();
                let _ = replacer
                    .owner()
                    .turn(slot, |s| ((), s.prepare_refused(&original)));
            }
            return Err(Error::new(refusal.code, refusal.message));
        }
        let saved = plan.allocated.get().ok_or_else(Error::forbidden)?;
        saved.current(physical, a)?;
        plan.current()?;
        let receipt = replacer
            .view(slot, &original)
            .ok_or_else(Error::forbidden)?;
        if saved.intent != arrival.intent
            || arrival.intent.offer["replacement_preparation"]["operation_record_id"]
                != receipt.record_id
            || !replacer
                .native_plan(&receipt.record_id)
                .is_some_and(|p| Arc::ptr_eq(&p, &plan))
        {
            return Err(Error::forbidden());
        }
        let status = replacer.status(slot, &original);
        Ok(Reply {
            record: replace_submit::live_record(&key.operation, &named, &receipt, &status),
            answered: false,
        })
    }
}
