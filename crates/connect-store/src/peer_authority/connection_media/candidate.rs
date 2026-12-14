//! Immutable provenance for a pending ordinary offer. Only the lane that
//! still owns the exact invocation can decide that negotiation has not won.
//! This proof alone cannot reserve a public name or start replacement media.
use super::*;
use crate::{NativeOfferLease, RuntimeController, VerifiedEndpoint};
use connect_protocol::provisioning::EndpointTransport;

pub struct RuntimeCandidate {
    pub(super) origin: Arc<NativeMediaOrigin>,
    pub(super) credentials: RuntimeCredentialWitness,
    pub(super) endpoint: Arc<VerifiedEndpoint>,
}

impl RuntimeCandidate {
    pub fn origin(&self) -> &Arc<NativeMediaOrigin> {
        &self.origin
    }
    pub fn endpoint(&self) -> &Arc<VerifiedEndpoint> {
        &self.endpoint
    }
    pub fn current(&self) -> bool {
        self.origin.session_offer_current()
            && self.credentials.current()
            && !self.endpoint.withdrawn()
    }

    pub(in crate::peer_authority) fn matches(
        &self,
        store: &Store,
        pair: &RuntimeController,
        public: &str,
    ) -> bool {
        let offered = &self.origin;
        let source = &pair.source;
        self.current()
            && self.credentials.current_in(store)
            && offered.connection_id() == public
            && offered.runtime_connection_id() != source.runtime_connection_id()
            && offered.runtime_connection_id() != pair.retained.runtime_connection_id()
            && offered.session_id() == source.session_id()
            && offered.conversation_id() == source.conversation_id()
            && offered.participant_id() == source.participant_id()
            && offered.membership_epoch() == source.membership_epoch()
            && Arc::ptr_eq(&self.endpoint, &pair.target)
    }
}

impl Store {
    /// Capture under the ordinary signed offer, before releasing the
    /// invocation's grant. Hold no reader while awaiting the device.
    pub fn runtime_candidate(
        &self,
        origin: &Arc<NativeMediaOrigin>,
        lease: &NativeOfferLease,
        proof: &PeerAuthorityGuard,
    ) -> Result<Arc<RuntimeCandidate>> {
        let NativeMediaAdmission::Offer(offer) = &origin.attempt else {
            return Err(Error::forbidden());
        };
        let PeerCommand::NativeConnectionOffer(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let owner = current_owner(self, origin)?;
        let actor = &proof.metadata.actor;
        let endpoint = self
            .endpoint_directory()?
            .verified(&origin.endpoint_id)
            .ok_or_else(Error::forbidden)?;
        actor.require("connection.offer")?;
        if !proof.current()
            || !Arc::ptr_eq(&owner, &proof._owner)
            || proof.replacement_record().is_some()
            || intent != &origin.intent
            || intent.offer.get("replacement_preparation").is_some()
            || intent.offer.get("private_consultation").is_some()
            || intent.offer.get("handoff_preparation").is_some()
            || offer != &lease.media_binding()
            || lease.operation_id() != intent.operation_id
            || origin.generation() != 1
            || origin.credential_epoch != 0
            || origin.binding.device != proof.request.device
            || origin.binding.key_id != proof.request.key_id
            || origin.binding.algorithm != proof.request.algorithm
            || origin.public_key != proof.key.public_key
            || origin.binding.credentials.last() != Some(&actor.credential_id)
            || proof.request.credentials.last() != Some(&actor.credential_id)
            || endpoint.device != proof.key.device_id
            || endpoint.identity != proof.key.identity_id
            || endpoint.identity != actor.identity_id
            || endpoint.tenant != proof.metadata.tenant_id
            || !matches!(
                endpoint.transport,
                EndpointTransport::Quic | EndpointTransport::Webtransport
            )
            || endpoint.transport != intent.endpoint_transport()?
        {
            return Err(Error::forbidden());
        }
        let mut sources = credential_witness::Sources::default();
        sources.signed(&proof.metadata, &proof.request);
        let until = proof
            .expires_at()
            .min(origin.expires_at)
            .min(lease.expires_at());
        let credentials = sources.pin(&owner, until)?.ok_or_else(Error::forbidden)?;
        let token = Arc::new(RuntimeCandidate {
            origin: origin.clone(),
            credentials,
            endpoint,
        });
        token
            .current()
            .then_some(token)
            .ok_or_else(Error::forbidden)
    }
}
