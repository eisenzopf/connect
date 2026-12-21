//! Fresh current control for the original RTC offer after its SDP handler exits.
use super::*;

/// Keeps the original Write interval private until both the lease and the
/// packet view have been observed. Busy readers can resume only this attempt.
pub struct PendingOfferActivation {
    proof: Arc<PeerAuthorityGuard>,
    origin: Arc<NativeMediaOrigin>,
    attempt: Arc<crate::NativeOfferLease>,
}

impl PendingOfferActivation {
    pub fn observe(&self, store: &Store) -> Result<(Arc<PeerAuthorityGuard>, NativeMediaRead)> {
        let credential = self
            .origin
            .binding
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        let read =
            store.observe_original_offer(credential, &self.origin, &self.attempt, &self.proof)?;
        Ok((self.proof.clone(), read))
    }
}

impl Store {
    /// Acquire once before any fallible post-admission observation. Keep the
    /// same interval across a captured release, bounded by the original expiry.
    pub fn begin_offer_activation(
        &self,
        credential: &str,
        origin: Arc<NativeMediaOrigin>,
        attempt: Arc<crate::NativeOfferLease>,
        wait: &AuthorityWait,
    ) -> Result<PendingOfferActivation> {
        let proof = self.acquire_original_offer(credential, &origin, &attempt, wait, true)?;
        Ok(PendingOfferActivation {
            proof: Arc::new(proof),
            origin,
            attempt,
        })
    }

    /// Fresh bounded control for the exact original WebRTC offer after its SDP
    /// handler has released all readers. This creates neither an attempt nor
    /// an effect. The Store-issued origin is attribution, never a saved grant.
    pub fn resume_webrtc_offer_authority(
        &self,
        credential: &str,
        origin: &NativeMediaOrigin,
        attempt: &crate::NativeOfferLease,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        self.resume_original_offer_authority(credential, origin, attempt, wait, false)
    }
    /// One fresh current mutation interval after quarantined transport/codec
    /// preparation. Callers release every earlier reader before this boundary
    /// and retain this exact writer through Core activation and Store completion.
    pub fn resume_native_offer_activation_authority(
        &self,
        credential: &str,
        origin: &NativeMediaOrigin,
        attempt: &crate::NativeOfferLease,
        wait: &AuthorityWait,
    ) -> Result<PeerAuthorityGuard> {
        self.resume_original_offer_authority(credential, origin, attempt, wait, true)
    }
    fn resume_original_offer_authority(
        &self,
        credential: &str,
        origin: &NativeMediaOrigin,
        attempt: &crate::NativeOfferLease,
        wait: &AuthorityWait,
        mutation: bool,
    ) -> Result<PeerAuthorityGuard> {
        let proof = self.acquire_original_offer(credential, origin, attempt, wait, mutation)?;
        self.observe_original_offer(credential, origin, attempt, &proof)?;
        Ok(proof)
    }
    fn acquire_original_offer(
        &self,
        credential: &str,
        origin: &NativeMediaOrigin,
        attempt: &crate::NativeOfferLease,
        wait: &AuthorityWait,
        mutation: bool,
    ) -> Result<PeerAuthorityGuard> {
        current_owner(self, origin)?;
        let transport = origin.intent.endpoint_transport()?;
        if !matches!(&origin.attempt, NativeMediaAdmission::Offer(_))
            || (!mutation && transport != connect_protocol::provisioning::EndpointTransport::Webrtc)
            || !matches!(
                transport,
                connect_protocol::provisioning::EndpointTransport::Quic
                    | connect_protocol::provisioning::EndpointTransport::Webtransport
                    | connect_protocol::provisioning::EndpointTransport::Webrtc
            )
            || origin.binding.credentials.last().map(String::as_str) != Some(credential)
            || origin.offer_record_id() != attempt.record_id()
            || origin.connection_id() != attempt.connection_id()
            || origin.runtime_connection_id() != attempt.runtime_connection_id()
            || origin.generation() != attempt.generation()
            || origin.intent.operation_id != attempt.operation_id()
            || crate::now()
                >= origin
                    .expires_at
                    .min(attempt.expires_at())
                    .min(attempt.source_expires_at())
        {
            return Err(Error::forbidden());
        }
        let expires_at = origin
            .expires_at
            .min(attempt.expires_at())
            .min(attempt.source_expires_at());
        let remaining = chrono::DateTime::from_timestamp(expires_at, 0)
            .and_then(|expiry| (expiry - chrono::Utc::now()).to_std().ok())
            .ok_or_else(Error::forbidden)?;
        let wait = wait.bounded(remaining);
        let mut request = origin.binding.clone();
        request.command = PeerCommand::NativeConnectionOffer(origin.intent.clone());
        let mode = if mutation {
            PeerAdmissionMode::NativeOfferActivation
        } else {
            PeerAdmissionMode::Read
        };
        let mut proof = self.admit_peer_authority_scoped(&request, &wait, mode)?;
        proof.limit_expiry(expires_at)?;
        Ok(proof)
    }

    fn observe_original_offer(
        &self,
        credential: &str,
        origin: &NativeMediaOrigin,
        attempt: &crate::NativeOfferLease,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeMediaRead> {
        current_owner(self, origin)?;
        if proof.key.public_key != origin.public_key
            || proof.native_member.as_ref()
                != Some(&(origin.participant_id.clone(), origin.membership_epoch))
            || !proof.current()
        {
            return Err(Error::forbidden());
        }
        let transport = origin.intent.endpoint_transport()?;
        self.validate_native_offer_attempt(credential, attempt, proof)?;
        // This derives the current original endpoint/acceptance/membership/key
        // under this SAME newly acquired proof, without reader reentry.
        let read = self.native_media_read_with_peer(origin, None, proof)?;
        let view = read.target();
        if !read.current()
            || view.endpoint_transport != transport
            || view.connection.endpoint_id != origin.endpoint_id
            || view.connection.participant_id != origin.participant_id
            || view.connection.membership_epoch != origin.membership_epoch
            || view.connection.generation != origin.generation
            || view.runtime_connection_id != origin.runtime_connection_id
        {
            return Err(Error::forbidden());
        }
        current_owner(self, origin)?;
        if !proof.current() || !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
}
