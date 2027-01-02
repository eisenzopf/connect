//! Read-only re-observation on the SAME installed WebRTC driver.
//! The receipt queue retains a Weak reference only. Losing the physical
//! peer, endpoint, deadline, membership, generation or credential closes
//! this path even though authorized operation.get remains independent.
use super::{Lifecycle, *};
use crate::{
    canonical_media::{owner_allocation::OriginalSigner, owner_move::NativeMove},
    canonical_native::Reply,
    session_runtime::replace_submit,
};
use connect_protocol::connection_control::OfferIntent;
use connect_store::{RuntimeCredentialWitness, RuntimeTarget, VerifiedEndpoint};
use sha2::{Digest, Sha256};
use std::sync::OnceLock;

type Fingerprint = [u8; 32];

#[derive(Default)]
pub(super) struct Markers {
    private: OnceLock<Fingerprint>,
    public: OnceLock<Fingerprint>,
    bridge: OnceLock<Fingerprint>,
}

impl Markers {
    fn original(&self, intent: &OfferIntent) -> Result<(&OnceLock<Fingerprint>, Fingerprint)> {
        let marker = &intent.offer["replacement_preparation"];
        let slot = match marker["profile"].as_str() {
            Some("connect-replacement-ready-v1") => &self.private,
            Some(connect_protocol::webrtc_public_video_phase::READY_PROFILE) => &self.public,
            Some(connect_protocol::webrtc_public_video_bridge::READY_PROFILE) => &self.bridge,
            _ => return Err(Error::forbidden()),
        };
        // Envelope ID and timestamp vary on a retransmission. Every field
        // of the normalized original scope, offer and marker is frozen.
        let canonical = serde_json::to_vec(intent).map_err(|_| Error::storage())?;
        Ok((slot, Sha256::digest(canonical).into()))
    }

    fn capture(&self, intent: &OfferIntent) -> Result<()> {
        let (slot, digest) = self.original(intent)?;
        if slot.get_or_init(|| digest) != &digest {
            return Err(Error::new(
                "conflict",
                "Original decoder observation changed",
            ));
        }
        Ok(())
    }
    fn matches(&self, intent: &OfferIntent) -> Result<()> {
        let (slot, digest) = self.original(intent)?;
        if slot.get() != Some(&digest) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

impl NativeMove {
    pub(in crate::canonical_media) fn remember_observation(
        &self,
        intent: &OfferIntent,
    ) -> Result<()> {
        if let Lifecycle::WebRtc(source) =
            &self.started.get().ok_or_else(Error::forbidden)?.lifecycle
        {
            source.markers.capture(intent)?;
        }
        Ok(())
    }

    pub(crate) fn decoder_receipt(&self) -> Option<Weak<ReadyReceipt>> {
        let Lifecycle::WebRtc(source) = &self.started.get()?.lifecycle else {
            return None;
        };
        source.receipt.get().map(Arc::downgrade)
    }
}

pub(crate) struct ReadyReceipt {
    physical: crate::back_reference::BackRef<Physical>,
    installed: crate::back_reference::BackRef<Connection>,
    endpoint: Arc<VerifiedEndpoint>,
    credentials: RuntimeCredentialWitness,
    controller: RuntimeCredentialWitness,
    operator: String,
    signer: OriginalSigner,
    markers: Arc<Markers>,
    deadline: Instant,
}

impl ReadyReceipt {
    pub(super) fn installed(
        root: &NativeMove,
        entry: &Arc<Connection>,
        markers: Arc<Markers>,
    ) -> Option<Self> {
        let allocation = root.allocated.get()?;
        if !root.prepared.get()?.is_committed() || allocation.webrtc.is_none() {
            return None;
        }
        Some(Self {
            physical: allocation.physical.clone(),
            installed: Arc::downgrade(entry).into(),
            endpoint: root.endpoint.clone(),
            credentials: allocation.credentials.clone(),
            controller: root.controller.clone(),
            operator: root.credential.credential_id().to_owned(),
            signer: allocation.signer.clone(),
            markers,
            deadline: root.deadline,
        })
    }

    /// The move itself published a newer generation of the Session, so the
    /// one it was allocated under is over. Each repeat is admitted against
    /// the current membership, and the live attachment must be of its epoch.
    fn current(&self, intent: &OfferIntent) -> Result<Arc<Connection>> {
        if Instant::now() >= self.deadline
            || !self.credentials.current()
            || !self.controller.current()
            || self.endpoint.withdrawn()
            || self
                .physical
                .upgrade()
                .is_none_or(|p| p.lifetime.is_cancelled())
        {
            return Err(Error::forbidden());
        }
        let entry = self.installed.upgrade().ok_or_else(Error::forbidden)?;
        if entry.origin.runtime_successor_current() != Some(true)
            || entry.physical_retirement.peer_ended()
            || entry.origin.connection_id() != intent.connection_id
            || intent.offer["replacement_preparation"]["operation_record_id"]
                != entry.origin.offer_record_id()
        {
            return Err(Error::forbidden());
        }
        self.markers.matches(intent)?;
        Ok(entry)
    }

    /// Reuse the normal endpoint, actor and membership checks. This
    /// lookup cannot recover a live target or start resources.
    pub(crate) fn resources(&self, intent: &OfferIntent) -> Result<RuntimeTarget> {
        let entry = self.current(intent)?;
        Ok(RuntimeTarget {
            source_phone: None,
            runtime_connection_id: entry.origin.runtime_connection_id().into(),
            endpoint: self.endpoint.id.clone(),
            endpoint_revision: self.endpoint.revision,
            device: self.endpoint.device.clone(),
            route_owner: self.endpoint.route_owner.clone(),
            generation: Some(self.endpoint.clone()),
            transport: self.endpoint.transport.clone(),
            controller: self.operator.clone(),
            controller_witness: Some(self.controller.clone()),
            expires_at: self.controller.deadline(),
        })
    }
}

impl Runtime {
    pub(in crate::canonical_media) fn replayed_decoder_receipt(
        &self,
        intent: &OfferIntent,
        command: &AuthorizedEnvelope,
        physical: &Arc<Physical>,
    ) -> Result<Option<Reply>> {
        let record = intent.offer["replacement_preparation"]["operation_record_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?;
        let Some((receipt, saved)) = self
            .replacer
            .get()
            .and_then(|r| r.completed_decoder(record))
        else {
            return Ok(None);
        };
        let authority = command
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        physical.validate(command, authority)?;
        if !receipt.physical.is(physical)
            || !receipt.signer.matches(authority)
            || command.invocation_cancellation().is_cancelled()
            || authority.peer_guard().and_then(|g| g.replacement_record()) != Some(record)
        {
            return Err(Error::forbidden());
        }
        let entry = receipt.current(intent)?;
        let id = ConnectionId::from_string(entry.origin.runtime_connection_id());
        let (slot, generation) = entry.session_attachment().ok_or_else(Error::forbidden)?;
        let attachment = connect_session_runtime::ConnectionId::new(id.as_str())
            .map_err(|_| Error::forbidden())?;
        let owner = self.session_owner.get().ok_or_else(Error::forbidden)?;
        let live = owner
            .read(slot, |s| {
                s.attachment(&attachment).is_some_and(|a| {
                    a.generation == generation
                        && matches!(a.state, connect_session_runtime::AttachmentState::Active)
                        && a.participant.as_str() == entry.origin.participant_id()
                        && s.permit_of(&a.participant)
                            .is_some_and(|p| p.epoch == entry.origin.membership_epoch())
                })
            })
            .ok()
            == Some(true);
        if !live
            || !self.native_connection_live(&id)
            || !self.media.entry(&id).is_ok_and(|c| Arc::ptr_eq(&c, &entry))
            || !self.endpoints.current(&receipt.endpoint)
            || !receipt.signer.matches(authority)
        {
            return Err(Error::forbidden());
        }
        Ok(Some(Reply {
            record: replace_submit::stored_record(&intent.operation_id, &saved),
            answered: false,
        }))
    }
}
