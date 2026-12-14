//! Current inputs for native allocation under the originating command fence.
use super::*;
use connect_protocol::connection_control::{PrepareRequest, PreparedConnection};
use serde_json::Value;
mod session_offer;
mod delivery;
pub(super) use session_offer::Issuer;
pub(crate) enum PreparedSource {
    Ledger(String),
    Session(Box<session_offer::Plan>),
}

/// Backend facts only. Keep the exact originating PeerAuthorityGuard through
/// Core preparation/retention. This value cannot authorize future media reads.
#[derive(Clone)]
pub struct PeerConnectionProjection {
    pub session_lifetime: super::connection_media::SessionLifetime,
    pub session: PeerSessionProjection,
    pub connection: PreparedConnection,
    pub runtime_connection_id: String,
    pub device_id: String,
    pub endpoint_address: String,
    pub endpoint_transport: connect_protocol::provisioning::EndpointTransport,
    pub endpoint_capabilities: Vec<String>,
    pub accepted_capabilities: Value,
    pub presence_role: String,
    pub offer: Value,
    pub private_consultation: Option<String>,
    /// Exact target-owned signed isolation profile; not decoded readiness or a
    /// handoff execution grant. It may coexist with no other preparation kind.
    pub handoff_preparation: bool,
    /// A provisional primary floor cannot admit private input into a public
    /// Core scene before the audience attempt has possibly been submitted.
    pub publication_suspended: bool,
}

/// Facts read under the signed peer's original preparation grant. The
/// opaque fields prevent the command layer from supplying a different
/// principal, conversation address or set of recipients to the writer.
pub struct PreparedOffer {
    pub(crate) preparation: PreparedSource,
    pub(crate) view: PeerConnectionProjection,
    intent: connect_protocol::connection_control::OfferIntent,
    pub(crate) recipients: Vec<String>,
    installation: std::sync::Weak<InstallationOwnership>,
    keys: Option<(i64, i64)>,
    expires_at: i64,
}

/// Only a verified preparation can produce a live audience. This is an
/// immutable set of subjects to recheck, never a token permitting media.
pub struct OfferAudience {
    command: RuntimeConnectionCommand,
    control_origin: std::sync::Weak<crate::NativeMediaOrigin>,
    installation: std::sync::Weak<InstallationOwnership>,
    owner: String,
    operation: String,
    conversation: String,
    session: String,
    connection: String,
    participant: String,
    epoch: u64,
    keys: (i64, i64),
    recipients: Arc<[String]>,
    control_memberships: Option<Arc<[(String, u64)]>>,
    request_digest: [u8; 32],
    delivery: Option<delivery::Delivery>,
}

impl OfferAudience {
    pub(super) fn control(&self, operation: &str, digest: [u8; 32], command: RuntimeConnectionCommand, origin:&Arc<crate::NativeMediaOrigin>) -> Arc<Self> {
        // A child operation inherits its parent's exact read ceiling.
        // Only the parent may emit a public Connection event.
        Arc::new(Self {
            command,
            control_origin: Arc::downgrade(origin),
            installation: self.installation.clone(),
            owner: self.owner.clone(),
            operation: operation.to_owned(),
            connection: self.connection.clone(),
            conversation: self.conversation.clone(),
            session: self.session.clone(),
            participant: self.participant.clone(),
            epoch: self.epoch,
            keys: self.keys,
            recipients: self.recipients.clone(),
            control_memberships: matches!(command, RuntimeConnectionCommand::Subscribe(_) | RuntimeConnectionCommand::Unsubscribe(_))
                .then(|| self.delivery.as_ref().map(|d| d.memberships.clone())).flatten(),
            request_digest: digest,
            delivery: None,
        })
    }

    pub(super) fn matches_principal(&self, meta: &CredentialMetadata) -> bool {
        Some(self.keys) == meta.durable_keys
            && self.owner == meta.actor.identity_id
    }

    pub fn request_digest(&self) -> [u8; 32] {
        self.request_digest
    }
    pub fn control_memberships(&self) -> Option<&[(String,u64)]> {
        self.control_memberships.as_deref()
    }
    pub(super) fn control_origin(&self) -> Option<Arc<crate::NativeMediaOrigin>> {
        self.control_origin.upgrade()
    }
    pub(super) fn original_memberships(&self) -> Result<&[(String,u64)]> {
        self.delivery.as_ref().map(|d|d.memberships.as_ref()).ok_or_else(Error::forbidden)
    }

    pub(crate) fn installed(
        &self,
        owner: &Arc<InstallationOwnership>,
        offer: &RuntimeOffer,
    ) -> bool {
        self.installation.as_ptr() == Arc::as_ptr(owner)
            && self.command == offer.command
            && self.owner == offer.owner
            && self.operation == offer.operation
            && self.conversation == offer.conversation
            && self.session == offer.session
            && self.connection == offer.source
            && self.participant == offer.participant
            && self.epoch == offer.epoch
            && self.keys == offer.durable_keys
    }
    pub fn recipients(&self) -> &[String] {
        &self.recipients
    }
}

impl PreparedOffer {
    pub fn audience(&self) -> Result<Arc<OfferAudience>> {
        if self.view.handoff_preparation
            || self.view.private_consultation.is_some()
            || self.intent.offer.get("replacement_preparation").is_some()
            || self.recipients.is_empty()
            || self.recipients.len() > 256
            || !self.recipients.windows(2).all(|p| p[0] < p[1])
            || self
                .recipients
                .binary_search(&self.view.session.actor.identity_id)
                .is_err()
        {
            return Err(Error::forbidden());
        }
        let mut request_digest = [0; 32];
        hex::decode_to_slice(self.digest()?, &mut request_digest).map_err(|_| Error::storage())?;
        Ok(Arc::new(OfferAudience {
            command: RuntimeConnectionCommand::Offer,
            control_origin: std::sync::Weak::new(),
            installation: self.installation.clone(),
            owner: self.view.session.actor.identity_id.clone(),
            operation: self.intent.operation_id.clone(),
            conversation: self.intent.conversation_id.clone(),
            session: self.intent.session_id.clone(),
            connection: self.intent.connection_id.clone(),
            participant: self.view.connection.participant_id.clone(),
            epoch: self.view.connection.membership_epoch,
            keys: self.keys.ok_or_else(Error::forbidden)?,
            recipients: Arc::from(self.recipients.as_slice()),
            control_memberships: None,
            request_digest,
            delivery: delivery::Delivery::capture(self, request_digest)?,
        }))
    }

    pub fn view(&self) -> &PeerConnectionProjection {
        &self.view
    }
    pub fn intent(&self) -> &connect_protocol::connection_control::OfferIntent {
        &self.intent
    }
    pub fn recipients(&self) -> &[String] {
        &self.recipients
    }
    pub fn keys(&self) -> Option<(i64, i64)> {
        self.keys
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn digest(&self) -> Result<String> {
        let mut intent = self.intent.clone();
        intent.normalize()?;
        let (hash, _) = crate::transitions::digest(
            &serde_json::to_value(&intent).map_err(|_| Error::storage())?,
        )?;
        Ok(hash)
    }
}

impl Store {
    pub fn project_connection_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<PeerConnectionProjection> {
        Ok(self.project_offer_with_peer(credential, proof)?.view)
    }
    pub fn project_offer_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<PreparedOffer> {
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| self.prepared_connection_at(tx, credential, proof))
    }
    pub(crate) fn prepared_connection_at(
        &self,
        c: &Connection,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<PreparedOffer> {
        let PeerCommand::NativeConnectionOffer(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let binding = self.require_peer_binding(c, proof, credential)?;
        let actor = binding.actor;
        let preparation = PrepareRequest::new(intent.clone(), "projection-only".into());
        let saved = crate::operations::receipts::receipt(
            c,
            &actor.identity_id,
            &preparation.preparation_id,
        )?
        .ok_or_else(Error::forbidden)?;
        let connect_protocol::Operation::ConnectionPrepare { request } = &saved.operation else {
            return Err(Error::forbidden());
        };
        if request.intent != *intent {
            return Err(Error::forbidden());
        }
        self.require_peer_control(c, proof, credential, &saved.operation)?;
        crate::operations::receipts::check_receipt_authority(c, &actor, &saved, None)?;
        let record =
            crate::transitions::current_control_record(c, &actor, &preparation.preparation_id)?;
        if record.state != connect_protocol::transitions::OperationState::Completed {
            return Err(Error::forbidden());
        }
        let projection = current_projection(
            c,
            &actor,
            intent,
            &request.endpoint_id,
            &proof.key.device_id,
            self.runtime_epoch(),
            true,
        )?;
        self.require_peer_source(c, proof, credential)?;
        if proof.native_member()
            != Some((
                projection.connection.participant_id.as_str(),
                projection.connection.membership_epoch,
            ))
            || saved
                .resources
                .iter()
                .any(|id| !actor.permits_recipient(id))
        {
            return Err(Error::forbidden());
        }
        Ok(PreparedOffer {
            preparation: PreparedSource::Ledger(record.record_id),
            view: projection,
            intent: request.intent.clone(),
            recipients: saved.resources,
            installation: Arc::downgrade(&proof._owner),
            keys: binding.durable_keys,
            expires_at: proof.expires_at(),
        })
    }
}

pub(crate) fn current_projection(
    c: &Connection,
    actor: &crate::Actor,
    intent: &connect_protocol::connection_control::OfferIntent,
    endpoint_id: &str,
    device_id: &str,
    runtime_epoch: &str,
    initial: bool,
) -> Result<PeerConnectionProjection> {
    let member = crate::audience::member(c, &actor.identity_id, &intent.conversation_id, true)?;
    let crate::session_control::SessionProjection {
        session,
        conversation_k,
        conversation_revision,
        initiator_identity,
        ..
    } = crate::session_control::projection(c, &intent.conversation_id, &intent.session_id)?
        .open()?;
    if !matches!(session.state.as_str(), "accepted" | "ready" | "active") {
        return Err(Error::forbidden());
    }
    #[derive(Clone)]
    struct Row {
        runtime: String,
        offer: String,
        device: String,
        address: String,
        endpoint_caps: String,
        transport: String,
        accepted: String,
        role: String,
        state: String,
        generation: u64,
        revision: u64,
    }
    // The initial projection additionally requires an entirely unobserved slot.
    // Future packet reads use the same current facts, including later revisions,
    // while the sealed origin below fences the exact generation and ownership.
    let row: Option<Row> = crate::authority_facts::row(c, "SELECT o.runtime_connection_id,o.offer_json,e.device_id,e.address,e.capabilities_json,cap.capabilities_json,sp.role,n.state,n.generation,n.revision,e.transport FROM connections n JOIN connection_offers o ON o.connection_id=n.id JOIN endpoints e ON e.id=n.endpoint_id AND e.identity_id=n.identity_id JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.tenant_id=e.tenant_id AND d.revoked=0 JOIN session_participants sp ON sp.session_id=n.session_id AND sp.participant_id=n.participant_id AND sp.membership_epoch=n.membership_epoch JOIN session_presence_capabilities cap ON cap.session_id=sp.session_id AND cap.participant_id=sp.participant_id AND cap.membership_epoch=sp.membership_epoch WHERE n.id=?1 AND n.session_id=?2 AND n.participant_id=?3 AND n.membership_epoch=?4 AND n.identity_id=?5 AND n.endpoint_id=?6 AND n.state IN ('preparing','ready','active') AND (n.observed_runtime_id IS NULL OR n.observed_runtime_id=?10) AND (?9=0 OR (n.state='preparing' AND n.generation=1 AND n.revision=0 AND n.observed_runtime_id IS NULL AND n.readiness_json IS NULL)) AND sp.state='present' AND e.transport IN ('quic','webtransport','webrtc') AND e.verification_state='verified' AND e.device_id=?7 AND o.operation_id=?8",
        params![intent.connection_id,intent.session_id,member.participant_id,member.membership_epoch,actor.identity_id,endpoint_id,device_id,intent.operation_id,initial,runtime_epoch],
        |r| Ok(Row {runtime:r.get(0)?,offer:r.get(1)?,device:r.get(2)?,address:r.get(3)?,endpoint_caps:r.get(4)?,accepted:r.get(5)?,role:r.get(6)?,state:r.get(7)?,generation:r.get(8)?,revision:r.get(9)?,transport:r.get(10)?}),
    )?;
    let row = row.ok_or_else(Error::forbidden)?;
    let offer: Value = serde_json::from_str(&row.offer).map_err(|_| Error::storage())?;
    if offer != intent.offer || row.transport != intent.endpoint_transport()?.as_str() {
        return Err(Error::forbidden());
    }

    let handoff_preparation =
        crate::connection_control::handoff_preparation::current(c, actor, intent)?;
    let private =
        crate::connection_control::private_consultation::context(c, intent, Some(endpoint_id))?;
    let publication_suspended = crate::authority_facts::one(c, "SELECT /*completed replacements only*/ EXISTS(SELECT 1 FROM native_private_content_floors f JOIN native_consultation_attempts n ON n.operation_record_id=f.operation_record_id WHERE f.connection_id=?1 AND f.is_candidate=0 AND n.started=0)", params![&intent.connection_id], |r| r.get(0))?;
    let mut endpoint_capabilities: Vec<String> =
        serde_json::from_str(&row.endpoint_caps).map_err(|_| Error::storage())?;
    if private.is_some()
        || handoff_preparation
        || crate::connection_control::private_consultation::private_partner(
            c,
            &intent.connection_id,
        )?
        .is_some()
    {
        endpoint_capabilities.retain(|v| v == "audio");
    }
    Ok(PeerConnectionProjection {
        session_lifetime: Default::default(),
        private_consultation: private.map(|p| p.record),
        handoff_preparation,
        publication_suspended,
        connection: PreparedConnection {
            connection_id: intent.connection_id.clone(),
            conversation_id: intent.conversation_id.clone(),
            session_id: intent.session_id.clone(),
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
            endpoint_id: endpoint_id.into(),
            generation: row.generation,
            revision: row.revision,
            state: row.state,
        },
        session: PeerSessionProjection {
            conversation_k,
            initiator_identity,
            session,
            actor: member,
            conversation_revision,
            present: true,
        },
        runtime_connection_id: row.runtime,
        device_id: row.device,
        endpoint_address: row.address,
        endpoint_transport: match row.transport.as_str() {
            "quic" => connect_protocol::provisioning::EndpointTransport::Quic,
            "webtransport" => connect_protocol::provisioning::EndpointTransport::Webtransport,
            "webrtc" => connect_protocol::provisioning::EndpointTransport::Webrtc,
            _ => return Err(Error::forbidden()),
        },
        endpoint_capabilities,
        accepted_capabilities: serde_json::from_str(&row.accepted).map_err(|_| Error::storage())?,
        presence_role: row.role,
        offer,
    })
}
