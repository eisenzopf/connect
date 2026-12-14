//! A signed target may act only for the live operation and its bound Device.
//! Physical peer, tracks and decoder evidence remain media owner checks.
use super::*;
use connect_protocol::{connection_control::OfferIntent, provisioning::EndpointTransport};

pub struct RuntimeTarget {
    pub endpoint: String,
    pub endpoint_revision: u64,
    pub device: String,
    pub transport: EndpointTransport,
    /// The original submitter's credential and maximum lease.
    pub controller: String,
    pub expires_at: i64,
}

impl RuntimeTarget {
    pub(super) fn check(
        &self,
        c: &Connection,
        meta: &CredentialMetadata,
        device: &PeerDeviceClaim,
        original: &RuntimeReplacement,
        intent: &OfferIntent,
    ) -> Result<(Vec<AuthorityScope>, i64)> {
        let marker = &intent.offer["replacement_preparation"];
        connect_protocol::replacement_readiness::validate_marker(marker)?;
        let candidate = original
            .candidate
            .clone()
            .unwrap_or_else(|| format!("replacement_{}", original.record));
        if marker["operation_record_id"] != original.record
            || (marker["profile"] == "connect-replacement-media-v1"
                && marker.get("readiness").is_some())
            || intent.offer.get("private_consultation").is_some()
            || intent.offer.get("handoff_preparation").is_some()
            || intent.conversation_id != original.conversation
            || intent.session_id != original.session
            || intent.connection_id != candidate
            || intent.operation_id != original.operation
            || intent.expected_revision != Some(0)
            || intent
                .by_participant
                .as_ref()
                .is_some_and(|p| p != &original.participant)
            || intent.endpoint_transport()? != self.transport
            || device.id != self.device
        {
            return Err(Error::forbidden());
        }
        meta.actor.require("connection.offer")?;
        original.original(c, meta)?;
        let controller = crate::peer_credentials::credential_metadata(c, &self.controller)?;
        controller.actor.require("connection.replace")?;
        original.original(c, &controller)?;
        let current: bool = crate::authority_facts::one(
            c,
            "SELECT EXISTS(SELECT 1 FROM endpoints WHERE id=?1 AND tenant_id=?2 AND identity_id=?3
             AND device_id=?4 AND transport=?5 AND revision=?6 AND verification_state='verified')",
            params![
                self.endpoint,
                original.tenant,
                original.owner,
                self.device,
                self.transport.as_str(),
                self.endpoint_revision
            ],
            |row| row.get(0),
        )?;
        if !current {
            return Err(Error::forbidden());
        }
        let mut scopes = original.scopes(false)?;
        if original.candidate.is_none() {
            scopes.push(AuthorityScope::connection(&candidate, AuthorityMode::Read)?);
        }
        Ok((scopes, self.expires_at.min(controller.actor.expires_at)))
    }
}
