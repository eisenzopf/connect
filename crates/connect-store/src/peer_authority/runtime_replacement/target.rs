//! A signed target may act only for the live operation and its bound Device.
//! Physical peer, tracks and decoder evidence remain media owner checks.
use super::*;
use connect_protocol::provisioning::EndpointTransport;

pub struct RuntimeTarget {
    /// The Session owner's reserved Core connection, distinct from the
    /// public connection ID authenticated in the signed offer.
    pub runtime_connection_id: String,
    pub endpoint: String,
    pub endpoint_revision: u64,
    pub device: String,
    pub route_owner: String,
    /// Only a pinned native route can obtain a signed lease. A projection
    /// alone cannot outlive revocation and re-grant of the same public names.
    pub generation: Option<Arc<crate::VerifiedEndpoint>>,
    pub transport: EndpointTransport,
    /// The original submitter's credential and maximum lease.
    pub controller: String,
    pub controller_witness: Option<RuntimeCredentialWitness>,
    pub expires_at: i64,
}

impl RuntimeTarget {
    pub(super) fn check(
        &self,
        store: &Store,
        c: &Connection,
        meta: &CredentialMetadata,
        req: &PeerAuthorityRequest,
        original: &RuntimeReplacement,
        sources: &mut credential_witness::Sources,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        let PeerCommand::NativeConnectionOffer(intent) = &req.command else {
            return Err(Error::forbidden());
        };
        id(&self.runtime_connection_id)?;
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
            || req.device.id != self.device
        {
            return Err(Error::forbidden());
        }
        meta.actor.require("connection.offer")?;
        let membership = original
            .original(store, c, meta)?
            .ok_or_else(Error::forbidden)?;
        let controller = crate::peer_credentials::credential_metadata(c, &self.controller)?;
        controller.actor.require("connection.replace")?;
        let until =
            sources.include_controller(store, &controller, self.controller_witness.as_ref())?;
        original.original(store, c, &controller)?;
        if !membership.current() {
            return Err(Error::forbidden());
        }
        // Populated at runtime startup and suspended before each affected
        // writer commits. The outer admission repeats this under the fences.
        let current = store
            .endpoint_directory()?
            .verified(&self.endpoint)
            .ok_or_else(Error::forbidden)?;
        if self
            .generation
            .as_ref()
            .is_none_or(|bound| !Arc::ptr_eq(bound, &current))
            || !meta.actor.permits_recipient(&current.route_owner)
            || !controller.actor.permits_recipient(&current.route_owner)
            || current.tenant != original.tenant
            || current.identity != original.owner
            || current.revision != self.endpoint_revision
            || current.device != self.device
            || current.transport != self.transport
            || current.route_owner != self.route_owner
        {
            return Err(Error::forbidden());
        }
        let mut scopes = original.scopes(false)?;
        scopes.push(AuthorityScope::identity(
            &current.route_owner,
            AuthorityMode::Read,
        )?);
        if original.candidate.is_none() {
            scopes.push(AuthorityScope::connection(&candidate, AuthorityMode::Read)?);
        }
        Ok((scopes, self.expires_at.min(until), Some(membership)))
    }
}
