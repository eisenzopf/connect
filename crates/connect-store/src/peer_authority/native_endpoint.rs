//! Resolve this authenticated Device's already verified native endpoint.
use super::*;
use connect_protocol::connection_control::PrepareRequest;
impl Store {
    /// No address or endpoint ID comes from the offer payload. Selection does
    /// not prove media readiness and never provisions or upgrades under a reader.
    pub fn select_native_endpoint_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        transport: connect_protocol::provisioning::EndpointTransport,
    ) -> Result<String> {
        let PeerCommand::NativeConnectionOffer(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if transport != intent.endpoint_transport()? {
            return Err(Error::forbidden());
        }
        // First use may initialize from the installation snapshot. Do this
        // before taking the non-reentrant Store connection.
        let directory = self.endpoint_directory()?;
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        let preparation = PrepareRequest::new(intent.clone(), "selection-only".into());
        if let Some(saved) = crate::operations::receipts::receipt(
            &c,
            &actor.identity_id,
            &preparation.preparation_id,
        )? {
            crate::operations::receipts::check_receipt_authority(&c, &actor, &saved, None)?;
            let connect_protocol::Operation::ConnectionPrepare { request } = &saved.operation
            else {
                return Err(Error::forbidden());
            };
            if request.intent != *intent {
                return Err(Error::new("conflict", "Connection offer intent conflicts"));
            }
            self.require_peer_control(&c, proof, credential, &saved.operation)?;
            let matches = directory.verified(&request.endpoint_id).is_some_and(|ep| {
                ep.transport == transport
                    && ep.identity == actor.identity_id
                    && ep.device == proof.key.device_id
                    && ep.tenant == proof.metadata.tenant_id
                    && !ep.withdrawn()
            });
            if !matches {
                return Err(Error::forbidden());
            }
            return Ok(request.endpoint_id.clone());
        }
        let resources = crate::connection_control::intent_resources(&c, &actor, intent)?;
        if resources.iter().any(|id| !actor.permits_recipient(id)) {
            return Err(Error::forbidden());
        }
        let entry = directory.native(
            &proof.metadata.tenant_id,
            &actor.identity_id,
            &proof.key.device_id,
            &transport,
        )?;
        self.require_peer_source(&c, proof, credential)?;
        if entry.withdrawn() {
            return Err(Error::forbidden());
        }
        Ok(entry.id.clone())
    }
}
