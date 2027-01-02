//! A signed target may act only for the live operation and its bound Device.
//! Physical peer, tracks and decoder evidence remain media owner checks.
use super::*;
use connect_protocol::provisioning::EndpointTransport;

pub struct RuntimeTarget {
    /// Pinned by the owner of the published SIP line, never reconstructed
    /// from the retired device or from the move's public identifiers.
    pub source_phone: Option<Arc<crate::InstalledTelephoneOrigin>>,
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

impl Store {
    /// The moved connection carries its earlier devices, so a second move
    /// still finds the handoff that seated this person.
    fn observes_after_handoff(&self, original: &RuntimeReplacement) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        let (session, person) = (&original.session, &original.participant);
        if !owner
            .memberships
            .observes(session, person, original.epoch)?
        {
            return Ok(false);
        }
        let origin = owner.session_offers.lookup(session, &original.source)?;
        let line = origin.as_ref().map_or_else(
            || std::slice::from_ref(&original.source).into(),
            |origin| origin.device_line(),
        );
        crate::runtime_membership::topology::attempts::occupancy::left_observing(
            &owner, session, &line, person,
        )
    }
}

impl RuntimeTarget {
    pub(super) fn scopes(&self, original: &RuntimeReplacement) -> Result<Vec<AuthorityScope>> {
        let mut scopes = original.scopes(false)?;
        if let Some(account) =
            crate::endpoint_directory::route_account(&self.transport, &self.route_owner)
        {
            scopes.push(AuthorityScope::identity(account, AuthorityMode::Read)?);
        }
        if let Some(phone) = &self.source_phone {
            scopes.push(AuthorityScope::identity(
                &phone.move_endpoint().route_owner,
                AuthorityMode::Read,
            )?);
        }
        if original.candidate.is_none() {
            scopes.push(AuthorityScope::connection(
                &format!("replacement_{}", original.record),
                AuthorityMode::Read,
            )?);
        }
        Ok(scopes)
    }

    pub(super) fn check(
        &self,
        store: &Store,
        standalone: Option<&Connection>,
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
        // The moved call is audible on this device. Owning the route or
        // replacing a listener never lends that permission.
        meta.actor.require("stream.subscribe")?;
        let membership = original
            .original(store, meta)?
            .ok_or_else(Error::forbidden)?;
        // A completed handoff left its outgoing person listening under this
        // permission. Their next device must hold it too. A person who is an
        // observer for any other reason needs nothing more to listen.
        if store.observes_after_handoff(original)? {
            meta.actor.require("session.observation")?;
        }
        if self.source_phone.is_some() && standalone.is_some() {
            return Err(Error::forbidden());
        }
        let controller = match standalone {
            Some(c) => crate::peer_credentials::credential_metadata(c, &self.controller)?,
            None => {
                let owner = store.require_runtime_owner()?;
                let installed = owner.session_writer.get().ok_or_else(Error::forbidden)?;
                let (metadata, credential) =
                    installed.direct.session_caller(store, &self.controller)?;
                if !credential.current_in(store) {
                    return Err(Error::forbidden());
                }
                metadata
            }
        };
        controller.actor.require("connection.replace")?;
        let mut until =
            sources.include_controller(store, &controller, self.controller_witness.as_ref())?;
        original.original(store, &controller)?;
        if let Some(phone) = &self.source_phone {
            let f = phone.facts();
            if !matches!(
                self.transport,
                EndpointTransport::Quic | EndpointTransport::Webtransport
            ) || original.candidate.is_some()
                || original.source != f.connection_id
                || original.session != f.session_id
                || original.conversation != f.conversation_id
                || original.participant != f.participant_id
                || original.epoch != f.membership_epoch
                || original.retained == f.connection_id
                || f.runtime_connection_id == self.runtime_connection_id
                || self.endpoint == phone.move_endpoint().id
            {
                return Err(Error::forbidden());
            }
            until = until.min(sources.installed_route(
                store,
                phone,
                &original.tenant,
                &original.owner,
                &original.retained_owner,
                &original.retained,
            )?);
        }
        if !membership.current() {
            return Err(Error::forbidden());
        }
        // Populated at runtime startup and suspended before each affected
        // writer commits. The mounted admission holds these readers already.
        let current = store
            .endpoint_directory()?
            .verified(&self.endpoint)
            .ok_or_else(Error::forbidden)?;
        if self
            .generation
            .as_ref()
            .is_none_or(|bound| !Arc::ptr_eq(bound, &current))
            || !current.permits_route(&meta.actor)
            || !current.permits_move(&controller.actor)
            || current.tenant != original.tenant
            || current.identity != original.owner
            || current.revision != self.endpoint_revision
            || current.device != self.device
            || current.transport != self.transport
            || current.route_owner != self.route_owner
        {
            return Err(Error::forbidden());
        }
        Ok((
            self.scopes(original)?,
            self.expires_at.min(until),
            Some(membership),
        ))
    }
}
