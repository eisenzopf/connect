//! Reuse only the direct signer of this physical admission. It owns no
//! authority guard between commands. A new control takes its own fences
//! and rechecks the active Session before and after acquisition.
use super::*;
use crate::peer_authority::connection_projection::{DirectSignature, Issuer};

pub(super) struct Live {
    signature: DirectSignature,
    metadata: RuntimeCredentialWitness,
    pub(super) physical: Option<RuntimeCredentialWitness>,
    pub(super) media: Option<RuntimeCredentialWitness>,
}

impl Live {
    pub(super) fn capture(
        issuer: &Issuer,
        proof: &PeerAuthorityGuard,
        credentials: &RuntimeCredentialWitness,
    ) -> Result<Option<Box<Self>>> {
        let Some(signature) = &issuer.direct else {
            return Ok(None);
        };
        Self::pin(
            signature.clone(),
            &issuer.actor,
            &proof._owner,
            proof.expires_at(),
            credentials,
        )
        .map(Some)
    }

    pub(super) fn pin(
        signature: DirectSignature,
        actor: &Actor,
        owner: &Arc<InstallationOwnership>,
        expires: i64,
        credentials: &RuntimeCredentialWitness,
    ) -> Result<Box<Self>> {
        let mut sources = credential_witness::Sources::default();
        sources.exact_metadata(actor);
        let metadata = sources.pin(owner, expires)?.ok_or_else(Error::forbidden)?;
        let physical = credentials.native_physical(owner, actor)?;
        let media = physical
            .as_ref()
            .map(|listener| listener.native_media(owner, actor))
            .transpose()?;
        if !credentials.current() {
            return Err(Error::forbidden());
        }
        Ok(Box::new(Self {
            signature,
            metadata,
            physical,
            media,
        }))
    }

    fn current(&self, store: &Store) -> bool {
        let now = crate::now();
        self.signature.issued <= now
            && self.signature.not_before <= now
            && self.metadata.current_in(store)
    }
}

impl NativeMediaOrigin {
    fn direct_metadata(
        &self,
        store: &Store,
        request: &PeerAuthorityRequest,
    ) -> Result<Option<(&Live, CredentialMetadata)>> {
        let NativeMediaAdmission::Session(active) = &self.attempt else {
            return Ok(None);
        };
        let Some(live) = &active.signed else {
            return Ok(None);
        };
        if request.credentials != self.binding.credentials
            || request.key_id != self.binding.key_id
            || request.algorithm != self.binding.algorithm
            || request.device != self.binding.device
            || !self.credential_matches()
            || self.rtp_credential_projection.is_some()
            || active.phase.load(Ordering::Acquire) != READY
            || !active.current()
            || !live.current(store)
        {
            return Ok(None);
        }
        let meta = CredentialMetadata {
            actor: active.actor.clone(),
            issued_at: live.signature.issued,
            tenant_id: active.endpoint.tenant.clone(),
            installation_id: live.signature.installation.clone(),
            user_authorization: None,
            enrollment: None,
            durable_keys: Some(active.control_audience()?.keys),
        };
        Ok(Some((live, meta)))
    }

    fn active_peer_key(&self, live: &Live, metadata: &CredentialMetadata) -> PeerSigningKey {
        PeerSigningKey {
            identity_id: metadata.actor.identity_id.clone(),
            device_id: self.binding.device.id.clone(),
            algorithm: live.signature.algorithm,
            public_key: self.public_key.clone(),
            not_before: live.signature.not_before,
            expires_at: live.signature.expires,
        }
    }

    pub(super) fn current_selector_signer(
        &self,
        store: &Store,
    ) -> Result<(CredentialMetadata, PeerSigningKey)> {
        if let Some((live, metadata)) = self.direct_metadata(store, &self.binding)? {
            let key = self.active_peer_key(live, &metadata);
            return Ok((metadata, key));
        }
        // Delegation and enrollment retain their separate current metadata
        // boundary. Never recover a selector or revision from legacy rows.
        let c = store.try_connection()?;
        let (metadata, key, _, _) = checked(store, &c, &self.binding)?;
        Ok((metadata, key))
    }

    pub(super) fn direct_control(
        self: &Arc<Self>,
        store: &Store,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<Option<PeerAuthorityGuard>> {
        wait.check()?;
        let Some((live, metadata)) = self.direct_metadata(store, request)? else {
            return Ok(None);
        };
        let owner = current_owner(store, self)?;
        let scope = || {
            let (mut scopes, deadline, membership) =
                self.control_grant(store, &metadata, request)?;
            scopes.push(AuthorityScope::identity(
                &metadata.actor.identity_id,
                AuthorityMode::Read,
            )?);
            Ok::<_, Error>((AuthorityScope::merged(&scopes)?, deadline, membership))
        };
        let guard = store.acquire_authority(&scope()?.0, wait)?;
        wait.check()?;
        // A widened credential is still valid for media but needs fresh
        // command metadata. Do not retain the old scope through the read.
        if !live.current(store) {
            return Ok(None);
        }
        let (scopes, expires_at, membership) = scope()?;
        if !store.authority_covers(&guard, &scopes)
            || !owner
                .session_offers
                .lookup(self.session_id(), self.connection_id())?
                .is_some_and(|origin| Arc::ptr_eq(self, &origin))
        {
            return Err(Error::forbidden());
        }
        let key = self.active_peer_key(live, &metadata);
        let proof = PeerAuthorityGuard {
            controller_pair: None,
            session_admission: None,

            offer_issuer: None,
            successor: None,
            credential_witness: None,
            membership,
            replacement_record: None,
            offer_access: Some(crate::peer_authority::OfferAccess::Fresh(self.clone())),
            native_member: Some((self.participant_id().to_owned(), self.membership_epoch())),
            _owner: owner,
            _scopes: guard,
            metadata,
            key,
            expires_at,
            request: request.clone(),
            creation_id: None,
        };
        if !proof.current() || !live.current(store) {
            return Err(Error::forbidden());
        }
        Ok(Some(proof))
    }
}

impl Store {
    /// Routing metadata only. A retained receipt always obtains its own
    /// current grant, even if this connection is still active.
    pub fn session_control_metadata(
        &self,
        credential: &str,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
    ) -> Result<CredentialMetadata> {
        wait.check()?;
        if let PeerCommand::NativeStream(wire) = &request.command {
            if request.credentials.last().map(String::as_str) != Some(credential) {
                return Err(Error::forbidden());
            }
            let owner = self.require_runtime_owner()?;
            if let Some(origin) = owner
                .session_offers
                .lookup(&wire.session_id, &wire.connection_id)?
            {
                if let Some((_, meta)) = origin.direct_metadata(self, request)? {
                    return Ok(meta);
                }
            }
        }
        self.runtime_credential_metadata(credential, wait)
    }
}
