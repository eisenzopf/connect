//! Runtime-owned native replacement provenance. Only the signed target
//! admission captures these inputs. Core activation and physical media
//! custody stay with the Session owner.
use super::*;
use crate::InstalledTelephoneOrigin;
mod private;
use connect_protocol::connection_control::PreparedConnection;
pub use private::NativePrivateReplacement;

/// Snapshot before the mutable public fields of a peer guard escape. There
/// is no Store connection, authority guard or strong installation reference.
#[derive(Clone)]
pub(in crate::peer_authority) struct SignedSuccessor {
    record: String,
    source: String,
    /// Correlate the signed target with the physical predecessor used by
    /// the owner. Never extend that line's lifetime or its authority.
    source_phone: Option<Weak<InstalledTelephoneOrigin>>,
    grant: session_offer::SignedRole,
    claimed_candidate: bool,
    participant: String,
    epoch: u64,
    runtime_connection: String,
    endpoint: Arc<crate::VerifiedEndpoint>,
    combined: RuntimeCredentialWitness,
    installed: RuntimeCredentialWitness,
    binding: PeerAuthorityRequest,
    public_key: Vec<u8>,
    intent: OfferIntent,
}

impl SignedSuccessor {
    pub(in crate::peer_authority) fn limit_expiry(&mut self, expires_at: i64) {
        self.installed.limit_expiry(expires_at);
    }

    pub(in crate::peer_authority) fn capture(
        replacement: Option<&RuntimeReplacement>,
        request: &PeerAuthorityRequest,
        meta: &CredentialMetadata,
        key: &PeerSigningKey,
        credentials: Option<&RuntimeCredentialWitness>,
        owner: &Arc<InstallationOwnership>,
        guard: &AuthorityGuardSet,
    ) -> Result<Option<Arc<Self>>> {
        let Some(original) = replacement else {
            return Ok(None);
        };
        let Some(target) = &original.target else {
            return Ok(None);
        };
        // RuntimeTarget::check already authenticated this exact offer and
        // endpoint generation under the final fences.
        let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
            return Err(Error::forbidden());
        };
        let endpoint = target.generation.as_ref().ok_or_else(Error::forbidden)?;
        let credential = request.credentials.last().ok_or_else(Error::forbidden)?;
        if endpoint.withdrawn()
            || credential != &meta.actor.credential_id
            || intent.connection_id == original.source
            || intent.connection_id == original.retained
            || key.identity_id != original.owner
            || key.device_id != endpoint.device
        {
            return Err(Error::forbidden());
        }
        // Keep the controller through publication. Afterwards an ordinary
        // route depends only on its own admitted target credential and key.
        // Bind both observations under this same signed admission.
        let mut sources = credential_witness::Sources::default();
        sources.signed(meta, request);
        let installed = sources
            .pin(owner, meta.actor.expires_at.min(key.expires_at))?
            .ok_or_else(Error::forbidden)?;
        Ok(Some(Arc::new(Self {
            record: original.record.clone(),
            source: original.source.clone(),
            source_phone: target.source_phone.as_ref().map(Arc::downgrade),
            grant: session_offer::SignedRole::capture(original, meta, guard),
            claimed_candidate: original.candidate.as_ref() == Some(&intent.connection_id),
            participant: original.participant.clone(),
            epoch: original.epoch,
            runtime_connection: target.runtime_connection_id.clone(),
            endpoint: endpoint.clone(),
            combined: credentials.ok_or_else(Error::forbidden)?.clone(),
            installed,
            binding: PeerAuthorityRequest {
                credentials: vec![credential.clone()],
                device: request.device.clone(),
                key_id: request.key_id.clone(),
                algorithm: request.algorithm.clone(),
                command: PeerCommand::Binding,
            },
            public_key: key.public_key.clone(),
            intent: intent.clone(),
        })))
    }

    fn matches_device(
        &self,
        previous: &NativeMediaOrigin,
        connection: &PreparedConnection,
        runtime_connection_id: &str,
    ) -> bool {
        self.source_phone.is_none()
            && previous.connection_id() == self.source
            && previous.session_id() == self.intent.session_id
            && previous.conversation_id() == self.intent.conversation_id
            && previous.participant_id() == self.participant
            && previous.membership_epoch() == self.epoch
            && previous.generation().checked_add(1) == Some(connection.generation)
            && previous.endpoint_id != self.endpoint.id
            && previous.runtime_connection_id() != runtime_connection_id
    }

    fn matches_phone(
        &self,
        previous: &InstalledTelephoneOrigin,
        connection: &PreparedConnection,
        runtime_connection_id: &str,
    ) -> bool {
        let f = previous.facts();
        self.source_phone
            .as_ref()
            .is_some_and(|line| std::ptr::eq(line.as_ptr(), previous))
            && !self.claimed_candidate
            && f.connection_id == self.source
            && f.session_id == self.intent.session_id
            && f.conversation_id == self.intent.conversation_id
            && f.participant_id == self.participant
            && f.membership_epoch == self.epoch
            && f.generation.checked_add(1) == Some(connection.generation)
            && f.identity_id == self.endpoint.identity
            && f.runtime_connection_id != runtime_connection_id
            && previous.current()
    }

    fn matches_target(&self, connection: &PreparedConnection, runtime_connection_id: &str) -> bool {
        self.runtime_connection == runtime_connection_id
            && self.intent.connection_id == connection.connection_id
            && self.intent.session_id == connection.session_id
            && self.intent.conversation_id == connection.conversation_id
            && self.participant == connection.participant_id
            && self.epoch == connection.membership_epoch
            && self.endpoint.id == connection.endpoint_id
            && connection.revision == 1
            && connection.state == "preparing"
    }
}

/// Only the active generation fences survive installation. In particular,
/// this origin does not keep the source call or the offer's guards alive.
pub(super) struct ActiveSuccessor {
    pub(super) private: Option<Arc<NativePrivateReplacement>>,
    pub(super) record: String,
    claimed_candidate: bool,
    pub(super) activated: session_offer::Successor,
    credentials: RuntimeCredentialWitness,
    endpoint: Arc<crate::VerifiedEndpoint>,
}

impl ActiveSuccessor {
    pub(super) fn renewed(
        &self,
        active: Arc<session_offer::Active>,
        credentials: RuntimeCredentialWitness,
    ) -> Self {
        Self {
            private: self.private.clone(),
            record: self.record.clone(),
            claimed_candidate: self.claimed_candidate,
            activated: self.activated.renewed(active),
            credentials,
            endpoint: self.endpoint.clone(),
        }
    }
}

impl RuntimeSessionWitness {
    /// The target signer's own negative fence. The combined admission
    /// witness also depends on its controller and cannot identify this loss.
    pub fn signed_target_credential(&self) -> RuntimeCredentialWitness {
        self.successor.installed.clone()
    }
}

impl NativeMediaOrigin {
    /// A physical disconnect, membership change or a stale controller does
    /// not prove withdrawal of the installed target's own credential.
    pub fn runtime_target_withdrawn(&self) -> bool {
        matches!(&self.attempt, NativeMediaAdmission::Runtime(active)
            if active.endpoint.withdrawn() || !active.credentials.current())
    }

    /// Match the public observation to the immutable signed endpoint.
    /// This does not confer a routing or publication grant.
    pub fn runtime_successor_endpoint(&self, identity: &str, endpoint: &str, device: &str) -> bool {
        matches!(&self.attempt, NativeMediaAdmission::Runtime(active)
            if active.endpoint.id == endpoint && active.endpoint.identity == identity
               && active.endpoint.device == device && self.endpoint_id == endpoint)
    }

    /// A negative fence for an owner-activated route. None denotes an
    /// ordinary Store-backed origin. A true result grants no media access.
    /// This path touches no file, SQLite handle or provisioning registry.
    pub fn runtime_successor_current(&self) -> Option<bool> {
        let NativeMediaAdmission::Runtime(active) = &self.attempt else {
            return None;
        };
        Some(
            crate::now() < self.expires_at
                && self.owner.upgrade().is_some_and(|owner| owner.current())
                && !active.endpoint.withdrawn()
                && self.credential_matches()
                && active.activated.current()
                && active.credentials.current(),
        )
    }

    /// True only when the accepted move explicitly named this exact public
    /// target. A generated target must never shadow an ordinary connection.
    pub fn runtime_claimed_candidate(&self) -> bool {
        matches!(&self.attempt, NativeMediaAdmission::Runtime(active) if active.claimed_candidate)
    }
}

impl Store {
    /// Build immutable provenance for the Session owner's activated target,
    /// from its exact signed offer and reserved Core connection. The caller
    /// must independently establish Core publication and transport custody.
    /// This creates no SQL-backed lifetime or packet authorization.
    pub fn runtime_successor_origin(
        &self,
        previous: &NativeMediaOrigin,
        credentials: &RuntimeCredentialWitness,
        session: &RuntimeSessionWitness,
        connection: &PreparedConnection,
        runtime_connection_id: &str,
    ) -> Result<Arc<NativeMediaOrigin>> {
        self.runtime_successor_with_scope(
            previous,
            credentials,
            session,
            connection,
            runtime_connection_id,
            None,
        )
    }

    /// The telephone is still installed throughout preparation. Its exact
    /// admission was checked with the signed offer. Only the target's own
    /// credential and role will govern the native connection after the cut.
    pub fn runtime_successor_from_installed(
        &self,
        previous: &InstalledTelephoneOrigin,
        credentials: &RuntimeCredentialWitness,
        session: &RuntimeSessionWitness,
        connection: &PreparedConnection,
        runtime_connection_id: &str,
    ) -> Result<Arc<NativeMediaOrigin>> {
        if !session
            .successor
            .matches_phone(previous, connection, runtime_connection_id)
        {
            return Err(Error::forbidden());
        }
        let origin = self.prepare_runtime_successor(
            self.require_runtime_owner()?,
            credentials,
            session,
            connection,
            runtime_connection_id,
            None,
        )?;
        if !previous.current() {
            return Err(Error::forbidden());
        }
        Ok(origin)
    }

    pub fn runtime_successor_with_scope(
        &self,
        previous: &NativeMediaOrigin,
        credentials: &RuntimeCredentialWitness,
        session: &RuntimeSessionWitness,
        connection: &PreparedConnection,
        runtime_connection_id: &str,
        private: Option<Arc<NativePrivateReplacement>>,
    ) -> Result<Arc<NativeMediaOrigin>> {
        let target = &session.successor;
        if !target.matches_device(previous, connection, runtime_connection_id) {
            return Err(Error::forbidden());
        }
        let owner = current_owner(self, previous)?;
        if private.as_ref().is_some_and(|p| {
            target.claimed_candidate || !p.matches(&owner, previous, target.grant.retained())
        }) {
            return Err(Error::forbidden());
        }
        self.prepare_runtime_successor(
            owner,
            credentials,
            session,
            connection,
            runtime_connection_id,
            private,
        )
    }

    fn prepare_runtime_successor(
        &self,
        owner: Arc<InstallationOwnership>,
        credentials: &RuntimeCredentialWitness,
        session: &RuntimeSessionWitness,
        connection: &PreparedConnection,
        runtime_connection_id: &str,
        private: Option<Arc<NativePrivateReplacement>>,
    ) -> Result<Arc<NativeMediaOrigin>> {
        let target = &session.successor;
        if !credentials.same_admission(&target.combined)
            || !credentials.current_in(self)
            || !session.current()
            || !target.matches_target(connection, runtime_connection_id)
        {
            return Err(Error::forbidden());
        }
        let mut intent = target.intent.clone();
        // The signed marker names the private preparation. Ordinary media
        // retains every negotiated field and the exact original operation.
        intent
            .offer
            .as_object_mut()
            .and_then(|offer| offer.remove("replacement_preparation"))
            .ok_or_else(Error::forbidden)?;
        let snapshot_hints = native_snapshot_hints(
            &intent.conversation_id,
            &target.endpoint.identity,
            &intent.connection_id,
        )?;
        let origin = Arc::new(NativeMediaOrigin {
            attempt: NativeMediaAdmission::Runtime(Arc::new(ActiveSuccessor {
                private,
                record: target.record.clone(),
                claimed_candidate: target.claimed_candidate,
                activated: target.grant.prepare(
                    &owner,
                    &intent,
                    connection,
                    target.endpoint.clone(),
                    target.installed.clone(),
                    &session.generation,
                    runtime_connection_id,
                    &target.record,
                    Arc::downgrade(self.media_authorization_registry()),
                )?,
                credentials: target.installed.clone(),
                endpoint: target.endpoint.clone(),
            })),
            owner: Arc::downgrade(&owner),
            binding: target.binding.clone(),
            intent,
            endpoint_id: target.endpoint.id.clone(),
            participant_id: target.participant.clone(),
            membership_epoch: target.epoch,
            generation: connection.generation,
            runtime_connection_id: target.runtime_connection.clone(),
            public_key: target.public_key.clone(),
            expires_at: target.installed.deadline(),
            credential_epoch: 0,
            rtp_credential_projection: None,
            metadata: snapshot::new_metadata(),
            snapshot_hints,
        });
        if !credentials.current_in(self)
            || !session.current()
            || origin.runtime_successor_current() != Some(true)
        {
            return Err(Error::forbidden());
        }
        Ok(origin)
    }
}
