//! Bind a specific public operation to a held peer grant before executing it.
use super::*;

impl Store {
    pub(super) fn require_peer_origin(
        &self,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if !Arc::ptr_eq(&owner, &proof._owner)
            || !proof.current()
            || proof.request.credentials.last().map(String::as_str) != Some(credential)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    fn peer_page_actor(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<crate::Actor> {
        self.require_peer_origin(proof, credential)?;
        let (metadata, scopes) = self.checked_page_sources(c, &proof.request)?;
        if !proof.current() {
            return Err(Error::forbidden());
        }
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(crate::events::admission::changed());
        }
        Ok(metadata.actor)
    }

    /// Bind the exact snapshot request and revalidate current credentials,
    /// devices and keys. The snapshot executor checks the returned actor's
    /// projected sources in the same transaction.
    pub(crate) fn snapshot_page_actor(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        cid: &str,
        query: &connect_protocol::events::SnapshotQuery,
    ) -> Result<crate::Actor> {
        if !matches!(&proof.request.command,PeerCommand::Snapshot{conversation_id,query:q} if conversation_id==cid && q==query)
        {
            return Err(Error::forbidden());
        }
        self.peer_page_actor(c, proof, credential)
    }
    /// The page executor derives exact source scopes under the same
    /// transaction. Recheck the signed binding and continuation here.
    /// A delegated credential still needs independent admission, as does
    /// any caller outside that executor (require_peer_subscription).
    pub(crate) fn subscription_page_actor(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        command: &PeerSubscriptionCommand,
    ) -> Result<crate::Actor> {
        if !matches!(&proof.request.command,PeerCommand::Subscription(bound) if bound==command) {
            return Err(Error::forbidden());
        }
        self.peer_page_actor(c, proof, credential)
    }

    pub(crate) fn require_peer_subscription(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        command: &PeerSubscriptionCommand,
    ) -> Result<()> {
        self.require_peer_origin(proof, credential)?;
        if !matches!(&proof.request.command,PeerCommand::Subscription(bound) if bound==command) {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !proof.current() {
            return Err(Error::forbidden());
        }
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(crate::events::admission::changed());
        }
        Ok(())
    }
    pub(crate) fn require_peer_authority(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        cid: &str,
        scope: &str,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if !Arc::ptr_eq(&owner, &proof._owner)
            || !proof.current()
            || proof.request.credentials.last().map(String::as_str) != Some(credential)
            || !matches!(&proof.request.command,PeerCommand::Data {conversation_id, command} if conversation_id==cid && command.scope()==scope)
        {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    /// The guard already fences the admitted room and each signing identity.
    /// Recheck the exact signed request once. Never trust the caller-visible
    /// metadata or enter the same readers behind a queued revocation.
    pub(crate) fn history_reader(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        cid: &str,
    ) -> Result<crate::Actor> {
        self.require_peer_origin(proof, credential)?;
        if !matches!(&proof.request.command, PeerCommand::Data {
            conversation_id, command: PeerDataCommand::MessageHistory
        } if conversation_id == cid)
        {
            return Err(Error::forbidden());
        }
        let (metadata, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(metadata.actor)
    }
    pub(crate) fn require_peer_source(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<()> {
        self.require_peer_binding(c, proof, credential).map(|_| ())
    }
    /// Use the credential that was rechecked under this proof. A caller
    /// cannot change a write address by editing its public metadata view.
    pub(super) fn require_peer_binding(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<CredentialMetadata> {
        self.require_peer_origin(proof, credential)?;
        let request = &proof.request;
        let binding = PeerAuthorityRequest {
            credentials: request.credentials.clone(),
            device: request.device.clone(),
            key_id: request.key_id.clone(),
            algorithm: request.algorithm.clone(),
            command: PeerCommand::Binding,
        };
        let (metadata, _, scopes, _) = checked(self, c, &binding)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(metadata)
    }
    pub(crate) fn require_peer_operation(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        action: &OperationAction,
    ) -> Result<()> {
        // checked() validates all the same signing sources as Binding
        // together with the operation. Do not read each credential twice.
        self.require_peer_origin(proof, credential)?;
        let PeerCommand::Operation(claim) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if proof.replacement_record.is_some()
            || proof.offer_access.is_some()
            || &claim.action != action
        {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn require_peer_transition(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        command: &connect_protocol::transitions::TransitionCommand,
    ) -> Result<()> {
        self.require_peer_source(c, proof, credential)?;
        if proof.replacement_record.is_some()
            || proof.offer_access.is_some()
            || proof.membership.is_some()
            || !matches!(&proof.request.command, PeerCommand::Transition(bound) if bound == command)
        {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn require_peer_conversation(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        operation: &connect_protocol::Operation,
    ) -> Result<()> {
        self.require_peer_source(c, proof, credential)?;
        let PeerCommand::Conversation(command) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if &command.operation != operation {
            return Err(Error::forbidden());
        }
        let (_, _, scopes, _) = checked(self, c, &proof.request)?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn require_peer_control(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
        operation: &connect_protocol::Operation,
    ) -> Result<()> {
        if proof.rejected_session_control() {
            return Err(Error::forbidden());
        }
        if let connect_protocol::Operation::ConnectionPrepare { request } = operation {
            self.require_peer_source(c, proof, credential)?;
            if !matches!(&proof.request.command,PeerCommand::NativeConnectionOffer(expected) if expected==&request.intent)
            {
                return Err(Error::forbidden());
            }
            let transport = request.intent.endpoint_transport()?;
            let endpoint = if crate::operations::application::installed(c).is_some() {
                self.verified_endpoint_in(c, &request.endpoint_id)?
                    .is_some_and(|e| {
                        e.identity == proof.metadata.actor.identity_id
                            && e.tenant == proof.metadata.tenant_id
                            && e.device == proof.key.device_id
                            && e.transport == transport
                            && !e.withdrawn()
                    })
            } else {
                c.query_row_cached("SELECT EXISTS(SELECT 1 FROM endpoints WHERE id=?1 AND identity_id=?2 AND device_id=?3 AND transport=?4 AND verification_state='verified')", params![request.endpoint_id,proof.metadata.actor.identity_id,proof.key.device_id,transport.as_str()],|r|r.get(0)).map_err(|_|Error::storage())?
            };

            if !endpoint {
                return Err(Error::forbidden());
            }
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(Error::forbidden());
            }
            Ok(())
        } else if let connect_protocol::Operation::SessionControl { request } = operation {
            self.require_peer_source(c, proof, credential)?;
            if !matches!(&proof.request.command,PeerCommand::SessionControl(expected) if expected==request)
            {
                return Err(Error::forbidden());
            }
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(Error::forbidden());
            }
            Ok(())
        } else if let connect_protocol::Operation::SessionDecision { request } = operation {
            self.require_peer_source(c, proof, credential)?;
            if !matches!(&proof.request.command,PeerCommand::SessionDecision(expected) if expected==request)
            {
                return Err(Error::forbidden());
            }
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(Error::forbidden());
            }
            Ok(())
        } else if let connect_protocol::Operation::Membership { request } = operation {
            self.require_peer_source(c, proof, credential)?;
            if !matches!(&proof.request.command,PeerCommand::Membership(expected) if expected==request)
            {
                return Err(Error::forbidden());
            }
            let (_, _, scopes, _) = checked(self, c, &proof.request)?;
            if !self.authority_covers(&proof._scopes, &scopes) {
                return Err(Error::forbidden());
            }
            Ok(())
        } else if let PeerCommand::ReadReceipt(command) = &proof.request.command {
            if &command.operation() != operation {
                return Err(Error::forbidden());
            }
            self.require_peer_read_receipt(c, proof, credential, command)
        } else {
            self.require_peer_conversation(c, proof, credential, operation)
        }
    }
    pub fn execute_membership_with_peer(
        &self,
        credential: &str,
        request: connect_protocol::membership::MembershipRequest,
        peer: &PeerAuthorityGuard,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        let operation = connect_protocol::Operation::Membership {
            request: request.clone(),
        };
        self.execute_runtime_composed(
            credential,
            &operation,
            &crate::DiscoveryRuntime::default(),
            Some(Self::peer_scopes(peer)),
            Some(peer),
        )?;
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        self.require_peer_source(&tx, peer, credential)?;
        let actor = crate::identity::actor_from_connection(&tx, credential)?;
        let record =
            crate::transitions::current_control_record(&tx, &actor, &request.operation_id)?;
        self.require_peer_source(&tx, peer, credential)?;
        Ok(record)
    }
    pub(crate) fn peer_scopes(proof: &PeerAuthorityGuard) -> &Arc<AuthorityGuardSet> {
        &proof._scopes
    }
}
