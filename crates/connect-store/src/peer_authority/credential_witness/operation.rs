//! A signed status read may request a wake on the same physical route.
//! Keep no reader while idle. Reacquire the original read footprint for
//! delivery and reject any retired credential, audience or membership.
use super::*;
use connect_protocol::transitions::OperationRecord;

pub struct OperationDelivery {
    binding: PeerAuthorityRequest,
    issuer: String,
    operation: String,
    record: String,
    conversation: Option<String>,
    session: Option<String>,
    scopes: Vec<AuthorityScope>,
    pins: RuntimeCredentialWitness,
    membership: Option<crate::runtime_membership::Generation>,
}

impl PeerAuthorityGuard {
    /// Called only with the successful response to this exact signed Get.
    /// The marker permits only a wake. It cannot disclose a result, execute a
    /// command, or authorize a second Get.
    pub fn operation_delivery(&self, record: &OperationRecord) -> Result<OperationDelivery> {
        let PeerCommand::Operation(claim) = &self.request.command else {
            return Err(Error::forbidden());
        };
        let actor = &self.metadata.actor;
        if !matches!(&claim.action, OperationAction::Get { operation_id } if operation_id == &record.operation_id)
            || !self.current()
            || self.request.credentials.as_slice() != [actor.credential_id.clone()]
            || self.key.identity_id != actor.identity_id
            || self.key.device_id != self.request.device.id
            || self.rejected_session_control()
            || self
                .replacement_record()
                .or(self.offer_record())
                .or(self.session_end_record())
                .is_some_and(|id| id != record.record_id)
            || [
                (&claim.conversation_id, &record.conversation_id),
                (&claim.session_id, &record.session_id),
                (&claim.connection_id, &record.connection_id),
            ]
            .iter()
            .any(|(expected, actual)| expected.is_some() && expected != actual)
        {
            return Err(Error::forbidden());
        }
        actor.require("operation.get")?;
        let mut sources = Sources::default();
        sources.signed(&self.metadata, &self.request);
        sources.exact_metadata(actor);
        for id in self._scopes.identity_ids() {
            sources.add("identity", id);
            sources.add("signed-principal", id);
        }
        for id in self._scopes.conversation_ids() {
            sources.add("conversation", id);
            sources.add("conversation-view", id);
        }
        let pins = sources
            .pin(&self._owner, self.expires_at)?
            .ok_or_else(Error::forbidden)?;
        if !self.current() || !pins.current() {
            return Err(Error::forbidden());
        }
        let mut binding = self.request.clone();
        binding.command = PeerCommand::Binding;
        Ok(OperationDelivery {
            binding,
            issuer: actor.identity_id.clone(),
            operation: record.operation_id.clone(),
            record: record.record_id.clone(),
            conversation: record.conversation_id.clone(),
            session: record.session_id.clone(),
            scopes: self._scopes.read_scopes(),
            pins,
            membership: self.membership.clone(),
        })
    }
}

impl OperationDelivery {
    pub fn matches(&self, change: &crate::OperationStateChange) -> bool {
        self.issuer == change.owner_id
            && self.operation == change.operation_id
            && self.record == change.record_id
            && change
                .conversation_id
                .as_ref()
                .is_none_or(|id| Some(id) == self.conversation.as_ref())
            && change
                .session_id
                .as_ref()
                .is_none_or(|id| Some(id) == self.session.as_ref())
    }

    pub fn current(&self) -> bool {
        self.pins.current() && self.membership.as_ref().is_none_or(|g| g.current())
    }

    pub fn expires_at(&self) -> i64 {
        self.pins.deadline()
    }

    pub fn acquire(
        &self,
        store: &Store,
        route: &PeerAuthorityRequest,
        recipient: &str,
        wait: &AuthorityWait,
    ) -> Result<Arc<AuthorityGuardSet>> {
        if !matches!(route.command, PeerCommand::Binding)
            || route.credentials != self.binding.credentials
            || route.device != self.binding.device
            || route.key_id != self.binding.key_id
            || route.algorithm != self.binding.algorithm
            || recipient != self.issuer
            || !self.current()
            || !self.pins.current_in(store)
        {
            return Err(Error::forbidden());
        }
        let guard = store.acquire_authority(&self.scopes, wait)?;
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(guard)
    }
}
