//! A signed status read may request a wake on the same physical route.
//! Keep no reader while idle. Reacquire the original read footprint for
//! delivery and reject any retired credential, audience or membership.
use super::*;
use connect_protocol::transitions::OperationRecord;

pub struct OperationDelivery {
    /// The signed Get itself, so that its read can be admitted anew.
    get: PeerAuthorityRequest,
    issuer: String,
    operation: String,
    record: String,
    conversation: Option<String>,
    session: Option<String>,
    connection: Option<String>,
    scopes: Vec<AuthorityScope>,
    pins: RuntimeCredentialWitness,
    membership: Option<crate::runtime_membership::Generation>,
}

impl PeerAuthorityGuard {
    /// Called only with the successful response to this exact signed Get.
    /// The marker permits only a wake. It cannot disclose a result, execute a
    /// command, or authorize a second Get.
    pub fn operation_delivery(&self, record: &OperationRecord) -> Result<OperationDelivery> {
        self.wake_for(Original {
            operation: &record.operation_id,
            record: &record.record_id,
            conversation: &record.conversation_id,
            session: &record.session_id,
            connection: &record.connection_id,
        })
    }

    /// The same wake under this newly admitted proof of the same Get.
    pub fn renewed_operation_delivery(
        &self,
        previous: &OperationDelivery,
    ) -> Result<OperationDelivery> {
        if !previous.asked_by(&self.request) || self.metadata.actor.identity_id != previous.issuer {
            return Err(Error::forbidden());
        }
        self.wake_for(Original {
            operation: &previous.operation,
            record: &previous.record,
            conversation: &previous.conversation,
            session: &previous.session,
            connection: &previous.connection,
        })
    }

    fn wake_for(&self, record: Original<'_>) -> Result<OperationDelivery> {
        let PeerCommand::Operation(claim) = &self.request.command else {
            return Err(Error::forbidden());
        };
        let actor = &self.metadata.actor;
        if !matches!(&claim.action, OperationAction::Get { operation_id } if operation_id == record.operation)
            || !self.current()
            || self.request.credentials.as_slice() != [actor.credential_id.clone()]
            || self.key.identity_id != actor.identity_id
            || self.key.device_id != self.request.device.id
            || self.rejected_session_control()
            || self
                .replacement_record()
                .or(self.offer_record())
                .or(self.session_end_record())
                .is_some_and(|id| id != record.record)
            || [
                (&claim.conversation_id, record.conversation),
                (&claim.session_id, record.session),
                (&claim.connection_id, record.connection),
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
        Ok(OperationDelivery {
            get: self.request.clone(),
            issuer: actor.identity_id.clone(),
            operation: record.operation.into(),
            record: record.record.into(),
            conversation: record.conversation.clone(),
            session: record.session.clone(),
            connection: record.connection.clone(),
            scopes: self._scopes.read_scopes(),
            pins,
            membership: self.membership.clone(),
        })
    }
}

/// The operation that one Get read.
struct Original<'a> {
    operation: &'a str,
    record: &'a str,
    conversation: &'a Option<String>,
    session: &'a Option<String>,
    connection: &'a Option<String>,
}

impl OperationDelivery {
    pub fn conversation(&self) -> Option<&str> {
        self.conversation.as_deref()
    }

    /// The Get to admit again once `current` has ended.
    pub fn signed_get(&self) -> &PeerAuthorityRequest {
        &self.get
    }

    fn asked_by(&self, request: &PeerAuthorityRequest) -> bool {
        request.credentials == self.get.credentials
            && request.device == self.get.device
            && request.key_id == self.get.key_id
            && request.algorithm == self.get.algorithm
    }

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
            || !self.asked_by(route)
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
