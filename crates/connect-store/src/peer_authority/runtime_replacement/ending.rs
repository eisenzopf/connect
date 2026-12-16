//! A Session end has a Session issuer, never a Connection origin. The
//! current principal and its original audience must both match, even when
//! the Session has already disappeared from the live directory.
use super::*;
use connect_protocol::session_control::{Action, Request};

pub struct RuntimeEndRecord {
    pub record: String,
    pub operation: String,
    pub tenant: String,
    pub owner: String,
    pub keys: (i64, i64),
    pub conversation: String,
    pub session: String,
    pub participant: String,
    pub epoch: u64,
    pub accepted_revision: u64,
    pub digest: [u8; 32],
}

impl RuntimeEndRecord {
    pub fn operation(&self, claim: &PeerOperationClaim) -> Result<()> {
        id(&self.operation)?;
        if self.record.is_empty()
            || self.epoch == 0
            || self.accepted_revision == 0
            || !matches!(&claim.action,OperationAction::Get{operation_id} if operation_id==&self.operation)
            || claim
                .conversation_id
                .as_ref()
                .is_some_and(|id| id != &self.conversation)
            || claim
                .session_id
                .as_ref()
                .is_some_and(|id| id != &self.session)
            || claim.connection_id.is_some()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub fn retry(&self, request: &Request) -> Result<()> {
        let mut command = request.clone();
        command.normalize()?;
        if !matches!(command.action, Action::End { .. })
            || command.operation_id != self.operation
            || command.conversation_id != self.conversation
            || command.session_id != self.session
            || connect_durable::session_end_digest(
                &serde_json::to_vec(&command).map_err(|_| Error::storage())?,
            ) != self.digest
        {
            return Err(Error::new("conflict", "Session end original differs"));
        }
        Ok(())
    }

    pub(super) fn scopes(&self) -> Result<Vec<AuthorityScope>> {
        Ok(vec![
            AuthorityScope::identity(&self.owner, AuthorityMode::Read)?,
            AuthorityScope::conversation(&self.conversation, AuthorityMode::Read)?,
            AuthorityScope::record(&self.record, AuthorityMode::Read)?,
        ])
    }

    fn check(&self, store: &Store, meta: &CredentialMetadata) -> Result<Generation> {
        if meta.actor.identity_id != self.owner
            || meta.tenant_id != self.tenant
            || meta.durable_keys != Some(self.keys)
        {
            return Err(Error::forbidden());
        }
        let owner = store.require_runtime_owner()?;
        owner
            .session_writer
            .get()
            .filter(|b| b.available())
            .ok_or_else(Error::forbidden)?
            .end_receipts
            .authorize(&meta.actor, self)?;
        owner.memberships.signal_issuer(
            &meta.actor,
            &self.conversation,
            &self.session,
            &self.participant,
            self.epoch,
        )
    }

    pub(super) fn authorize(
        &self,
        store: &Store,
        meta: &CredentialMetadata,
        command: &PeerCommand,
    ) -> Result<Generation> {
        let generation = self.check(store, meta)?;
        match command {
            PeerCommand::Operation(claim) => {
                meta.actor.require("operation.get")?;
                self.operation(claim)?;
            }
            PeerCommand::SessionControl(command) => self.retry(command)?,
            _ => return Err(Error::forbidden()),
        }
        Ok(generation)
    }

    /// Bind only a denial to the authorized original. Never turn a different
    /// resource, a missing scope or an invalid command into a receipt oracle.
    pub(super) fn conflict(
        &self,
        store: &Store,
        meta: &CredentialMetadata,
        request: &PeerAuthorityRequest,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        let PeerCommand::SessionControl(command) = &request.command else {
            return Err(Error::forbidden());
        };
        let generation = self.check(store, meta)?;
        meta.actor.require(command.action.required_scope())?;
        if !matches!(command.action, Action::End { .. })
            || command.operation_id != self.operation
            || command.conversation_id != self.conversation
            || command.session_id != self.session
            || command
                .by_participant
                .as_ref()
                .is_some_and(|p| p != &self.participant)
            || !matches!(self.retry(command), Err(error) if error.code == "conflict")
        {
            return Err(Error::forbidden());
        }
        Ok((self.scopes()?, meta.actor.expires_at, Some(generation)))
    }

    pub(super) fn peer(
        &self,
        store: &Store,
        meta: &CredentialMetadata,
        request: &PeerAuthorityRequest,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        let generation = self.authorize(store, meta, &request.command)?;
        Ok((self.scopes()?, meta.actor.expires_at, Some(generation)))
    }
}

impl Store {
    pub fn admit_runtime_end_conflict(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        original: &RuntimeEndRecord,
    ) -> Result<PeerAuthorityGuard> {
        self.admit_peer_scoped(
            request,
            wait,
            PeerAdmissionMode::Read,
            Some(Subject::EndConflict(original)),
        )
    }

    pub fn admit_runtime_end_operation(
        &self,
        credential: &str,
        expires_at: i64,
        claim: &PeerOperationClaim,
        original: &RuntimeEndRecord,
        wait: &AuthorityWait,
    ) -> Result<RuntimeOperationGuard> {
        original.operation(claim)?;
        self.authorize_operation_scope(
            credential,
            expires_at,
            wait,
            GuardScope {
                record: &original.record,
                kind: RecordKind::SessionEnd,
                resources: original.scopes()?,
            },
            |_, meta| {
                meta.actor.require("operation.get")?;
                original.check(self, meta).map(Some)
            },
        )
    }

    /// A same-command retry needs the command scope. A separate status
    /// request additionally requires operation.get.
    pub fn admit_runtime_end_reply(
        &self,
        credential: &str,
        expires_at: i64,
        command: &Request,
        original: &RuntimeEndRecord,
        wait: &AuthorityWait,
    ) -> Result<RuntimeOperationGuard> {
        self.authorize_operation_scope(
            credential,
            expires_at,
            wait,
            GuardScope {
                record: &original.record,
                kind: RecordKind::SessionEnd,
                resources: original.scopes()?,
            },
            |_, meta| {
                let generation = original.check(self, meta)?;
                original.retry(command)?;
                Ok(Some(generation))
            },
        )
    }

    pub fn admit_runtime_end_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        original: &RuntimeEndRecord,
    ) -> Result<PeerAuthorityGuard> {
        self.admit_peer_scoped(
            request,
            wait,
            PeerAdmissionMode::Read,
            Some(Subject::SessionEnd(original)),
        )
    }
}
