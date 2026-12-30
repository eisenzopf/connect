//! Current grants for an original identified by the Session or durable owner.
//! The stored footprint locates the resources. It confers no permission.
use super::*;
use crate::runtime_membership::Generation;
use connect_protocol::transitions::id;

mod controller;
mod ending;
pub use ending::RuntimeEndRecord;
mod offer;
pub use offer::{RuntimeConnectionCommand, RuntimeOffer};
mod replay;
mod retained;
pub use retained::RetainedOrigin;
mod source;
pub use source::MoveOrigin;
mod target;
pub(super) use controller::Subject;
pub use controller::{RuntimeController, RuntimeControllerMembership};
mod witness;
pub use target::RuntimeTarget;
pub use witness::RuntimeSessionWitness;

pub struct RuntimeReplacement {
    pub tenant: String,
    pub owner: String,
    pub durable_keys: (i64, i64),
    pub operation: String,
    pub record: String,
    pub conversation: String,
    pub session: String,
    pub source: String,
    pub retained: String,
    pub candidate: Option<String>,
    pub participant: String,
    pub epoch: u64,
    pub initiator: String,
    pub retained_owner: String,
    pub target: Option<RuntimeTarget>,
}

/// Use the invocation's existing snapshot when one was required for
/// admission. For a resident caller, only historical proof needs storage.
#[derive(Clone, Copy)]
enum AudienceRead<'a> {
    Resident,
    Held(&'a Connection),
    OnDemand(&'a Store, &'a AuthorityWait),
}

impl AudienceRead<'_> {
    fn read<T>(self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        match self {
            Self::Resident => Err(Error::forbidden()),
            Self::Held(c) => f(c),
            Self::OnDemand(store, wait) => {
                let c = crate::transitions::OperationSql::snapshot(store, Some(wait))?;
                crate::authority_facts::steady(&c, f)
            }
        }
    }
}

impl RuntimeReplacement {
    /// Match the original operation members, including the submitting
    /// participant's exact epoch. A current history share is insufficient.
    fn original(&self, store: &Store, meta: &CredentialMetadata) -> Result<Option<Generation>> {
        self.original_access(store, meta, false)
    }

    fn original_access(
        &self,
        store: &Store,
        meta: &CredentialMetadata,
        status: bool,
    ) -> Result<Option<Generation>> {
        let actor = &meta.actor;
        if meta.durable_keys != Some(self.durable_keys)
            || meta.tenant_id != self.tenant
            || actor.identity_id != self.owner
            || !actor.permits_recipient(&self.initiator)
            || !actor.permits_recipient(&self.retained_owner)
        {
            return Err(Error::forbidden());
        }
        // The installed directory retains the exact historical audience for
        // a terminal Session. A missing roster grants nothing. Re-reading it
        // could bind a different generation after a concurrent publication.
        let installation = store.require_runtime_owner()?;
        let membership = if status && self.target.is_none() {
            installation.memberships.permit_status(actor, self)?
        } else {
            installation.memberships.permit(actor, self)?
        }
        .ok_or_else(Error::forbidden)?;
        Ok(Some(membership))
    }

    fn operation(&self, claim: &PeerOperationClaim) -> Result<&'static str> {
        for (asserted, actual) in [
            (&claim.conversation_id, &self.conversation),
            (&claim.session_id, &self.session),
            (&claim.connection_id, &self.source),
        ] {
            if asserted.as_ref().is_some_and(|id| id != actual) {
                return Err(Error::forbidden());
            }
        }
        id(&self.operation)?;
        match &claim.action {
            OperationAction::Get { operation_id } if operation_id == &self.operation => {
                Ok("operation.get")
            }
            OperationAction::Cancel {
                target_operation_id,
                operation_id,
                reason,
            } if target_operation_id == &self.operation
                && operation_id != target_operation_id
                && reason
                    .as_ref()
                    .is_none_or(|s| s.len() <= 512 && !s.chars().any(char::is_control)) =>
            {
                id(operation_id)?;
                Ok("operation.cancel")
            }
            OperationAction::Reconcile {
                operation_id,
                target_operation_id,
                release: Some(_),
                ..
            } if target_operation_id == &self.operation
                && operation_id != target_operation_id
                && claim.action.well_formed() =>
            {
                id(operation_id)?;
                Ok("operation.reconcile")
            }
            _ => Err(Error::forbidden()),
        }
    }

    fn scopes(&self, mutation: bool) -> Result<Vec<AuthorityScope>> {
        let mode = if mutation {
            AuthorityMode::Write
        } else {
            AuthorityMode::Read
        };
        let mut scopes = vec![
            AuthorityScope::identity(&self.owner, mode)?,
            AuthorityScope::conversation(&self.conversation, mode)?,
            AuthorityScope::identity(&self.initiator, AuthorityMode::Read)?,
            AuthorityScope::identity(&self.retained_owner, AuthorityMode::Read)?,
            AuthorityScope::record(&self.record, mode)?,
            AuthorityScope::connection(&self.source, AuthorityMode::Read)?,
            AuthorityScope::connection(&self.retained, AuthorityMode::Read)?,
        ];
        if let Some(candidate) = &self.candidate {
            scopes.push(AuthorityScope::connection(candidate, AuthorityMode::Read)?);
        }
        Ok(scopes)
    }

    fn check_operation(
        &self,
        store: &Store,
        meta: &CredentialMetadata,
        claim: &PeerOperationClaim,
    ) -> Result<Option<Generation>> {
        let command = self.operation(claim)?;
        meta.actor.require(command)?;
        // A release attests its own evidence.
        if command == "operation.reconcile" {
            meta.actor.require("operation.observe")?;
        }
        meta.actor.require("connection.replace")?;
        self.original_access(
            store,
            meta,
            matches!(claim.action, OperationAction::Get { .. }),
        )
    }

    pub(super) fn peer(
        &self,
        store: &Store,
        c: &Connection,
        meta: &CredentialMetadata,
        req: &PeerAuthorityRequest,
        sources: &mut credential_witness::Sources,
    ) -> Result<(Vec<AuthorityScope>, i64, Option<Generation>)> {
        match (&req.command, &self.target) {
            (PeerCommand::Transition(command), None) => {
                let membership = self.check_replay(store, meta, command)?;
                Ok((self.scopes(false)?, meta.actor.expires_at, membership))
            }
            (PeerCommand::Operation(claim), None) => {
                let membership = self.check_operation(store, meta, claim)?;
                Ok((
                    self.scopes(!matches!(claim.action, OperationAction::Get { .. }))?,
                    meta.actor.expires_at,
                    membership,
                ))
            }
            (PeerCommand::NativeConnectionOffer(_), Some(target)) => {
                target.check(store, Some(c), meta, req, self, sources)
            }
            _ => Err(Error::forbidden()),
        }
    }
}

/// HTTP holds the same operation resources across dispatch and reply as
/// authenticated peer commands. This guard cannot be used to start media.
pub struct RuntimeOperationGuard {
    generation: Option<RuntimeCredentialWitness>,
    credential: CredentialMetadata,
    membership: Option<Generation>,
    owner: Arc<InstallationOwnership>,
    _resources: Arc<AuthorityGuardSet>,
    until: i64,
    record: String,
    kind: RecordKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecordKind {
    Replacement,
    Offer,
    SessionEnd,
}

struct GuardScope<'a> {
    record: &'a str,
    kind: RecordKind,
    resources: Vec<AuthorityScope>,
}

impl RuntimeOperationGuard {
    /// Borrow only the precise credential verified while acquiring this
    /// original's fences. Delegations and enrollments also depend on other
    /// identities or enrollment state, so their reply uses a fresh check.
    pub fn held_credential<'a>(&'a self, store: &Store) -> Result<Option<&'a CredentialMetadata>> {
        use crate::installation_ownership::Binding;
        let same_owner = match &store.runtime_ownership {
            Binding::Owned(owner) => Arc::ptr_eq(&self.owner, owner),
            Binding::Runtime(owner) => owner.as_ptr() == Arc::as_ptr(&self.owner),
            Binding::Administration => false,
        };
        if !same_owner || !self.current() {
            return Err(Error::forbidden());
        }
        Ok(
            (self.credential.enrollment.is_none() && self.credential.user_authorization.is_none())
                .then_some(&self.credential),
        )
    }

    /// Keep the admitted resources pinned until the worker has observed the
    /// commit or rollback, even if the HTTP caller disappears mid-flight.
    pub fn commit_guard(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        let owner = self.owner.clone();
        let membership = self.membership.clone();
        let generation = self.generation.clone();
        let until = self.until;
        let resources = self._resources.clone();
        move || {
            let _held = &resources;
            owner.current()
                && crate::now() < until
                && generation
                    .as_ref()
                    .is_none_or(RuntimeCredentialWitness::current)
                && membership.as_ref().is_none_or(Generation::current)
        }
    }

    pub fn offer_record(&self) -> Option<&str> {
        (self.kind == RecordKind::Offer).then_some(&self.record)
    }
    pub fn session_end_record(&self) -> Option<&str> {
        (self.kind == RecordKind::SessionEnd).then_some(&self.record)
    }
    pub fn replacement_record(&self) -> &str {
        &self.record
    }
    pub fn current(&self) -> bool {
        self.owner.current()
            && crate::now() < self.until
            && self
                .generation
                .as_ref()
                .is_none_or(RuntimeCredentialWitness::current)
            && self.membership.as_ref().is_none_or(Generation::current)
    }
}

impl Store {
    /// Routing metadata only. Admission repeats the check under the resource fences.
    pub fn runtime_credential_metadata(
        &self,
        credential: &str,
        wait: &AuthorityWait,
    ) -> Result<CredentialMetadata> {
        let owner = self.require_runtime_owner()?;
        if let Some(binding) = owner.session_writer.get() {
            wait.check()?;
            let (meta, pin) = binding.direct.session_caller(self, credential)?;
            if !pin.current_in(self) {
                return Err(Error::forbidden());
            }
            return Ok(meta);
        }
        let c = crate::transitions::OperationSql::snapshot(self, Some(wait))?;
        crate::authority_facts::steady(&c, |tx| {
            crate::peer_credentials::credential_metadata(tx, credential)
        })
    }

    pub fn admit_runtime_operation(
        &self,
        credential: &str,
        expires_at: i64,
        claim: &PeerOperationClaim,
        original: &RuntimeReplacement,
        wait: &AuthorityWait,
    ) -> Result<RuntimeOperationGuard> {
        let mutation = original.operation(claim)? != "operation.get";
        self.admit_runtime_read(
            credential,
            expires_at,
            original,
            wait,
            mutation,
            |_, meta| original.check_operation(self, meta, claim),
        )
    }

    fn admit_runtime_read(
        &self,
        credential: &str,
        expires_at: i64,
        original: &RuntimeReplacement,
        wait: &AuthorityWait,
        mutation: bool,
        check: impl FnOnce(AudienceRead<'_>, &CredentialMetadata) -> Result<Option<Generation>>,
    ) -> Result<RuntimeOperationGuard> {
        self.authorize_operation_scope(
            credential,
            expires_at,
            wait,
            GuardScope {
                record: &original.record,
                kind: RecordKind::Replacement,
                resources: original.scopes(mutation)?,
            },
            check,
        )
    }

    fn authorize_operation_scope(
        &self,
        credential: &str,
        expires_at: i64,
        wait: &AuthorityWait,
        scope: GuardScope<'_>,
        check: impl FnOnce(AudienceRead<'_>, &CredentialMetadata) -> Result<Option<Generation>>,
    ) -> Result<RuntimeOperationGuard> {
        let owner = self.require_runtime_owner()?;
        let resources = self.acquire_authority(&AuthorityScope::merged(&scope.resources)?, wait)?;
        let resident = owner
            .session_writer
            .get()
            .map(|binding| binding.direct.session_caller(self, credential))
            .transpose()?;
        let (credential, membership, generation) = if let Some((meta, pin)) = resident {
            let membership = check(AudienceRead::OnDemand(self, wait), &meta)?;
            (meta, membership, Some(pin))
        } else {
            let c = crate::transitions::OperationSql::snapshot(self, Some(wait))?;
            crate::authority_facts::steady(&c, |tx| {
                let meta = crate::peer_credentials::credential_metadata(tx, credential)?;
                let membership = check(AudienceRead::Held(tx), &meta)?;
                Ok((meta, membership, None))
            })?
        };
        let until = expires_at.min(credential.actor.expires_at).min(
            generation
                .as_ref()
                .map_or(i64::MAX, RuntimeCredentialWitness::deadline),
        );
        wait.check()?;
        let guard = RuntimeOperationGuard {
            generation,
            credential,
            membership,
            owner,
            _resources: resources,
            until,
            record: scope.record.to_owned(),
            kind: scope.kind,
        };
        guard
            .current()
            .then_some(guard)
            .ok_or_else(Error::forbidden)
    }

    pub fn admit_runtime_peer(
        &self,
        request: &PeerAuthorityRequest,
        wait: &AuthorityWait,
        original: &RuntimeReplacement,
    ) -> Result<PeerAuthorityGuard> {
        if !matches!(
            request.command,
            PeerCommand::Operation(_) | PeerCommand::NativeConnectionOffer(_)
        ) {
            return Err(Error::forbidden());
        }
        self.admit_peer_scoped(
            request,
            wait,
            PeerAdmissionMode::Read,
            Some(Subject::Original(original)),
        )
    }
}
