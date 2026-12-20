pub(crate) mod direct;
pub(crate) mod directory;
pub(crate) mod grants;
mod offline;
use crate::{now, random_secret, verifier, Store};
use connect_protocol::{Error, Identity, Result};
#[cfg(any(test, feature = "test-support"))]
pub(crate) use offline::test_installation;
pub(crate) use offline::History;
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Owned by one bearer admission. Only the exact installation and still
/// live provisioning generation can consume this credential. The Session
/// owner separately matches the command, appearance and original.
#[derive(Clone)]
pub struct RuntimeHttpCredential {
    metadata: Arc<crate::CredentialMetadata>,
    witness: crate::RuntimeCredentialWitness,
}

impl RuntimeHttpCredential {
    pub fn current_metadata(&self, store: &Store) -> Result<&crate::CredentialMetadata> {
        if !self.witness.current_in(store) {
            return Err(Error::forbidden());
        }
        Ok(&self.metadata)
    }

    pub(crate) fn witness(&self) -> crate::RuntimeCredentialWitness {
        self.witness.clone()
    }
}

// Messaging, voice/session control and task ownership need more than 32
// explicit permissions together. Keep issuance bounded without requiring '*'.
const MAX_CREDENTIAL_OPERATIONS: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub operations: Vec<String>,
    pub recipients: Vec<String>,
}
impl Scope {
    pub fn operator() -> Self {
        Self {
            operations: vec!["*".into()],
            recipients: vec!["*".into()],
        }
    }
    /// Explicit voice grant; existing messaging-only credentials remain unchanged.
    pub fn communications(recipients: Vec<String>) -> Self {
        let mut scope = Self::messaging(recipients);
        scope.operations.extend(
            [
                "call_start",
                "call_status",
                "call_end",
                "session_invite",
                "session_accept",
                "session_reject",
                "connection.offer",
                "connection.update",
                "capability.advertise",
                "session.invite",
                "session.accept",
                "session.update",
                "session.end",
                "session.reject",
                "session.cancel",
                "session_cancel",
                "session_end",
                "session_get",
                "sip_dial",
                "sip_status",
                "sip_end",
            ]
            .map(str::to_owned),
        );
        scope
    }
    /// Ordinary participant/agent authority; no task grant or role promotion.
    pub fn collaboration(recipients: Vec<String>) -> Self {
        let mut scope = Self::communications(recipients);
        scope.operations.extend(
            [
                "conversation.get",
                "conversation.list",
                "conversation.subscribe",
                "session.observation",
                "record_get",
                "conversation.participant.add",
                "conversation.participant.update",
                "conversation.participant.remove",
                "conversation.history.share",
            ]
            .map(str::to_owned),
        );
        scope
    }
    pub fn messaging(recipients: Vec<String>) -> Self {
        Self {
            operations: [
                "resolve",
                "create",
                "conversation.list",
                "send",
                "history",
                "inbox",
                "request_status",
                "operation.get",
                "close",
                "health",
                "provider_status",
                "context_view",
                "availability_set",
                "availability_get",
                "artifact_begin",
                "artifact_append",
                "artifact_finish",
                "artifact_get",
                "artifact_delete",
            ]
            .iter()
            .map(|v| v.to_string())
            .collect(),
            recipients,
        }
    }
}
#[derive(Clone, Debug)]
pub struct Actor {
    pub credential_id: String,
    pub identity_id: String,
    pub scope: Scope,
    pub expires_at: i64,
}
impl Actor {
    pub fn permits(&self, op: &str) -> bool {
        self.scope.operations.iter().any(|v| v == "*" || v == op)
    }
    pub fn permits_recipient(&self, id: &str) -> bool {
        id == self.identity_id || self.scope.recipients.iter().any(|v| v == "*" || v == id)
    }
    pub fn require(&self, op: &str) -> Result<()> {
        if self.permits(op) {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
}
/// Credential plaintext is returned only at explicit issuance and never Debug-printed.
pub struct IssuedCredential {
    pub id: String,
    pub token: String,
}
fn bearer_digest(token: &str) -> Result<String> {
    if token.len() != 64 {
        return Err(Error::unauthorized());
    }
    Ok(verifier(token))
}

impl Store {
    pub fn create_identity(&self, alias: &str) -> Result<Identity> {
        let mut connection = self.connection_for_local_mutation()?;
        validate_alias(alias)?;
        if let Some(index) = crate::operations::application::installed(&connection) {
            let owner = self.require_runtime_owner()?;
            let writer = owner
                .session_writer
                .get()
                .and_then(|w| w.durable.upgrade())
                .ok_or_else(Error::storage)?;
            let _claims = index
                .resources
                .writer
                .lock()
                .map_err(|_| Error::storage())?;
            let tx = connection
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|_| Error::storage())?;
            let person = index.identities.create(
                &uuid::Uuid::new_v4().to_string(),
                alias,
                "tnt_default",
                "human",
                None,
            )?;
            crate::provisioning::journal::register(
                tx,
                &writer,
                &owner,
                &index.identities,
                person.clone(),
                false,
            )?;
            return Ok(person.identity());
        }
        directory::require_unmounted(&connection)?;
        create_identity_on_connection(&connection, alias)
    }
    /// Protected local provisioning with one atomic creation receipt. Current
    /// administrator authority is rechecked before replay; an existing alias
    /// without this exact actor/request intent is never silently adopted.
    pub fn create_identity_as(
        &self,
        actor: &Actor,
        request_id: &str,
        alias: &str,
    ) -> Result<Identity> {
        use connect_protocol::provisioning::{
            IdentityKind, ProvisioningCommand, ProvisioningOutcome,
        };
        match self.execute_provisioning(
            &actor.credential_id,
            ProvisioningCommand::Identity {
                operation_id: request_id.into(),
                alias: alias.into(),
                kind: IdentityKind::Human,
                display_name: None,
            },
        )? {
            ProvisioningOutcome::Identity { identity_id, .. } => self.identity(&identity_id),
            _ => Err(Error::storage()),
        }
    }
    pub fn identity(&self, id: &str) -> Result<Identity> {
        Ok(directory::lookup(&*self.connection()?, id)?.identity())
    }
    pub fn resolve(&self, actor: &Actor, address: &str) -> Result<Identity> {
        let actor = self.revalidate(&actor.credential_id)?;
        actor.require("resolve")?;
        let alias = address
            .strip_prefix("connect:")
            .and_then(|a| a.strip_suffix("@local"))
            .ok_or_else(|| Error::new("invalid-request", "Use connect:alias@local"))?;
        let c = self.connection()?;
        let identity = if let Some(index) = crate::operations::application::installed(&c) {
            let person = index.identities.resolve(alias)?;
            if person.revoked {
                return Err(Error::forbidden());
            }
            person.identity()
        } else {
            c.query_row(
                "SELECT id,alias,capabilities FROM identities WHERE alias=?1 AND revoked=0",
                [alias],
                identity_row,
            )
            .optional()
            .map_err(|_| Error::storage())?
            .ok_or_else(Error::forbidden)?
        };
        if !actor.permits_recipient(&identity.id) {
            return Err(Error::forbidden());
        };
        Ok(identity)
    }
    pub fn issue(
        &self,
        identity_id: &str,
        scope: Scope,
        expires_at: i64,
    ) -> Result<IssuedCredential> {
        let _authority = self.write_identity_authority(identity_id)?;
        let mut connection = self.connection()?;
        connection.bind_available_mutation_authority(self, &_authority)?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let issued = issue_on_connection(self, tx, identity_id, scope, expires_at, expires_at)?;
        direct::Directory::publish_local(self, &connection, identity_id, &issued)?;
        Ok(issued)
    }
    /// Local administration validates current authority inside the issuance transaction.
    pub fn issue_as(
        &self,
        actor: &Actor,
        identity_id: &str,
        scope: Scope,
        expires_at: i64,
    ) -> Result<IssuedCredential> {
        let _authority = self.write_identity_authority(identity_id)?;
        let mut connection = self.connection()?;
        connection.bind_available_mutation_authority(self, &_authority)?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let admin = actor_from_connection(&tx, &actor.credential_id)?;
        admin.require("admin")?;
        let credential = issue_on_connection(
            self,
            tx,
            identity_id,
            scope,
            expires_at,
            admin.expires_at.min(expires_at),
        )?;
        direct::Directory::publish_local(self, &connection, identity_id, &credential)?;
        Ok(credential)
    }

    /// Resolve verifier, current actor, key ownership, delegation and issuance
    /// from the same authorization snapshot. No credential material is retained.
    pub fn authenticate_metadata(&self, token: &str) -> Result<crate::CredentialMetadata> {
        let digest = bearer_digest(token)?;
        let owner = self.runtime_ownership.permit(&self.path)?;
        if let Some(binding) = owner.as_ref().and_then(|o| o.session_writer.get()) {
            if let Some(grant) = binding.direct.admit(self, &digest)? {
                grant.current_metadata(self)?;
                return Arc::try_unwrap(grant.metadata).map_err(|_| Error::storage());
            }
        }
        let connection = self.connection()?;
        crate::peer_credentials::metadata_for_verifier(&connection, &digest)
    }

    /// Capture the direct bearer and its exact loss dependencies during
    /// authentication. The grant stays on this invocation. Administration,
    /// enrollment and delegation retain their specialized revalidation.
    pub fn admit_http_credential(
        &self,
        token: &str,
    ) -> Result<(
        Arc<crate::CredentialMetadata>,
        Option<RuntimeHttpCredential>,
    )> {
        let owner = self.runtime_ownership.permit(&self.path)?;
        let digest = bearer_digest(token)?;
        if let Some(binding) = owner.as_ref().and_then(|o| o.session_writer.get()) {
            if let Some(grant) = binding.direct.admit(self, &digest)? {
                grant.current_metadata(self)?;
                // Enrolled clients still pass through the transport
                // and browser-origin guards on every invocation.
                if grant.metadata.enrollment.is_some() {
                    return Ok((grant.metadata, None));
                }
                return Ok((grant.metadata.clone(), Some(grant)));
            }
        }
        let seen = crate::authority_facts::Seen::begin(owner.clone());
        let mut metadata = {
            let c = self.connection()?;
            Arc::new(crate::peer_credentials::metadata_for_verifier(&c, &digest)?)
        };
        let Some(owner) = owner else {
            return Ok((metadata, None));
        };
        if metadata.user_authorization.is_some() || metadata.enrollment.is_some() {
            return Ok((metadata, None));
        }
        // Verify the read-to-pin interval. A writer overlapping the
        // verifier lookup may have retired the old credential generation.
        // Take one current read under its identity fence in that case.
        let actor = &metadata.actor;
        let scope =
            crate::AuthorityScope::identity(&actor.identity_id, crate::AuthorityMode::Read)?;
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let _held = self.acquire_authority(&[scope], &wait)?;
        if !seen.is_some_and(|seen| seen.holds()) {
            let c = self.try_connection_with_wait(&wait)?;
            let current = crate::peer_credentials::metadata_for_verifier(&c, &digest)?;
            if current.actor.identity_id != actor.identity_id
                || current.actor.credential_id != actor.credential_id
                || current.user_authorization.is_some()
                || current.enrollment.is_some()
            {
                return Err(Error::forbidden());
            }
            metadata = Arc::new(current);
        }
        let witness = crate::peer_authority::credential_witness::session_http(&owner, &metadata)?;
        let grant = RuntimeHttpCredential {
            metadata: metadata.clone(),
            witness,
        };
        wait.check()?;
        grant.current_metadata(self)?;
        Ok((metadata, Some(grant)))
    }

    pub fn authenticate(&self, token: &str) -> Result<Actor> {
        let digest = bearer_digest(token)?;
        let owner = self.runtime_ownership.permit(&self.path)?;
        if let Some(binding) = owner.as_ref().and_then(|o| o.session_writer.get()) {
            if let Some(grant) = binding.direct.admit(self, &digest)? {
                return Ok(grant.current_metadata(self)?.actor.clone());
            }
        }
        let connection = self.connection()?;
        lookup::for_verifier(&connection, &digest, now())
    }

    /// Inspect an existing installation credential without migrations, cleanup,
    /// journaling or artifact mutations. Intended for protected local installers;
    /// runtime operations must still revalidate inside their admission transaction.
    pub fn authenticate_file(path: &std::path::Path, token: &str) -> Result<Actor> {
        Ok(Self::inspect_file_credential(path, token)?.actor)
    }
    /// Read-only current operator admission for installation-owned secret storage.
    /// No migration, cleanup, credential issue or journal mutation is performed.
    pub fn authorize_secret_storage_file(path: &std::path::Path, token: &str) -> Result<String> {
        let metadata = Self::inspect_file_credential(path, token)?;
        metadata.actor.require("admin")?;
        Ok(metadata.installation_id)
    }
    pub fn revalidate(&self, credential_id: &str) -> Result<Actor> {
        let connection = self.connection()?;
        actor_from_connection(&connection, credential_id)
    }
    /// Exercise a live permission change on one existing credential in local fixtures.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn set_credential_operations_for_test(
        &self,
        admin: &Actor,
        identity: &str,
        credential: &str,
        operations: &[String],
    ) -> Result<()> {
        let proof = self.stable_authority(
            &crate::AuthorityWait::new(std::time::Duration::from_secs(2)),
            || {
                let c = self.connection()?;
                crate::user_delegation::write_scopes(&c, identity)
            },
        )?;
        let mut connection = self.connection_with_authority(&proof)?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let current = actor_from_connection(&tx, &admin.credential_id)?;
        current.require("admin")?;
        if let Some(grant) = grants::find(&tx, credential)? {
            if grant.identity != identity || grant.revoked {
                return Err(Error::forbidden());
            }
            grants::change_scope(self, tx, &grant, operations, current.expires_at)?;
            return direct::Directory::refresh_subject(&connection, identity);
        }
        if crate::operations::application::installed(&tx).is_some() {
            grants::change_bootstrap_scope(
                self,
                tx,
                identity,
                credential,
                operations,
                current.expires_at,
            )?;
            return direct::Directory::refresh_subject(&connection, identity);
        }
        let changed = tx
            .execute(
                "UPDATE main.credentials SET operations=?3 WHERE id=?1 AND identity_id=?2 AND revoked=0",
                params![
                    credential,
                    identity,
                    serde_json::to_string(operations).map_err(|_| Error::storage())?
                ],
            )
            .map_err(|_| Error::storage())?;
        if changed != 1 {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())?;
        direct::Directory::refresh_subject(&connection, identity)
    }

    pub fn revoke(&self, actor: &Actor, id: &str) -> Result<()> {
        let owner = self.credential_owner(id)?;
        let _authority = self.stable_authority(
            &crate::AuthorityWait::new(std::time::Duration::from_secs(2)),
            || {
                let c = self.connection()?;
                crate::user_delegation::write_scopes(&c, &owner)
            },
        )?;
        let mut connection = self.connection()?;
        connection.bind_available_mutation_authority(self, &_authority)?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let admin = actor_from_connection(&tx, &actor.credential_id)?;
        admin.require("admin")?;
        if let Some(grant) = grants::find(&tx, id)? {
            if grant.identity != owner {
                return Err(Error::forbidden());
            }
            grants::local_revoke(self, tx, &grant, admin.expires_at)?;
            return direct::Directory::retire(&connection, id);
        }
        if crate::operations::application::installed(&tx).is_some() {
            grants::revoke_bootstrap(self, tx, id, &owner, admin.expires_at)?;
            return direct::Directory::retire(&connection, id);
        }
        let changed = tx
            .execute("UPDATE main.credentials SET revoked=1 WHERE id=?1", [id])
            .map_err(|_| Error::storage())?;
        if changed != 1 {
            return Err(Error::forbidden());
        };
        tx.commit().map_err(|_| Error::storage())?;
        direct::Directory::retire(&connection, id)
    }
}
fn validate_alias(alias: &str) -> Result<()> {
    if alias.is_empty()
        || alias.len() > 64
        || !alias
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return Err(Error::new(
            "invalid-request",
            "Alias must be 1–64 lowercase ASCII letters, digits or hyphens",
        ));
    }
    Ok(())
}
fn create_identity_on_connection(
    connection: &rusqlite::Connection,
    alias: &str,
) -> Result<Identity> {
    let identity = Identity {
        id: uuid::Uuid::new_v4().to_string(),
        alias: alias.into(),
        capabilities: vec!["messaging".into()],
    };
    match connection.execute(
        "INSERT INTO main.identities(id,alias,capabilities) VALUES(?1,?2,?3)",
        params![
            identity.id,
            alias,
            serde_json::to_string(&identity.capabilities).map_err(|_| Error::storage())?
        ],
    ) {
        Ok(_) => Ok(identity),
        Err(rusqlite::Error::SqliteFailure(code, _))
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            Err(Error::new("conflict", "Alias already exists"))
        }
        Err(_) => Err(Error::storage()),
    }
}
fn identity_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Identity> {
    let capabilities: String = row.get(2)?;
    Ok(Identity {
        id: row.get(0)?,
        alias: row.get(1)?,
        capabilities: serde_json::from_str(&capabilities)
            .map_err(|_| rusqlite::Error::InvalidQuery)?,
    })
}

pub(crate) fn actor_from_connection(
    connection: &rusqlite::Connection,
    credential_id: &str,
) -> Result<Actor> {
    actor_from_connection_at(connection, credential_id, now())
}

pub(crate) fn actor_from_connection_at(
    connection: &rusqlite::Connection,
    credential_id: &str,
    timestamp: i64,
) -> Result<Actor> {
    lookup::for_id(connection, credential_id, timestamp)
}
pub(crate) fn base_actor_from_connection_at(
    connection: &rusqlite::Connection,
    credential_id: &str,
    timestamp: i64,
) -> Result<Actor> {
    lookup::base(connection, credential_id, timestamp)
}

pub(crate) mod lookup;

fn issue_on_connection(
    store: &Store,
    connection: rusqlite::Transaction<'_>,
    identity_id: &str,
    scope: Scope,
    expires_at: i64,
    until: i64,
) -> Result<IssuedCredential> {
    let installed = crate::operations::application::installed(&connection).is_some();
    if !installed && directory::lookup(&connection, identity_id)?.revoked {
        return Err(Error::forbidden());
    }
    if expires_at <= now() || expires_at > now() + 365 * 24 * 60 * 60 {
        return Err(Error::new(
            "invalid-request",
            "Credential expiry must be within the next 365 days",
        ));
    }
    if scope.operations.is_empty()
        || scope.operations.len() > MAX_CREDENTIAL_OPERATIONS
        || scope.recipients.len() > 128
    {
        return Err(Error::new("invalid-request", "Invalid credential scope"));
    }
    let issued = IssuedCredential {
        id: uuid::Uuid::new_v4().to_string(),
        token: random_secret(),
    };
    if installed {
        let grant = grants::Issued::prepare(
            &connection,
            &issued.id,
            identity_id,
            scope.clone(),
            now(),
            expires_at,
            &verifier(&issued.token),
        )?
        .ok_or_else(Error::storage)?;
        grants::local_issue(store, connection, grant, until)?;
        return Ok(issued);
    }
    directory::require_unmounted(&connection)?;
    connection.execute("INSERT INTO main.credentials(id,identity_id,verifier,operations,recipients,expires_at,issued_at) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![issued.id,identity_id,verifier(&issued.token),serde_json::to_string(&scope.operations).map_err(|_|Error::storage())?,serde_json::to_string(&scope.recipients).map_err(|_|Error::storage())?,expires_at,now()]).map_err(|_|Error::storage())?;
    connection.commit().map_err(|_| Error::storage())?;
    Ok(issued)
}
