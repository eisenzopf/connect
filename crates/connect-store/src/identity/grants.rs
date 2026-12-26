//! Private credential facts. The bearer and its ordinary verifier never
//! enter a receipt. Only the domain-separated lookup address is persisted.
//! A scoped issue travels inside the signed provisioning decision. Local
//! grants and withdrawals have no public operation or delivery.
use super::*;
use crate::{operations::application, CredentialMetadata};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_CREDENTIAL_GRANT},
    Durable, MovementTransaction,
};
use rusqlite::Connection;
use std::{
    collections::{BTreeSet, HashMap},
    sync::RwLock,
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Issued {
    pub(crate) id: String,
    pub(crate) identity: String,
    pub(crate) tenant: String,
    pub(crate) keys: (i64, i64),
    installation: String,
    pub(super) address: [u8; 32],
    pub(crate) issued: i64,
    pub(crate) expires: i64,
    pub(crate) scope: Scope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) enrollment: Option<Box<crate::EnrollmentCredentialBinding>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) consent: Option<Box<crate::user_delegation::Consent>>,
    pub(crate) revoked: bool,
}
fn err<T>(_: T) -> Error {
    Error::storage()
}

impl Issued {
    pub(crate) fn prepare(
        c: &Connection,
        id: &str,
        identity: &str,
        scope: Scope,
        issued: i64,
        expires: i64,
        digest: &str,
    ) -> Result<Option<Self>> {
        let index = application::installed(c).ok_or_else(Error::storage)?;
        let owner = index.identities.get(identity)?;
        if owner.revoked {
            return Err(Error::forbidden());
        }
        let tenant = owner.tenant_id;
        let keys = owner.keys.ok_or_else(Error::storage)?;
        let installation = index.identities.installation()?;
        let grant = Self {
            id: id.into(),
            identity: identity.into(),
            tenant,
            keys,
            installation,
            issued,
            expires,
            address: direct::key(digest),
            scope,
            enrollment: None,
            consent: None,
            revoked: false,
        };
        grant.validate()?;
        Ok(Some(grant))
    }
    fn validate(&self) -> Result<()> {
        if self.id.is_empty()
            || self.identity.is_empty()
            || self.tenant.is_empty()
            || self.installation.is_empty()
            || self.keys.0 <= 0
            || self.keys.1 <= 0
            || self.issued <= 0
            || self.expires <= self.issued
            || self.expires - self.issued > 365 * 86400
            || self.scope.operations.is_empty()
            || self.scope.operations.len() > MAX_CREDENTIAL_OPERATIONS
            || self.scope.recipients.len() > 128
            || self.revoked
            || (self.enrollment.is_some() && self.consent.is_some())
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    pub(crate) fn matches(&self, digest: &str) -> bool {
        self.address == direct::key(digest)
    }
    pub(crate) fn metadata(&self, at: i64) -> Result<CredentialMetadata> {
        if self.revoked || self.issued > at || self.expires <= at {
            return Err(Error::unauthorized());
        }
        Ok(CredentialMetadata {
            actor: Actor {
                identity_id: self.identity.clone(),
                credential_id: self.id.clone(),
                scope: self.scope.clone(),
                expires_at: self.expires,
            },
            issued_at: self.issued,
            tenant_id: self.tenant.clone(),
            installation_id: self.installation.clone(),
            durable_keys: Some(self.keys),
            user_authorization: None,
            enrollment: self.enrollment.clone(),
        })
    }
}
#[derive(Default)]
struct State {
    withdrawn_identities: BTreeSet<String>,
    withdrawn_bootstrap: HashMap<String, String>,
    bootstrap_operations: HashMap<String, (String, (i64, i64), Vec<String>)>,
    ids: HashMap<String, Arc<Issued>>,
    subjects: HashMap<String, BTreeSet<String>>,
    delegated: HashMap<(String, String), String>,
    children: HashMap<String, BTreeSet<String>>,
}
#[derive(Default)]
pub(crate) struct Credentials(RwLock<State>);

impl Credentials {
    pub(crate) fn issue(&self, grant: Issued) -> Result<()> {
        grant.validate()?;
        let mut state = self.0.write().map_err(err)?;
        if state.ids.contains_key(&grant.id)
            || state.withdrawn_identities.contains(&grant.identity)
            || state.withdrawn_bootstrap.contains_key(&grant.id)
            || state.bootstrap_operations.contains_key(&grant.id)
        {
            return Err(Error::storage());
        }
        if let Some(consent) = &grant.consent {
            let operation = consent.request(&grant)?.operation_id;
            let key = (consent.user.clone(), operation);
            if state.delegated.contains_key(&key) {
                return Err(Error::storage());
            }
            state.delegated.insert(key, grant.id.clone());
            state
                .children
                .entry(consent.user.clone())
                .or_default()
                .insert(grant.identity.clone());
        }
        state
            .subjects
            .entry(grant.identity.clone())
            .or_default()
            .insert(grant.id.clone());
        state.ids.insert(grant.id.clone(), Arc::new(grant));
        Ok(())
    }
    pub(crate) fn delegation(&self, user: &str, operation: &str) -> Result<Option<Arc<Issued>>> {
        let s = self.0.read().map_err(err)?;
        s.delegated
            .get(&(user.into(), operation.into()))
            .map(|id| s.ids.get(id).cloned().ok_or_else(Error::storage))
            .transpose()
    }
    #[cfg(test)]
    pub(crate) fn count_for_test(&self) -> u64 {
        self.0.read().unwrap().ids.len() as u64
    }
    pub(crate) fn delegation_count(&self) -> Result<u64> {
        Ok(self.0.read().map_err(err)?.delegated.len() as u64)
    }
    pub(crate) fn delegated_subjects(&self, user: &str) -> Result<BTreeSet<String>> {
        Ok(self
            .0
            .read()
            .map_err(err)?
            .children
            .get(user)
            .cloned()
            .unwrap_or_default())
    }
    pub(crate) fn get(&self, id: &str) -> Result<Option<Arc<Issued>>> {
        Ok(self.0.read().map_err(err)?.ids.get(id).cloned())
    }
    pub(super) fn active(&self, identity: Option<&str>, at: i64) -> Result<Vec<Arc<Issued>>> {
        let state = self.0.read().map_err(err)?;
        let mut result = Vec::new();
        let mut add = |v: &Arc<Issued>| {
            if !v.revoked && v.expires > at && v.issued <= at {
                result.push(v.clone())
            }
        };
        if let Some(identity) = identity {
            for id in state.subjects.get(identity).into_iter().flatten() {
                add(state.ids.get(id).ok_or_else(Error::storage)?);
            }
        } else {
            state.ids.values().for_each(add);
        }
        Ok(result)
    }
    pub(crate) fn withdraw(&self, id: &str, identity: &str) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        let grant = state.ids.get_mut(id).ok_or_else(Error::storage)?;
        if grant.identity != identity {
            return Err(Error::storage());
        }
        Arc::make_mut(grant).revoked = true;
        Ok(())
    }
    /// Change only what the mounted owner observes of one grant. The issue
    /// fact stays as written. There is no command that narrows recipients
    /// or moves an expiry, so a fixture cannot use a real one.
    #[cfg(feature = "test-support")]
    pub(crate) fn observe_for_test(
        &self,
        id: &str,
        identity: &str,
        scope: Option<Scope>,
        expires: Option<i64>,
    ) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        let grant = state.ids.get_mut(id).ok_or_else(Error::storage)?;
        if grant.identity != identity {
            return Err(Error::forbidden());
        }
        let grant = Arc::make_mut(grant);
        grant.scope = scope.unwrap_or_else(|| grant.scope.clone());
        grant.expires = expires.unwrap_or(grant.expires);
        Ok(())
    }
    pub(crate) fn withdraw_bootstrap(&self, id: &str, identity: &str) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        if id.is_empty()
            || identity.is_empty()
            || state.ids.contains_key(id)
            || state
                .withdrawn_bootstrap
                .get(id)
                .is_some_and(|parent| parent != identity)
        {
            return Err(Error::storage());
        }
        state.withdrawn_bootstrap.insert(id.into(), identity.into());
        Ok(())
    }
    pub(crate) fn bootstrap_operations(
        &self,
        identity: &str,
        credential: &str,
    ) -> Result<Option<String>> {
        let state = self.0.read().map_err(err)?;
        let Some((owner, _, operations)) = state.bootstrap_operations.get(credential) else {
            return Ok(None);
        };
        if owner != identity {
            return Err(Error::storage());
        }
        serde_json::to_string(operations).map(Some).map_err(err)
    }
    pub(crate) fn withdrawn(&self, identity: &str, credential: Option<&str>) -> Result<bool> {
        let state = self.0.read().map_err(err)?;
        Ok(state.withdrawn_identities.contains(identity)
            || credential.is_some_and(|id| state.withdrawn_bootstrap.contains_key(id)))
    }
    pub(crate) fn withdraw_identity(&self, identity: &str) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        state.withdrawn_identities.insert(identity.to_owned());
        if let Some(ids) = state.subjects.remove(identity) {
            for id in ids {
                Arc::make_mut(state.ids.get_mut(&id).ok_or_else(Error::storage)?).revoked = true;
            }
        }
        Ok(())
    }
}
pub(crate) fn recover(
    index: &application::Originals,
    writer: &Durable,
    entry: &Entry,
) -> Result<()> {
    let envelope = decode(entry)?;
    if envelope.seal != envelope.change.sign(writer)? {
        return Err(Error::storage());
    }
    envelope.change.install(index)
}

/// Unexpired, unrevoked grants the installed owner holds for one identity.
#[cfg(test)]
pub(crate) fn active_for_test(c: &Connection, identity: &str) -> usize {
    crate::operations::application::installed(c)
        .unwrap()
        .credentials
        .active(Some(identity), crate::now())
        .unwrap()
        .len()
}
pub(crate) fn find(c: &Connection, id: &str) -> Result<Option<Arc<Issued>>> {
    let Some(index) = application::installed(c) else {
        return Ok(None);
    };
    index.credentials.get(id)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Change {
    Issue(Issued),
    Attempt {
        enrollment: String,
        keys: (i64, i64),
        attempt: u32,
        at: i64,
    },
    BootstrapWithdrawal {
        credential: String,
        identity: String,
        keys: (i64, i64),
        at: i64,
    },
    Scope {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bootstrap_identity: Option<String>,
        credential: String,
        keys: (i64, i64),
        operations: Vec<String>,
        at: i64,
        change: String,
    },
    Revoke {
        credential: String,
        identity: String,
        keys: (i64, i64),
        at: i64,
    },
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Sealed {
    change: Change,
    seal: [u8; 32],
}
impl Change {
    fn sign(&self, writer: &Durable) -> Result<[u8; 32]> {
        let data = serde_json::to_vec(&("private-credential/v1", self)).map_err(err)?;
        Ok(writer.ids().close_witness(&writer.installation_id(), &data))
    }
    fn fact(&self, seal: [u8; 32], body: Vec<u8>) -> Result<Fact> {
        let (id, (tenant, principal), at, revision) = match self {
            Self::Issue(grant) => {
                grant.validate()?;
                (&grant.id, grant.keys, grant.issued, 1)
            }
            Self::Attempt {
                enrollment,
                keys,
                attempt,
                at,
            } => {
                if enrollment.is_empty()
                    || !(1..5).contains(attempt)
                    || *at <= 0
                    || keys.0 <= 0
                    || keys.1 <= 0
                {
                    return Err(Error::storage());
                }
                (enrollment, *keys, *at, i64::from(*attempt))
            }
            Self::Scope {
                bootstrap_identity,
                change,
                credential,
                keys,
                operations,
                at,
            } => {
                if change.is_empty()
                    || bootstrap_identity.as_ref().is_some_and(String::is_empty)
                    || credential.is_empty()
                    || operations.len() > MAX_CREDENTIAL_OPERATIONS
                    || *at <= 0
                    || keys.0 <= 0
                    || keys.1 <= 0
                {
                    return Err(Error::storage());
                }
                (change, *keys, *at, 1)
            }
            Self::BootstrapWithdrawal {
                credential,
                identity,
                keys,
                at,
            }
            | Self::Revoke {
                credential,
                identity,
                keys,
                at,
            } => {
                if identity.is_empty()
                    || credential.is_empty()
                    || *at <= 0
                    || keys.0 <= 0
                    || keys.1 <= 0
                {
                    return Err(Error::storage());
                }
                (credential, *keys, *at, 2)
            }
        };
        Ok(Fact {
            tenant_k: tenant,
            actor_k: principal,
            conversation_k: None,
            session_k: None,
            subject_kind: SUBJECT_CREDENTIAL_GRANT,
            subject_k: session_address(tenant, principal, id),
            revision: Some(revision),
            occurred_ms: at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!("grant_{revision}_{id}"),
                digest: seal,
            },
            body,
            deliveries: vec![],
        })
    }
    fn install(self, originals: &application::Originals) -> Result<()> {
        let index = &originals.credentials;
        match self {
            Self::Issue(v) if v.enrollment.is_none() => index.issue(v),
            Self::Issue(_) => Err(Error::storage()),
            Self::Attempt {
                enrollment,
                keys,
                attempt,
                ..
            } => originals
                .enrollment_rows
                .attempt(&enrollment, keys, attempt),
            Self::Scope {
                bootstrap_identity,
                credential,
                keys,
                operations,
                ..
            } => {
                let mut state = index.0.write().map_err(err)?;
                if let Some(identity) = bootstrap_identity {
                    if state.ids.contains_key(&credential)
                        || state.withdrawn_identities.contains(&identity)
                        || state.withdrawn_bootstrap.contains_key(&credential)
                        || state
                            .bootstrap_operations
                            .get(&credential)
                            .is_some_and(|(owner, issued, _)| owner != &identity || *issued != keys)
                    {
                        return Err(Error::storage());
                    }
                    state
                        .bootstrap_operations
                        .insert(credential, (identity, keys, operations));
                    return Ok(());
                }
                let grant = state.ids.get_mut(&credential).ok_or_else(Error::storage)?;
                if grant.keys != keys || grant.revoked {
                    return Err(Error::storage());
                }
                Arc::make_mut(grant).scope.operations = operations;
                Ok(())
            }
            Self::BootstrapWithdrawal {
                credential,
                identity,
                ..
            } => index.withdraw_bootstrap(&credential, &identity),
            Self::Revoke {
                credential,
                identity,
                keys,
                ..
            } => {
                let previous = index.get(&credential)?.ok_or_else(Error::storage)?;
                if previous.keys != keys || previous.revoked {
                    return Err(Error::storage());
                }
                index.withdraw(&credential, &identity)
            }
        }
    }
    fn commit(self, store: &Store, tx: rusqlite::Transaction<'_>, until: i64) -> Result<()> {
        let owner = store.require_runtime_owner()?;
        let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
        let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
        let envelope = Sealed {
            seal: self.sign(&writer)?,
            change: self,
        };
        let fact = envelope
            .change
            .fact(envelope.seal, serde_json::to_vec(&envelope).map_err(err)?)?;
        let tx = MovementTransaction::new(tx);
        writer.append_application(&tx, &fact).map_err(err)?;
        if !owner.current() || until <= now() {
            return Err(Error::unauthorized());
        }
        tx.commit().map_err(err)?;
        envelope.change.install(&bound.originals)
    }
}
fn decode(entry: &Entry) -> Result<Sealed> {
    let value: Sealed = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if value.change.fact(value.seal, entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(value)
}
impl Store {
    pub fn check_credential_grant(entry: &Entry) -> Result<()> {
        decode(entry).map(drop)
    }
}
pub(crate) fn local_issue(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    grant: Issued,
    until: i64,
) -> Result<()> {
    Change::Issue(grant).commit(store, tx, until)
}
pub(super) fn local_revoke(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    grant: &Issued,
    until: i64,
) -> Result<()> {
    if grant.revoked {
        return Ok(());
    }
    store
        .authority_writer_boundary
        .stage_credential_revoke(&grant.id)?;
    Change::Revoke {
        credential: grant.id.clone(),
        identity: grant.identity.clone(),
        keys: grant.keys,
        at: now(),
    }
    .commit(store, tx, until)
}

/// Historical identity only. A revoked grant remains attributable. This is
/// deliberately separate from every current admission check.
pub(crate) fn owner(c: &Connection, id: &str) -> Result<Option<String>> {
    if let Some(grant) = find(c, id)? {
        return Ok(Some(grant.identity.clone()));
    }
    c.query_row(
        "SELECT identity_id FROM credentials WHERE id=?1",
        [id],
        |r| r.get(0),
    )
    .optional()
    .map_err(err)
}

pub(crate) fn failed_attempt(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    keys: (i64, i64),
    attempt: u32,
    until: i64,
) -> Result<()> {
    Change::Attempt {
        enrollment: id.into(),
        keys,
        attempt,
        at: now(),
    }
    .commit(store, tx, until)
}
#[cfg(any(test, feature = "test-support"))]
pub(super) fn change_scope(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    grant: &Issued,
    operations: &[String],
    until: i64,
) -> Result<()> {
    store
        .authority_writer_boundary
        .stage_credential_operations(&grant.id, &grant.scope.operations, operations)?;
    Change::Scope {
        bootstrap_identity: None,
        change: uuid::Uuid::new_v4().to_string(),
        credential: grant.id.clone(),
        keys: grant.keys,
        operations: operations.to_vec(),
        at: now(),
    }
    .commit(store, tx, until)
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn change_bootstrap_scope(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    identity: &str,
    credential: &str,
    operations: &[String],
    until: i64,
) -> Result<()> {
    let prior = actor_from_connection(&tx, credential)?;
    if prior.identity_id != identity {
        return Err(Error::forbidden());
    }
    let keys = tx
        .query_row(
            "SELECT durable_tenant_k,durable_principal_k FROM identities WHERE id=?1 AND revoked=0",
            [identity],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(err)?;
    store
        .authority_writer_boundary
        .stage_credential_operations(credential, &prior.scope.operations, operations)?;
    Change::Scope {
        bootstrap_identity: Some(identity.into()),
        change: uuid::Uuid::new_v4().to_string(),
        credential: credential.into(),
        keys,
        operations: operations.to_vec(),
        at: now(),
    }
    .commit(store, tx, until.min(prior.expires_at))
}

pub(super) fn revoke_bootstrap(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    identity: &str,
    until: i64,
) -> Result<()> {
    let originals = application::installed(&tx).ok_or_else(Error::storage)?;
    if originals.credentials.withdrawn(identity, Some(id))? {
        return Ok(());
    }
    let (revoked, tenant, principal): (bool, i64, i64) = tx
        .query_row(
            "SELECT c.revoked,i.durable_tenant_k,i.durable_principal_k FROM credentials c
         JOIN identities i ON i.id=c.identity_id WHERE c.id=?1 AND c.identity_id=?2",
            params![id, identity],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(err)?;
    if revoked {
        return Ok(());
    }
    store
        .authority_writer_boundary
        .stage_credential_revoke(id)?;
    Change::BootstrapWithdrawal {
        credential: id.into(),
        identity: identity.into(),
        keys: (tenant, principal),
        at: now(),
    }
    .commit(store, tx, until)
}

/// Off-line installers have no active issuer directory. An unauthenticated
/// journal row can only withhold access. Only authenticated replay grants it.
pub(crate) fn require_bootstrap_live(
    c: &Connection,
    actor: &Actor,
    journal_present: Option<bool>,
) -> Result<()> {
    let withdrawn = if let Some(index) = crate::enrollment::journal::index(c) {
        index
            .credentials
            .withdrawn(&actor.identity_id, Some(&actor.credential_id))?
    } else {
        let exists = match journal_present {
            Some(present) => present,
            None => c.query_row(
                "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='durable_journal_facts')",
                [],
                |r| r.get(0),
            )
            .map_err(err)?,
        };
        if !exists {
            return Ok(());
        }
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM main.durable_journal_facts WHERE subject_kind IN (?1,?2)
            AND (json_extract(CAST(body AS TEXT),'$.change.BootstrapWithdrawal.credential')=?3 OR
                json_extract(CAST(body AS TEXT),'$.change.Scope.credential')=?3 OR
                (json_extract(CAST(body AS TEXT),'$.decision.kind')='credential.revoke' AND
                 json_extract(CAST(body AS TEXT),'$.decision.outcome.credential_id')=?3) OR
                (json_extract(CAST(body AS TEXT),'$.decision.kind')='identity.revoke' AND
                 json_extract(CAST(body AS TEXT),'$.decision.outcome.identity_id')=?4)))",
            params![
                SUBJECT_CREDENTIAL_GRANT,
                connect_durable::session_journal::SUBJECT_PROVISIONING,
                actor.credential_id,
                actor.identity_id
            ],
            |r| r.get::<_, bool>(0),
        )
        .map_err(err)?
    };
    if withdrawn {
        Err(Error::unauthorized())
    } else {
        Ok(())
    }
}

pub(super) fn inspect(
    entry: &Entry,
    verifier: &connect_durable::InstallationVerifier,
    index: &application::Originals,
) -> Result<()> {
    let env = decode(entry)?;
    let bytes = serde_json::to_vec(&("private-credential/v1", &env.change)).map_err(err)?;
    if !verifier.verify(&bytes, &env.seal) {
        return Err(Error::storage());
    }
    // Enrollment attempts cannot create or update a direct bearer.
    if matches!(&env.change, Change::Attempt { .. }) {
        return Ok(());
    }
    env.change.install(index)
}
