//! Installed direct HTTP grants. Only lifecycle owners insert grants. A
//! request lookup cannot populate this directory or renew an expired grant.
//! Enrollment requires verified completion and an exact child witness.
//! Delegated credentials continue to require a live issuer chain.
use super::*;
use crate::{CredentialMetadata, InstallationOwnership, RuntimeCredentialWitness};
use rusqlite::{Connection, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::RwLock,
};

type Address = [u8; 32];
pub(super) fn key(digest: &str) -> Address {
    Sha256::new()
        .chain_update(b"connect/direct-issuer/v1")
        .chain_update(digest.as_bytes())
        .finalize()
        .into()
}
struct Grant {
    subject: String,
    credential: String,
    tenant: String,
    installation: String,
    principal: (i64, i64),
    operations: Vec<String>,
    recipients: Vec<String>,
    issued: i64,
    until: i64,
    generation: RuntimeCredentialWitness,
    authorization: Option<crate::UserAuthorization>,
    keys: HashMap<String, crate::peer_credentials::signing::SigningGrant>,
    enrollment: Option<Box<crate::EnrollmentCredentialBinding>>,
}
impl Grant {
    fn bind(owner: &Arc<InstallationOwnership>, metadata: CredentialMetadata) -> Result<Self> {
        if (metadata.user_authorization.is_some() && metadata.enrollment.is_some())
            || metadata
                .enrollment
                .as_ref()
                .is_some_and(|e| e.identity_id != metadata.actor.identity_id)
        {
            return Err(Error::forbidden());
        }
        let principal = metadata.durable_keys.ok_or_else(Error::storage)?;
        let generation = crate::peer_authority::credential_witness::session_http(owner, &metadata)?;
        let actor = metadata.actor;
        Ok(Self {
            credential: actor.credential_id,
            subject: actor.identity_id,
            tenant: metadata.tenant_id,
            installation: metadata.installation_id,
            principal,
            operations: actor.scope.operations,
            recipients: actor.scope.recipients,
            issued: metadata.issued_at,
            until: actor.expires_at,
            generation,
            enrollment: metadata.enrollment,
            authorization: metadata.user_authorization,
            keys: HashMap::new(),
        })
    }

    fn metadata(&self) -> CredentialMetadata {
        CredentialMetadata {
            actor: Actor {
                identity_id: self.subject.clone(),
                credential_id: self.credential.clone(),
                scope: Scope {
                    operations: self.operations.clone(),
                    recipients: self.recipients.clone(),
                },
                expires_at: self.until,
            },
            tenant_id: self.tenant.clone(),
            installation_id: self.installation.clone(),
            issued_at: self.issued,
            durable_keys: Some(self.principal),
            user_authorization: self.authorization.clone(),
            enrollment: self.enrollment.clone(),
        }
    }
    fn admit(&self, store: &Store, at: i64) -> Option<RuntimeHttpCredential> {
        if self.issued > at || self.until <= at || !self.generation.current_in(store) {
            return None;
        }
        Some(RuntimeHttpCredential {
            metadata: Arc::new(self.metadata()),
            witness: self.generation.clone(),
        })
    }
}
#[derive(Default)]
struct Active {
    grants: HashMap<Address, Grant>,
    ids: HashMap<String, Address>,
    subjects: HashMap<String, HashSet<Address>>,
    expires: BTreeMap<i64, HashSet<Address>>,
}

impl Active {
    fn remove(&mut self, address: &Address) {
        let Some(grant) = self.grants.remove(address) else {
            return;
        };
        self.ids.remove(&grant.credential);
        if let Some(keys) = self.subjects.get_mut(&grant.subject) {
            keys.remove(address);
            if keys.is_empty() {
                self.subjects.remove(&grant.subject);
            }
        }
        if let Some(keys) = self.expires.get_mut(&grant.until) {
            keys.remove(address);
            if keys.is_empty() {
                self.expires.remove(&grant.until);
            }
        }
    }

    fn expire(&mut self, at: i64) {
        while self
            .expires
            .first_key_value()
            .is_some_and(|(until, _)| *until <= at)
        {
            if let Some((_, entries)) = self.expires.pop_first() {
                for address in entries {
                    self.remove(&address);
                }
            }
        }
    }

    fn replace(
        &mut self,
        subject: Option<&str>,
        entries: Vec<(Address, Grant)>,
        at: i64,
    ) -> Result<()> {
        // Only the provisioned subject and grants whose deadlines elapsed
        // are visited. A revoke never waits for a later admission to prune it.
        self.expire(at);
        if let Some(keys) = subject.and_then(|s| self.subjects.remove(s)) {
            for address in keys {
                self.remove(&address);
            }
        }
        for (address, grant) in entries {
            if grant.until <= at || !grant.generation.current() {
                continue;
            }
            if self.grants.contains_key(&address) || self.ids.contains_key(&grant.credential) {
                return Err(Error::storage());
            }
            self.ids.insert(grant.credential.clone(), address);
            self.subjects
                .entry(grant.subject.clone())
                .or_default()
                .insert(address);
            self.expires.entry(grant.until).or_default().insert(address);
            self.grants.insert(address, grant);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Directory(RwLock<Active>);

pub(crate) struct SessionSignatures {
    pub(crate) entries: Vec<(CredentialMetadata, crate::PeerSigningKey)>,
    pub(crate) pins: Vec<RuntimeCredentialWitness>,
}
fn err<T>(_: T) -> Error {
    Error::storage()
}

/// Never expose a partially re-bound credential. The original admission
/// expires on the endpoint change even if the endpoint stays verified.
#[derive(Default)]
pub(crate) struct VerifyingEndpoint(
    Vec<(
        Address,
        String,
        crate::peer_authority::credential_witness::EndpointContinuity,
    )>,
);

impl Directory {
    pub(crate) fn verifying_endpoint(
        c: &Connection,
        subject: &str,
        endpoint: &str,
    ) -> Result<VerifyingEndpoint> {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
        let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
        let active = binding.direct.0.read().map_err(err)?;
        let mut retained = Vec::new();
        for address in active.subjects.get(subject).into_iter().flatten() {
            let grant = active.grants.get(address).ok_or_else(Error::storage)?;
            if grant
                .enrollment
                .as_ref()
                .is_some_and(|e| e.endpoint_id == endpoint)
            {
                if let Some(guard) = grant
                    .generation
                    .during_endpoint_verification(&owner, endpoint)?
                {
                    retained.push((*address, grant.credential.clone(), guard));
                }
            }
        }
        Ok(VerifyingEndpoint(retained))
    }

    pub(crate) fn verified_endpoint(
        c: &Connection,
        endpoint: &str,
        prepared: VerifyingEndpoint,
    ) -> Result<()> {
        if prepared.0.is_empty() {
            return Ok(());
        }
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
        let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
        let current = binding
            .originals
            .resources
            .endpoint(endpoint)?
            .ok_or_else(Error::storage)?;
        if !current.verified() {
            return Err(Error::storage());
        }
        let mut active = binding.direct.0.write().map_err(err)?;
        for (address, credential, guard) in prepared.0 {
            let Some(grant) = active.grants.get_mut(&address) else {
                continue;
            };
            let Some(enrolled) = &grant.enrollment else {
                continue;
            };
            if grant.credential != credential
                || enrolled.endpoint_id != endpoint
                || current.device.identity != grant.subject
                || current.device.tenant != grant.tenant
                || current.device.spec.id != enrolled.device_id
                || current.transport != enrolled.transport.endpoint_transport()
                || !grant.keys.contains_key(&enrolled.key_id)
            {
                continue;
            }
            let next =
                crate::peer_authority::credential_witness::session_http(&owner, &grant.metadata())?;
            // Bridge all non-endpoint pins across the commit. A crossing
            // revocation invalidates either this guard or the new grant.
            if guard.current() {
                grant.generation = next;
            }
        }
        Ok(())
    }

    /// Adding one signing binding cannot make a stale bearer current.
    pub(crate) fn bound_signing_key(c: &Connection, subject: &str, credential: &str) -> Result<()> {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
        let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
        let mut active = binding.direct.0.write().map_err(err)?;
        let Some(address) = active.ids.get(credential).copied() else {
            return Ok(());
        };
        let grant = active.grants.get_mut(&address).ok_or_else(Error::storage)?;
        if grant.subject != subject || grant.credential != credential {
            return Err(Error::storage());
        }
        if grant.generation.current() {
            let mut keys = HashMap::new();
            crate::peer_credentials::signing::attach_issued(
                &mut keys,
                &owner,
                &grant.metadata(),
                &binding.originals.resources,
            )?;
            grant.keys = keys;
        }
        Ok(())
    }

    pub(crate) fn activate(
        c: &mut Connection,
        owner: &Arc<InstallationOwnership>,
        originals: &crate::operations::application::Originals,
    ) -> Result<Self> {
        // Prevent a loss commit between observing an issuer and installing
        // its generation. No provisioning row is changed at activation.
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(err)?;
        let index = Self::default();
        index.provision(&tx, owner, None, originals)?;
        tx.commit().map_err(err)?;
        Ok(index)
    }

    fn provision(
        &self,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        subject: Option<&str>,
        originals: &crate::operations::application::Originals,
    ) -> Result<()> {
        let at = now();
        let mut entries = Vec::new();
        if match subject {
            None => true,
            Some(id) => originals.identities.has_bootstrap_identity(id)?,
        } {
            let filter = if subject.is_some() {
                "AND c.identity_id=?2"
            } else {
                ""
            };
            let query=format!("SELECT c.id,c.identity_id,c.operations,c.recipients,c.expires_at,
          c.issued_at,i.tenant_id,n.id,i.durable_tenant_k,i.durable_principal_k,c.verifier,e.id,d.issuer_credential_id
          FROM credentials c JOIN identities i ON i.id=c.identity_id
          LEFT JOIN client_enrollments e ON e.credential_id=c.id
          LEFT JOIN user_delegations d ON d.credential_id=c.id CROSS JOIN installation n
          WHERE n.singleton=1 AND c.revoked=0 AND i.revoked=0 AND c.expires_at>?1
          AND i.durable_tenant_k>0 AND i.durable_principal_k>0
          AND NOT EXISTS(SELECT 1 FROM client_enrollments parent WHERE parent.credential_id=d.issuer_credential_id) {filter}");
            let mut statement = c.prepare_cached(&query).map_err(err)?;
            let mut rows = match subject {
                None => statement.query([at]),
                Some(id) => statement.query(params![at, id]),
            }
            .map_err(err)?;
            while let Some(row) = rows.next().map_err(err)? {
                let actor = super::lookup::actor(row, at)?;
                let issued_at: i64 = row.get(5).map_err(err)?;
                if issued_at <= 0 || issued_at > at || issued_at >= actor.expires_at {
                    continue;
                }
                let principal = (row.get(8).map_err(err)?, row.get(9).map_err(err)?);
                // A credential linked to an expired, revoked or tombstoned
                // enrollment must never be installed as an ordinary bearer.
                let enrollment = match row.get::<_, Option<String>>(11).map_err(err)? {
                    Some(id) => match crate::enrollment::binding_by_id(c, id) {
                        Ok(binding) => Some(Box::new(binding)),
                        Err(e)
                            if matches!(
                                e.code.as_str(),
                                "forbidden" | "unauthorized" | "gone" | "conflict"
                            ) =>
                        {
                            continue
                        }
                        Err(e) => return Err(e),
                    },
                    None => None,
                };
                // Bind the child and the consenting issuer together. Changes to
                // either identity or credential invalidate the invocation witness.
                // Enrollment does not carry consent to issue a delegation.
                let user_authorization = if row.get::<_, Option<String>>(12).map_err(err)?.is_some()
                {
                    if enrollment.is_some() {
                        return Err(Error::storage());
                    }
                    match crate::user_delegation::revalidate(c, &actor, at) {
                        Ok(Some(grant)) => Some(grant),
                        Ok(None) => return Err(Error::storage()),
                        Err(e)
                            if matches!(
                                e.code.as_str(),
                                "forbidden" | "unauthorized" | "gone" | "conflict"
                            ) =>
                        {
                            continue
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    None
                };
                let metadata = CredentialMetadata {
                    actor,
                    issued_at,
                    durable_keys: Some(principal),
                    tenant_id: row.get(6).map_err(err)?,
                    installation_id: row.get(7).map_err(err)?,
                    user_authorization,
                    enrollment,
                };
                let address = key(&row.get::<_, String>(10).map_err(err)?);
                let mut grant = Grant::bind(owner, metadata)?;
                let meta = grant.metadata();
                crate::peer_credentials::signing::attach_issued(
                    &mut grant.keys,
                    owner,
                    &meta,
                    &originals.resources,
                )?;
                if let Some(binding) = &meta.enrollment {
                    if originals
                        .resources
                        .endpoint(&binding.endpoint_id)?
                        .is_some_and(|ep| ep.revoked || ep.device.revoked)
                        || !grant.keys.contains_key(&binding.key_id)
                    {
                        continue;
                    }
                }
                entries.push((address, grant));
            }
        }
        for issued in originals.credentials.active(subject, at)? {
            // Only the original tenant, installation and non-revoked parent
            // may restore a grant. This runs at activation or provisioning.
            let parent = originals.identities.get(&issued.identity)?;
            let mut meta = issued.metadata(at)?;
            if parent.tenant_id != issued.tenant
                || parent.keys != Some(issued.keys)
                || meta.installation_id != originals.identities.installation()?
            {
                return Err(Error::storage());
            }
            if parent.revoked {
                continue;
            }
            if let Some(consent) = &issued.consent {
                match consent.authorize(c, &originals.credentials, &issued, at) {
                    Ok(authorization) => meta.user_authorization = Some(authorization),
                    Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized" | "gone") => {
                        continue
                    }
                    Err(e) => return Err(e),
                }
            }
            let mut grant = Grant::bind(owner, meta)?;
            let meta = grant.metadata();
            crate::peer_credentials::signing::attach_issued(
                &mut grant.keys,
                owner,
                &meta,
                &originals.resources,
            )?;
            if let Some(binding) = &meta.enrollment {
                if !grant.keys.contains_key(&binding.key_id)
                    || originals
                        .resources
                        .endpoint(&binding.endpoint_id)?
                        .is_none_or(|e| {
                            e.revoked
                                || e.device.revoked
                                || e.device.identity != issued.identity
                                || e.device.tenant != issued.tenant
                                || e.device.spec.id != binding.device_id
                                || e.transport != binding.transport.endpoint_transport()
                        })
                {
                    continue;
                }
            }
            entries.push((issued.address, grant));
        }
        self.0
            .write()
            .map_err(err)?
            .replace(subject, entries, now())
    }

    /// The issuing transaction retains its subject fence until this publication.
    /// A new grant needs neither a subject-wide reload nor a ready notification.
    pub(crate) fn publish(
        store: &Store,
        _c: &Connection,
        digest: &str,
        metadata: CredentialMetadata,
    ) -> Result<()> {
        let owner = store.require_runtime_owner()?;
        let Some(binding) = owner.session_writer.get() else {
            return Ok(());
        };
        // Local provisioning can still precede principal allocation. Its
        // allocation event installs all of this subject's eligible grants.
        if metadata.durable_keys.is_none() {
            return Ok(());
        }
        let mut grant = Grant::bind(&owner, metadata)?;
        if let Some(enrollment) = &grant.enrollment {
            let metadata = grant.metadata();
            crate::peer_credentials::signing::attach_issued(
                &mut grant.keys,
                &owner,
                &metadata,
                &binding.originals.resources,
            )?;
            if !grant.keys.contains_key(&enrollment.key_id) {
                return Err(Error::forbidden());
            }
        }
        let mut active = binding.direct.0.write().map_err(err)?;
        active.replace(None, vec![(key(digest), grant)], now())
    }

    pub(super) fn publish_local(
        store: &Store,
        c: &Connection,
        id: &str,
        credential: &super::IssuedCredential,
    ) -> Result<()> {
        if let Some(issued) = super::grants::find(c, &credential.id)? {
            let digest = crate::verifier(&credential.token);
            if issued.identity != id
                || !issued.matches(&digest)
                || issued.consent.is_some()
                || issued.enrollment.is_some()
            {
                return Err(Error::storage());
            }
            return Self::publish(store, c, &digest, issued.metadata(now())?);
        }
        Self::refresh_subject(c, id)
    }
    pub(crate) fn refresh_subject(c: &Connection, id: &str) -> Result<()> {
        let Some(owner) = crate::authority_facts::active_owner(c) else {
            return Ok(());
        };
        let Some(binding) = owner.session_writer.get() else {
            return Ok(());
        };
        // Only the committed provisioning writer can insert grants. It
        // retains the subject's write authority through this publication.
        binding
            .direct
            .provision(c, &owner, Some(id), &binding.originals)
    }
    pub(crate) fn retire_subject(c: &Connection, subject: &str) -> Result<()> {
        let Some(owner) = crate::authority_facts::active_owner(c) else {
            return Ok(());
        };
        let Some(binding) = owner.session_writer.get() else {
            return Ok(());
        };
        let mut active = binding.direct.0.write().map_err(err)?;
        active.replace(Some(subject), Vec::new(), now())
    }

    pub(crate) fn retire(c: &Connection, credential: &str) -> Result<()> {
        let Some(owner) = crate::authority_facts::active_owner(c) else {
            return Ok(());
        };
        let Some(binding) = owner.session_writer.get() else {
            return Ok(());
        };
        let mut active = binding.direct.0.write().map_err(err)?;
        if let Some(address) = active.ids.get(credential).copied() {
            active.remove(&address);
        }
        active.expire(now());
        Ok(())
    }

    // Activation imports live bootstrap grants under their original generation.
    // An installed writer reads the same grant as a reader, even in IMMEDIATE.
    pub(crate) fn metadata(
        c: &Connection,
        credential: &str,
        at: i64,
    ) -> Result<Option<CredentialMetadata>> {
        let found = Self::admission(c, credential, at)?;
        if found.is_none()
            && crate::authority_facts::active_owner(c)
                .is_some_and(|owner| owner.session_writer.get().is_some())
        {
            // An absent or withdrawn grant must not be resurrected by a
            // pre-mount credential row on a published read.
            return Err(Error::unauthorized());
        }
        Ok(found)
    }

    /// Read-only admission before any writer changes. Never use this
    /// path to observe staged credential mutations.
    pub(crate) fn admission(
        c: &Connection,
        credential: &str,
        at: i64,
    ) -> Result<Option<CredentialMetadata>> {
        Self::current_grant(c, credential, at, |grant| Ok(grant.map(Grant::metadata)))
    }

    /// The actor has already been authenticated. Read only its tenant while
    /// holding the same generation check as admission. Do not clone scopes or
    /// reconstruct a delegated credential for each link in an operation chain.
    pub(crate) fn tenant(c: &Connection, actor: &Actor) -> Result<Option<String>> {
        let tenant = Self::current_grant(c, &actor.credential_id, now(), |grant| {
            let grant = grant.ok_or_else(Error::forbidden)?;
            if grant.subject != actor.identity_id || grant.credential != actor.credential_id {
                return Err(Error::forbidden());
            }
            Ok(Some(grant.tenant.clone()))
        })?;
        if tenant.is_none()
            && crate::authority_facts::active_owner(c)
                .is_some_and(|owner| owner.session_writer.get().is_some())
        {
            return Err(Error::forbidden());
        }
        Ok(tenant)
    }

    /// Leave the directory unreadable, as a panic under its lock would.
    #[cfg(test)]
    pub(crate) fn break_for_test(&self) {
        let broken = std::thread::scope(|s| {
            s.spawn(|| {
                let _held = self.0.write().unwrap();
                panic!("fixture: the grant directory is unreadable");
            })
            .join()
        });
        assert!(broken.is_err() && self.0.is_poisoned());
    }

    /// Counterexamples for a current physical reader. Only the mounted
    /// observation changes, never the grant issuer or the durable receipt.
    #[cfg(test)]
    pub(crate) fn restrict_for_test(c: &Connection, credential: &str, expire: bool) {
        let owner = crate::authority_facts::active_owner(c).unwrap();
        let binding = owner.session_writer.get().unwrap();
        let mut active = binding.direct.0.write().unwrap();
        let address = active.ids[credential];
        let grant = active.grants.get_mut(&address).unwrap();
        assert_eq!(grant.credential, credential);
        assert!(grant.until > now());
        if expire {
            let cutoff = now();
            let prior = std::mem::replace(&mut grant.until, cutoff);
            assert!(active.expires.get_mut(&prior).unwrap().remove(&address));
            active.expires.entry(cutoff).or_default().insert(address);
        } else {
            assert!(!grant.recipients.is_empty());
            grant.recipients.clear();
        }
    }

    fn current_grant<T>(
        c: &Connection,
        credential: &str,
        at: i64,
        project: impl FnOnce(Option<&Grant>) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let Some(owner) = crate::authority_facts::active_owner(c) else {
            return Ok(None);
        };
        let Some(binding) = owner.session_writer.get() else {
            return Ok(None);
        };
        let active = binding.direct.0.read().map_err(err)?;
        let Some(address) = active.ids.get(credential) else {
            return Ok(None);
        };
        let grant = active.grants.get(address).ok_or_else(Error::storage)?;
        let live = grant.issued <= at && grant.until > at && grant.generation.current();
        project(live.then_some(grant))
    }

    pub(crate) fn signed(
        c: &Connection,
        credential: &str,
        id: &str,
        algorithm: &str,
        device: Option<&crate::PeerDeviceClaim>,
    ) -> Result<Option<(CredentialMetadata, crate::PeerSigningKey)>> {
        // Once published, the directory owns both bootstrap and newly issued
        // bindings. A read transaction has the same current key requirement
        // as a standalone read. SQL is only available before installation.
        let Some(owner) = crate::authority_facts::active_owner(c) else {
            return Ok(None);
        };
        let Some(binding) = owner.session_writer.get() else {
            return Ok(None);
        };
        #[cfg(test)]
        SIGNED_BINDING_READS.set(SIGNED_BINDING_READS.get() + 1);
        let active = binding.direct.0.read().map_err(err)?;
        let address = active.ids.get(credential).ok_or_else(Error::unauthorized)?;
        let grant = active.grants.get(address).ok_or_else(Error::storage)?;
        let at = now();
        if grant.issued > at || grant.until <= at {
            return Err(Error::unauthorized());
        }
        if grant.credential != credential || !grant.generation.current() {
            return Err(Error::forbidden());
        }
        let key = grant.keys.get(id).ok_or_else(Error::forbidden)?;
        let metadata = grant.metadata();
        let verified = key.authorize(&metadata, id, algorithm, device)?;
        Ok(Some((metadata, verified)))
    }

    /// Resolve both halves of a credential refresh under the same read guard.
    /// Missing or stale installed bindings must fail both halves, even if
    /// the old provisioning rows still contain the original key.
    pub(crate) fn session_signatures(
        &self,
        request: &crate::PeerAuthorityRequest,
    ) -> Result<Option<SessionSignatures>> {
        if !(1..=2).contains(&request.credentials.len()) {
            return Err(Error::forbidden());
        }
        let active = self.0.read().map_err(err)?;
        let mut entries = Vec::with_capacity(request.credentials.len());
        let mut pins = Vec::with_capacity(request.credentials.len() * 2);
        let at = now();
        for id in &request.credentials {
            let address = active.ids.get(id).ok_or_else(Error::unauthorized)?;
            let grant = active.grants.get(address).ok_or_else(Error::storage)?;
            if grant.until <= at {
                return Err(Error::unauthorized());
            }
            if grant.credential != *id || grant.issued > at || !grant.generation.current() {
                return Err(Error::forbidden());
            }
            let key = grant
                .keys
                .get(&request.key_id)
                .ok_or_else(Error::forbidden)?;
            let meta = grant.metadata();
            let verified = key.authorize(
                &meta,
                &request.key_id,
                &request.algorithm,
                Some(&request.device),
            )?;
            pins.push(grant.generation.clone());
            pins.push(key.witness());
            entries.push((meta, verified));
        }
        Ok(Some(SessionSignatures { entries, pins }))
    }

    /// Identity verification may use any live binding to this exact key.
    /// The signed invocation still proves its own credential and Device.
    pub(crate) fn verification_key(
        &self,
        store: &Store,
        identity: &str,
        installation: &str,
        id: &str,
        algorithm: &str,
    ) -> Result<Option<crate::PeerSigningKey>> {
        let active = self.0.read().map_err(err)?;
        for address in active.subjects.get(identity).into_iter().flatten() {
            let grant = active.grants.get(address).ok_or_else(Error::storage)?;
            if grant.installation != installation || !grant.generation.current_in(store) {
                continue;
            }
            if let Some(key) = grant.keys.get(id) {
                if let Ok(verified) = key.authorize(&grant.metadata(), id, algorithm, None) {
                    return Ok(Some(verified));
                }
            }
        }
        Ok(None)
    }
    /// Resolve an already authenticated Session caller. Enrollment origin
    /// and transport checks stay at ingress. Never turn an ID into a bearer.
    /// Return the generation that supplied the metadata so a concurrent
    /// withdrawal cannot rebind the old scope to a newer generation.
    pub(crate) fn session_caller(
        &self,
        store: &Store,
        credential: &str,
    ) -> Result<(CredentialMetadata, RuntimeCredentialWitness)> {
        let active = self.0.read().map_err(err)?;
        // This is the installed directory. Only the absence of the
        // installation itself permits a standalone lookup.
        let address = active.ids.get(credential).ok_or_else(Error::unauthorized)?;
        let grant = active.grants.get(address).ok_or_else(Error::storage)?;
        let at = now();
        if grant.until <= at {
            return Err(Error::unauthorized());
        }
        if grant.credential != credential
            || grant.issued > at
            || !grant.generation.current_in(store)
        {
            return Err(Error::forbidden());
        }
        Ok((grant.metadata(), grant.generation.clone()))
    }

    pub(super) fn admit(&self, store: &Store, digest: &str) -> Result<RuntimeHttpCredential> {
        // Activation imports bootstrap, enrolled and delegated grants. A
        // retired or unknown address cannot be revived by its bootstrap row.
        let address = key(digest);
        let map = self.0.read().map_err(err)?;
        let grant = map.grants.get(&address).ok_or_else(Error::unauthorized)?;
        let issued = grant.admit(store, now());
        drop(map);
        if issued.is_none() {
            let mut map = self.0.write().map_err(err)?;
            if map
                .grants
                .get(&address)
                .is_some_and(|g| !g.generation.current())
            {
                map.remove(&address);
            }
        }
        issued.ok_or_else(Error::unauthorized)
    }
}

// Count exact mounted credential lookups, including denied bindings. A
// SQLite trace alone cannot detect a missing or duplicate Rust recheck.
#[cfg(test)]
thread_local! {
    pub(crate) static SIGNED_BINDING_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
