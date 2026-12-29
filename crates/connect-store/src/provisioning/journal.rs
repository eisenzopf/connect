//! Private administration decisions. The journal carries the canonical
//! digest, outcome and signed private resource facts, including verification
//! keys and domain-separated grant addresses. It excludes all bearers.
use super::*;
use crate::identity::directory::Person;
use crate::operations::application::{self, Original, Originals};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_PROVISIONING},
    Durable, MovementTransaction,
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    tenant: String,
    tenant_key: i64,
    principal: i64,
    owner: String,
    id: String,
    kind: String,
    digest: [u8; 32],
    at: i64,
    outcome: ProvisioningOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    grants: Option<crate::membership::journal::AdminGrant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    issued: Option<crate::identity::grants::Issued>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resource: Option<super::resources::Change>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    person: Option<Person>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    decision: Decision,
    witness: [u8; 32],
}
fn err<T>(_: T) -> Error {
    Error::storage()
}
#[derive(Clone, Copy)]
pub(crate) struct IdentityRevocation<'a> {
    pub(crate) tenant: &'a str,
    pub(crate) identity: &'a str,
    pub(crate) at: i64,
    pub(crate) correlated: bool,
}
impl Decision {
    fn sign(&self, writer: &Durable) -> Result<[u8; 32]> {
        let encoded = serde_json::to_vec(&("provisioning/v1", self)).map_err(err)?;
        Ok(writer
            .ids()
            .close_witness(&writer.installation_id(), &encoded))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let binding = self
            .person
            .as_ref()
            .map(|p| -> Result<i64> {
                let (tenant, principal) = p.keys.ok_or_else(Error::storage)?;
                let local = matches!(self.kind.as_str(), "identity.bind" | "identity.local");
                if tenant != self.tenant_key
                    || p.tenant_id != self.tenant
                    || p.outcome()? != self.outcome
                    || principal <= 0
                    || p.revoked
                    || self.resource.is_some()
                    || self.issued.is_some()
                    || self.grants.is_some()
                    || self.binding.is_some()
                    || (!local && self.kind != "identity.provision")
                    || local != (self.principal == principal)
                    || local
                        && (self.owner != p.id
                            || self.id != format!("identity_binding_{principal}"))
                {
                    return Err(Error::storage());
                }
                Ok(principal)
            })
            .transpose()?;
        Ok(Fact {
            tenant_k: self.tenant_key,
            actor_k: self.principal,
            conversation_k: None,
            session_k: None,
            subject_kind: SUBJECT_PROVISIONING,
            subject_k: binding
                .unwrap_or_else(|| session_address(self.tenant_key, self.principal, &self.id)),
            revision: Some(if binding.is_some() { 3 } else { 1 }),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: self.id.clone(),
                digest: self.digest,
            },
            body,
            deliveries: vec![],
        })
    }
    /// Only the sealed identity.revoke original may withdraw its
    /// memberships. Its grant list shares one mutation and receipt.
    fn revocation(&self, actor: &str, fact: &Fact) -> Result<Option<IdentityRevocation<'_>>> {
        if self.kind != "identity.revoke" {
            return Ok(None);
        }
        let ProvisioningOutcome::Identity {
            identity_id,
            revoked: true,
            ..
        } = &self.outcome
        else {
            return Err(Error::storage());
        };
        let correlated = self.owner == actor
            && fact.subject_kind == SUBJECT_PROVISIONING
            && fact.tenant_k == self.tenant_key
            && fact.actor_k == self.principal
            && fact.subject_k == session_address(self.tenant_key, self.principal, &self.id)
            && self.at.checked_mul(1000) == Some(fact.occurred_ms)
            && matches!(&fact.phase, Phase::Immediate { mutation_id, digest }
                if mutation_id == &self.id && !mutation_id.is_empty() && *digest == self.digest);
        Ok(Some(IdentityRevocation {
            tenant: &self.tenant,
            identity: identity_id,
            at: self.at,
            correlated,
        }))
    }
    fn publish_identity(&self, index: &crate::identity::directory::Directory) -> Result<()> {
        if let Some(person) = &self.person {
            if self.kind == "identity.provision" {
                let owner = index.get(&self.owner)?;
                if owner.revoked
                    || owner.tenant_id != self.tenant
                    || owner.keys != Some((self.tenant_key, self.principal))
                {
                    return Err(Error::storage());
                }
            }
            index.install(person.clone(), self.kind == "identity.bind")?;
        }
        if let ProvisioningOutcome::Identity {
            identity_id,
            revision,
            revoked: true,
            ..
        } = &self.outcome
        {
            index.withdraw(identity_id, *revision)?;
        }
        Ok(())
    }
    fn install(self, index: &Originals, replay: bool) -> Result<()> {
        if !replay {
            self.publish_identity(&index.identities)?;
        }
        if self.person.is_some() && self.kind != "identity.provision" {
            return Ok(());
        }
        if let Some(change) = self.resource {
            if self.issued.is_some() || self.binding.is_some() {
                return Err(Error::storage());
            }
            index.resources.install(change, &self.outcome)?;
        }
        if let Some(grant) = self.issued {
            if grant.enrollment.is_some()
                || grant.consent.is_some()
                || self.kind != "credential.issue"
                || grant.tenant != self.tenant
                || grant.issued != self.at
                || !matches!(&self.outcome, ProvisioningOutcome::Credential{credential_id,identity_id,expires_at,revoked:false}
                   if credential_id==&grant.id && identity_id==&grant.identity && *expires_at==grant.expires)
            {
                return Err(Error::storage());
            }
            index.credentials.issue(grant)?;
        }
        match &self.outcome {
            ProvisioningOutcome::Credential {
                credential_id,
                identity_id,
                revoked: true,
                ..
            } => {
                if index.credentials.get(credential_id)?.is_some() {
                    index.credentials.withdraw(credential_id, identity_id)?;
                } else {
                    index
                        .credentials
                        .withdraw_bootstrap(credential_id, identity_id)?;
                }
            }
            ProvisioningOutcome::Identity {
                identity_id,
                revoked: true,
                ..
            } => {
                index.credentials.withdraw_identity(identity_id)?;
                index.resources.withdraw_identity(identity_id)?;
            }
            _ => {}
        }
        if let Some(credential) = self.binding {
            let ProvisioningOutcome::SigningKey {
                key_id,
                revoked: false,
                ..
            } = &self.outcome
            else {
                return Err(Error::storage());
            };
            if self.kind != "signing-key.enroll" {
                return Err(Error::storage());
            }
            index
                .resources
                .bind_existing(key_id.clone(), credential.clone())?;
            index.signing.insert(key_id.clone(), credential)?;
        }
        index.install(Original {
            tenant: self.tenant,
            owner: self.owner,
            id: self.id,
            command: self.kind,
            digest: hex::encode(self.digest),
            conversation: None,
            at: self.at,
            result: Some(serde_json::to_value(self.outcome).map_err(err)?),
            receipt: None,
        })
    }
}
fn decode(entry: &Entry) -> Result<Envelope> {
    let value: Envelope = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if value.decision.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(value)
}
impl Store {
    pub fn check_provisioning_entry(entry: &Entry) -> Result<()> {
        if crate::enrollment::journal::matches(entry) {
            return crate::enrollment::journal::check(entry);
        }
        decode(entry).map(|_| ())
    }
}
pub(crate) fn grants(
    entry: &Entry,
    writer: &Durable,
) -> Result<Option<crate::membership::journal::AdminGrant>> {
    if crate::enrollment::journal::matches(entry) {
        crate::enrollment::journal::verify(writer, entry)?;
        return Ok(None);
    }
    let v = decode(entry)?;
    if v.witness != v.decision.sign(writer)? {
        return Err(Error::storage());
    }
    Ok(v.decision.grants)
}
pub(crate) fn fold(writer: &Durable, entry: &Entry, index: &Originals) -> Result<()> {
    let v = decode(entry)?;
    if v.witness != v.decision.sign(writer)? {
        return Err(Error::storage());
    }
    v.decision.install(index, true)
}
pub(super) fn replay(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    command: &ProvisioningCommand,
    digest: &str,
) -> Result<Option<ProvisioningOutcome>> {
    let Some(name) = application::find(c, tenant, &actor.identity_id, command.operation_id())?
    else {
        return Ok(None);
    };
    let original = application::get(c, &name)?.ok_or_else(Error::storage)?;
    if original.receipt.is_some()
        || original.digest != digest
        || original.command != command.command_type()
    {
        return Err(conflict());
    }
    let result = original.result.as_ref().ok_or_else(Error::storage)?;
    authorize_outcome(
        c,
        actor,
        tenant,
        serde_json::from_value(result.clone()).map_err(err)?,
    )
    .map(Some)
}
pub(super) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    actor: &Actor,
    tenant: &str,
    command: &ProvisioningCommand,
    digest: &str,
    outcome: &ProvisioningOutcome,
    resource: Option<super::resources::Change>,
    person: Option<Person>,
) -> Result<()> {
    let at = now();
    let grants = crate::membership::journal::AdminGrant::prepare(&tx, command, outcome, at)?;
    let mut decision = decision(
        &tx,
        actor,
        tenant,
        command.operation_id(),
        command.command_type(),
        digest,
        at,
        outcome.clone(),
        grants,
    )?;
    decision.resource = resource;
    decision.person = person;
    let mut until = actor.expires_at;
    if let ProvisioningCommand::SigningKey {
        key_id,
        credential_id,
        identity_id,
        expires_at,
        ..
    } = command
    {
        let target = crate::identity::actor_from_connection(&tx, credential_id)?;
        if &target.identity_id != identity_id {
            return Err(Error::forbidden());
        }
        let credential_until = target.expires_at;
        let present = decision.resource.is_some()
            || tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM issued_signing_bindings
            WHERE credential_id=?1 AND key_id=?2)",
                    params![credential_id, key_id],
                    |r| r.get::<_, bool>(0),
                )
                .map_err(err)?;
        until = until.min(credential_until).min(*expires_at);
        if !present {
            decision.binding = Some(credential_id.clone());
        }
    }
    append(store, tx, actor, decision, until)
}

/// Scoped issuance uses the private provisioning subject and the same
/// operation namespace. Neither bearer nor verifier belongs in a receipt.
pub(crate) fn issue(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    actor: &Actor,
    tenant: &str,
    request: &connect_protocol::credential_issuance::CredentialIssueRequest,
    digest: &str,
    child: &str,
    issued: i64,
    grant: Option<crate::identity::grants::Issued>,
) -> Result<()> {
    let outcome = ProvisioningOutcome::Credential {
        credential_id: child.into(),
        identity_id: request.identity_id.clone(),
        expires_at: request.expires_at,
        revoked: false,
    };
    let mut decision = decision(
        &tx,
        actor,
        tenant,
        &request.operation_id,
        "credential.issue",
        digest,
        issued,
        outcome,
        None,
    )?;
    decision.issued = grant;
    append(
        store,
        tx,
        actor,
        decision,
        request.expires_at.min(actor.expires_at),
    )
}

fn decision(
    tx: &Connection,
    actor: &Actor,
    tenant: &str,
    id: &str,
    kind: &str,
    digest: &str,
    at: i64,
    outcome: ProvisioningOutcome,
    grants: Option<crate::membership::journal::AdminGrant>,
) -> Result<Decision> {
    let (tenant_key, principal) = crate::identity::directory::keys(tx, &actor.identity_id, tenant)?;
    Ok(Decision {
        grants,
        tenant: tenant.into(),
        tenant_key,
        principal,
        owner: actor.identity_id.clone(),
        id: id.into(),
        kind: kind.into(),
        digest: hex::decode(digest).map_err(err)?.try_into().map_err(err)?,
        at,
        outcome,
        binding: None,
        issued: None,
        resource: None,
        person: None,
    })
}

fn append(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    actor: &Actor,
    decision: Decision,
    until: i64,
) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
    let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
    let env = Envelope {
        witness: decision.sign(&writer)?,
        decision,
    };
    let fact = env.decision.fact(serde_json::to_vec(&env).map_err(err)?)?;
    if let Some(grants) = &env.decision.grants {
        grants.stage(
            store,
            &bound.grants,
            env.decision.revocation(&actor.identity_id, &fact)?,
        )?;
    }
    let tx = MovementTransaction::new(tx);
    let debit = store.reserve_application_receipt(&tx)?;
    writer.append_application(&tx, &fact).map_err(|e| match e {
        connect_durable::Error::Conflict(_) => conflict(),
        _ => Error::storage(),
    })?;
    if until <= now() || actor.identity_id != env.decision.owner || !owner.current() {
        return Err(Error::unauthorized());
    }
    tx.commit().map_err(err)?;
    debit.committed();
    if let Some(grants) = &env.decision.grants {
        grants.publish(&bound.grants)?;
    }
    env.decision.install(&bound.originals, false)
}

/// Internal bootstrap assignments have no user operation, delivery or
/// receipt debit. One immutable fact publishes the alias and numeric owner.
/// Caller holds either installation activation or the alias writer lock.
pub(crate) fn register(
    tx: rusqlite::Transaction<'_>,
    writer: &Durable,
    owner: &crate::InstallationOwnership,
    index: &crate::identity::directory::Directory,
    person: Person,
    existing: bool,
) -> Result<()> {
    let (tenant_key, principal) = person.keys.ok_or_else(Error::storage)?;
    let decision = Decision {
        tenant: person.tenant_id.clone(),
        tenant_key,
        principal,
        owner: person.id.clone(),
        id: format!("identity_binding_{principal}"),
        kind: if existing {
            "identity.bind"
        } else {
            "identity.local"
        }
        .into(),
        digest: Sha256::digest(serde_json::to_vec(&("identity-binding/v1", &person)).map_err(err)?)
            .into(),
        at: now(),
        outcome: person.outcome()?,
        grants: None,
        binding: None,
        issued: None,
        resource: None,
        person: Some(person),
    };
    let env = Envelope {
        witness: decision.sign(writer)?,
        decision,
    };
    let fact = env.decision.fact(serde_json::to_vec(&env).map_err(err)?)?;
    let tx = MovementTransaction::new(tx);
    writer.append_application(&tx, &fact).map_err(err)?;
    if !owner.current() {
        return Err(Error::storage());
    }
    tx.commit().map_err(err)?;
    env.decision.publish_identity(index)
}

/// Validate identity parents before restoring a signed route or permission.
/// The later application fold restores the associated receipt exactly once.
pub(crate) fn recover_identities(
    c: &Connection,
    writer: &Durable,
    index: &crate::identity::directory::Directory,
) -> Result<()> {
    let mut after = 0;
    loop {
        let page =
            connect_durable::session_journal::provisioning_recovery(c, after).map_err(err)?;
        if page.is_empty() {
            return Ok(());
        }
        for entry in page {
            after = entry.seq;
            if crate::enrollment::journal::matches(&entry) {
                continue;
            }
            let env = decode(&entry)?;
            if env.witness != env.decision.sign(writer)? {
                return Err(Error::storage());
            }
            env.decision.publish_identity(index)?;
        }
    }
}

/// Read-only setup verifies only identity and direct issuance consequences.
/// Endpoint and signing changes have no bearing on a direct bearer.
pub(crate) fn inspect(
    entry: &Entry,
    verifier: &connect_durable::InstallationVerifier,
    index: &Originals,
) -> Result<()> {
    let env = decode(entry)?;
    let bytes = serde_json::to_vec(&("provisioning/v1", &env.decision)).map_err(err)?;
    if !verifier.verify(&bytes, &env.witness) {
        return Err(Error::storage());
    }
    let d = env.decision;
    d.publish_identity(&index.identities)?;
    if d.issued.is_some()
        || matches!(
            &d.outcome,
            ProvisioningOutcome::Credential { revoked: true, .. }
        )
    {
        d.install(index, true)?;
    }
    Ok(())
}

#[cfg(test)]
mod revocation_tests {
    use super::*;

    #[test]
    fn a_foreign_receipt_cannot_authorize_the_identity_loss() {
        let original = Decision {
            tenant: "tenant".into(),
            tenant_key: 10,
            principal: 11,
            owner: "admin".into(),
            id: "revoke".into(),
            kind: "identity.revoke".into(),
            digest: [7; 32],
            at: 42,
            outcome: ProvisioningOutcome::Identity {
                identity_id: "subject".into(),
                alias: "subject".into(),
                identity_kind: IdentityKind::Human,
                revision: 1,
                revoked: true,
            },
            grants: Some(Default::default()),
            binding: None,
            issued: None,
            resource: None,
            person: None,
        };
        let fact = original.fact(Vec::new()).unwrap();
        let correlated = |actor, fact: &Fact| {
            original
                .revocation(actor, fact)
                .unwrap()
                .unwrap()
                .correlated
        };
        assert!(correlated("admin", &fact));
        assert!(!correlated("other", &fact));
        let edits: [fn(&mut Fact); 6] = [
            |f| f.tenant_k += 1,
            |f| f.actor_k += 1,
            |f| f.subject_k = 0,
            |f| f.occurred_ms += 1,
            |f| {
                f.phase = Phase::Immediate {
                    mutation_id: "other".into(),
                    digest: [7; 32],
                }
            },
            |f| {
                f.phase = Phase::Immediate {
                    mutation_id: "revoke".into(),
                    digest: [8; 32],
                }
            },
        ];
        for edit in edits {
            let mut changed = fact.clone();
            edit(&mut changed);
            assert!(!correlated("admin", &changed));
        }
    }
}
