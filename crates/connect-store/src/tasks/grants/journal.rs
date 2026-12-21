//! Protected invocation bindings and grants share a single decision. The
//! returned token is regenerated only after the original ceiling is rechecked.
use super::{
    rows::{self, GrantRow},
    Actor, Connection, InvocationBinding, Store, TaskRecord,
};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_TASK_GRANT},
    Durable,
};
use connect_protocol::{tasks::GrantDefinition, Error, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

type Key = (String, String, String);
fn key(b: &InvocationBinding) -> Result<Key> {
    Ok((b.adapter.clone(), rows::kind(b)?, b.external_id.clone()))
}
fn err<T>(_: T) -> Error {
    Error::storage()
}
#[derive(Default)]
struct State {
    bindings: HashMap<Key, (String, String)>,
    setups: HashMap<String, Setup>,
    nonces: std::collections::HashSet<String>,
    by_id: HashMap<String, GrantRow>,
    media: HashMap<String, crate::runtime_membership::Generation>,
    issued: HashMap<(String, String), String>,
}
struct Setup {
    binding: Option<(String, GrantDefinition)>,
    dispatched: bool,
}
impl Setup {
    fn check(&self, credential: &str, definition: &GrantDefinition) -> Result<bool> {
        match &self.binding {
            Some((owner, original)) if owner == credential && original == definition => {
                Ok(self.dispatched)
            }
            _ => Err(Error::forbidden()),
        }
    }
}

#[derive(Default)]
pub(crate) struct Index(RwLock<State>);
pub(in crate::tasks) fn index(c: &Connection) -> Option<Arc<Index>> {
    let owner = crate::authority_facts::active_owner(c)?;
    let index = owner.session_writer.get()?.task_grants.clone();
    crate::authority_facts::used_process_state();
    Some(index)
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(in crate::tasks) enum Change {
    ProviderCall {
        session: String,
        definition: GrantDefinition,
        dispatched: bool,
    },
    Bind(InvocationBinding),
    Issue {
        request: String,
        row: GrantRow,
        register: bool,
    },
    Revoke(String),
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    tenant: i64,
    principal: i64,
    conversation: i64,
    owner: String,
    credential: String,
    task: String,
    at: i64,
    change: Change,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    decision: Decision,
    witness: [u8; 32],
}
impl Decision {
    fn tag(&self, w: &Durable) -> Result<[u8; 32]> {
        let body = serde_json::to_vec(&("task-grant/v1", self)).map_err(err)?;
        Ok(w.ids().close_witness(&w.installation_id(), &body))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let (target, revision) = match &self.change {
            Change::ProviderCall {
                session,
                definition,
                dispatched,
            } => {
                definition.validate(self.at)?;
                let nonce = &definition.binding.external_id;
                if session.is_empty()
                    || definition.task_id != self.task
                    || definition.binding.kind
                        != connect_protocol::tasks::InvocationKind::ProviderCall
                    || uuid::Uuid::parse_str(nonce).is_err()
                {
                    return Err(Error::storage());
                }
                (format!("provider-call/{session}/{nonce}/{dispatched}"), 1)
            }
            Change::Bind(b) => {
                b.validate()?;
                (serde_json::to_string(&("bind", b)).map_err(err)?, 1)
            }
            Change::Issue { request, row, .. } => {
                row.grant.binding.validate()?;
                if row.credential_id != self.credential
                    || row.grant.task_id != self.task
                    || row.grant.revoked
                    || row.grant.expires_at <= self.at
                    || row.verifier.is_empty()
                    || row.nonce.is_empty()
                    || row.digest.is_empty()
                {
                    return Err(Error::storage());
                }
                (format!("issue/{request}"), 1)
            }
            Change::Revoke(id) => (format!("revoke/{id}"), 2),
        };
        let name = hex::encode(Sha256::digest(target.as_bytes()));
        let digest = Sha256::digest(serde_json::to_vec(self).map_err(err)?).into();
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.principal,
            conversation_k: Some(self.conversation),
            session_k: None,
            subject_kind: SUBJECT_TASK_GRANT,
            subject_k: session_address(self.tenant, self.conversation, &self.task),
            revision: Some(revision),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!("grant_{name}"),
                digest,
            },
            body,
            deliveries: vec![],
        })
    }
}
fn decode(entry: &Entry) -> Result<Envelope> {
    let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if env.decision.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(env)
}
impl Store {
    pub fn check_task_grant_entry(entry: &Entry) -> Result<()> {
        decode(entry).map(|_| ())
    }
}
impl Index {
    pub(crate) fn activate(c: &Connection) -> Result<Self> {
        let mut state = State::default();
        {
            let mut q = c
                .prepare("SELECT adapter,kind,external_id,task_id,registered_by FROM task_bindings")
                .map_err(err)?;
            let mut entries = q.query([]).map_err(err)?;
            while let Some(row) = entries.next().map_err(err)? {
                let key = (
                    row.get(0).map_err(err)?,
                    row.get(1).map_err(err)?,
                    row.get(2).map_err(err)?,
                );
                let origin = (row.get(3).map_err(err)?, row.get(4).map_err(err)?);
                if state.bindings.insert(key, origin).is_some() {
                    return Err(Error::storage());
                }
            }
        }
        // Import immutable pre-cutover reservations once. Unknown setup
        // markers still prevent a replacement or unprotected physical call.
        let mut q = c
            .prepare(
                "SELECT session_id, nonce, binding_json, EXISTS(
            SELECT 1 FROM main.media_start_admissions WHERE kind='call'
            AND resource_id='provider-call:' || s.session_id || ':' || s.nonce)
            FROM main.vapi_session_setups s",
            )
            .map_err(err)?;
        let mut entries = q.query([]).map_err(err)?;
        while let Some(row) = entries.next().map_err(err)? {
            let session = row.get(0).map_err(err)?;
            if let Some(nonce) = row.get::<_, Option<String>>(1).map_err(err)? {
                if !state.nonces.insert(nonce) {
                    return Err(Error::storage());
                }
            }
            let binding = row
                .get::<_, Option<String>>(2)
                .map_err(err)?
                .map(|s| serde_json::from_str(&s).map_err(err))
                .transpose()?;
            let dispatched = row.get(3).map_err(err)?;
            state.setups.insert(
                session,
                Setup {
                    binding,
                    dispatched,
                },
            );
        }
        rows::import(c, |owner, request, row| {
            if !state
                .bindings
                .get(&key(&row.grant.binding)?)
                .is_some_and(|(task, _)| task == &row.grant.task_id)
                || state
                    .issued
                    .insert((owner, request), row.grant.id.clone())
                    .is_some()
                || state.by_id.insert(row.grant.id.clone(), row).is_some()
            {
                return Err(Error::storage());
            }
            Ok(())
        })?;
        Ok(Self(RwLock::new(state)))
    }
    pub(in crate::tasks) fn protected(&self, session: &str) -> Result<bool> {
        Ok(self.0.read().map_err(err)?.setups.contains_key(session))
    }
    pub(in crate::tasks) fn require_available(&self, session: &str, nonce: &str) -> Result<()> {
        let state = self.0.read().map_err(err)?;
        if state.setups.contains_key(session) || state.nonces.contains(nonce) {
            return Err(Error::new(
                "conflict",
                "Session or invocation already has a protected Vapi setup",
            ));
        }
        Ok(())
    }
    pub(in crate::tasks) fn dispatched(
        &self,
        session: &str,
        credential: &str,
        definition: &GrantDefinition,
    ) -> Result<bool> {
        self.0
            .read()
            .map_err(err)?
            .setups
            .get(session)
            .ok_or_else(Error::forbidden)?
            .check(credential, definition)
    }
    #[cfg(test)]
    pub(in crate::tasks) fn expire_for_test(&self, id: &str) {
        self.0
            .write()
            .unwrap()
            .by_id
            .get_mut(id)
            .unwrap()
            .grant
            .expires_at = 0;
    }

    #[cfg(test)]
    pub(in crate::tasks) fn forget_for_test(&self, id: &str) {
        // Simulate a missing grant with its Task and physical socket retained.
        assert!(self.0.write().unwrap().by_id.remove(id).is_some());
    }

    pub(super) fn get(&self, id: &str) -> Result<Option<GrantRow>> {
        Ok(self.0.read().map_err(err)?.by_id.get(id).cloned())
    }
    pub(super) fn original(&self, owner: &str, id: &str) -> Result<Option<GrantRow>> {
        let s = self.0.read().map_err(err)?;
        let Some(key) = s.issued.get(&(owner.into(), id.into())) else {
            return Ok(None);
        };
        Ok(Some(s.by_id.get(key).ok_or_else(Error::storage)?.clone()))
    }
    pub(super) fn binding(&self, b: &InvocationBinding) -> Result<Option<(String, String)>> {
        Ok(self.0.read().map_err(err)?.bindings.get(&key(b)?).cloned())
    }
    pub(super) fn counts(&self) -> Result<(u64, u64)> {
        let s = self.0.read().map_err(err)?;
        Ok((s.bindings.len() as u64, s.by_id.len() as u64))
    }
    pub(crate) fn fold(&self, w: &Durable, entry: &Entry) -> Result<()> {
        let env = decode(entry)?;
        if env.decision.tag(w)? != env.witness {
            return Err(Error::storage());
        }
        self.install(env.decision)
    }
    /// Register under the grant writer before returning the bound task ID.
    /// A generation carries no authority to issue an operation.
    pub(crate) fn media_lifetime(
        &self,
        id: &str,
    ) -> Result<(String, String, i64, crate::runtime_membership::Generation)> {
        let mut state = self.0.write().map_err(err)?;
        let row = state.by_id.get(id).ok_or_else(Error::forbidden)?;
        let until = row.grant.expires_at;
        if row.grant.revoked
            || until <= crate::now()
            || row.grant.binding.kind != connect_protocol::tasks::InvocationKind::Native
        {
            return Err(Error::forbidden());
        }
        let task = row.grant.task_id.clone();
        let issuer = row.credential_id.clone();
        Ok((
            task,
            issuer,
            until,
            state.media.entry(id.to_owned()).or_default().clone(),
        ))
    }
    fn install(&self, d: Decision) -> Result<()> {
        let mut retired = crate::runtime_membership::Withdrawals::default();
        let mut s = self.0.write().map_err(err)?;
        let origin = (d.task.clone(), d.credential);
        match d.change {
            Change::ProviderCall {
                session,
                definition,
                dispatched,
            } => {
                if dispatched {
                    let setup = s.setups.get_mut(&session).ok_or_else(Error::storage)?;
                    if setup.check(&origin.1, &definition).map_err(err)? {
                        return Err(Error::storage());
                    }
                    setup.dispatched = true;
                } else {
                    if s.setups.contains_key(&session)
                        || !s.nonces.insert(definition.binding.external_id.clone())
                    {
                        return Err(Error::storage());
                    }
                    s.setups.insert(
                        session,
                        Setup {
                            binding: Some((origin.1, definition)),
                            dispatched: false,
                        },
                    );
                }
            }
            Change::Bind(binding) => {
                let binding = key(&binding)?;
                if s.bindings.contains_key(&binding) {
                    return Err(Error::storage());
                }
                s.bindings.insert(binding, origin);
            }
            Change::Issue {
                request,
                row,
                register,
            } => {
                let binding = key(&row.grant.binding)?;
                let issuance = (d.owner, request);
                if s.issued.contains_key(&issuance)
                    || s.by_id.contains_key(&row.grant.id)
                    || (!register && !s.bindings.contains_key(&binding))
                    || s.bindings.get(&binding).is_some_and(|existing| {
                        existing.0 != d.task || register && existing != &origin
                    })
                {
                    return Err(Error::storage());
                }
                if register {
                    s.bindings.insert(binding, origin);
                }
                s.issued.insert(issuance, row.grant.id.clone());
                s.by_id.insert(row.grant.id.clone(), row);
            }
            Change::Revoke(id) => {
                let row = s.by_id.get_mut(&id).ok_or_else(Error::storage)?;
                if row.grant.task_id != d.task || row.grant.revoked {
                    return Err(Error::storage());
                }
                row.grant.revoked = true;
                if let Some(lifetime) = s.media.remove(&id) {
                    retired.invalidate(&lifetime);
                }
            }
        }
        Ok(())
    }
}
pub(in crate::tasks) fn stage(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    record: &TaskRecord,
    at: i64,
    change: Change,
) -> Result<()> {
    let index = index(c).ok_or_else(Error::storage)?;
    let (tenant, principal, conversation) =
        crate::tasks::journal::address(c, &actor.identity_id, &record.conversation_id)?;
    let deadline = match &change {
        Change::ProviderCall { definition, .. } => actor
            .expires_at
            .min(record.expires_at)
            .min(definition.expires_at),
        Change::Issue { row, .. } => actor
            .expires_at
            .min(record.expires_at)
            .min(row.grant.expires_at),
        Change::Bind(_) => actor.expires_at.min(record.expires_at),
        Change::Revoke(_) => actor.expires_at,
    };
    let writer = crate::transitions::native_streams::witness::writer(store)?;
    let decision = Decision {
        tenant,
        principal,
        conversation,
        owner: actor.identity_id.clone(),
        credential: actor.credential_id.clone(),
        task: record.id.clone(),
        at,
        change,
    };
    let env = Envelope {
        witness: decision.tag(&writer)?,
        decision,
    };
    let fact = env.decision.fact(serde_json::to_vec(&env).map_err(err)?)?;
    store.stage_application(fact, deadline, move |_| index.install(env.decision))
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_protocol::tasks::{InvocationGrant, InvocationKind, TaskPermission};
    fn grant() -> Decision {
        let binding = InvocationBinding {
            adapter: "local".into(),
            kind: InvocationKind::Native,
            external_id: "origin".into(),
        };
        let grant = InvocationGrant {
            id: "grant".into(),
            task_id: "task".into(),
            binding,
            operations: vec![TaskPermission::RecordGet],
            expires_at: 200,
            revoked: false,
        };
        let row = GrantRow {
            grant,
            credential_id: "issuer".into(),
            nonce: "nonce".into(),
            digest: "digest".into(),
            verifier: "verifier".into(),
        };
        Decision {
            tenant: 1,
            principal: 2,
            conversation: 3,
            owner: "owner".into(),
            credential: "issuer".into(),
            task: "task".into(),
            at: 100,
            change: Change::Issue {
                request: "issue".into(),
                row,
                register: true,
            },
        }
    }
    #[test]
    fn grant_revocation_is_scoped_and_survives_original_lookup() {
        let index = Index::default();
        index.install(grant()).unwrap();
        assert!(index.original("other", "issue").unwrap().is_none());
        let mut revoke = grant();
        revoke.task = "other".into();
        revoke.change = Change::Revoke("grant".into());
        assert!(index.install(revoke).is_err());
        assert!(!index.get("grant").unwrap().unwrap().grant.revoked);
        let mut revoke = grant();
        revoke.change = Change::Revoke("grant".into());
        index.install(revoke).unwrap();
        assert!(
            index
                .original("owner", "issue")
                .unwrap()
                .unwrap()
                .grant
                .revoked
        );
        assert!(index.install(grant()).is_err());
        assert_eq!(index.counts().unwrap(), (1, 1));
    }
    #[test]
    fn replay_requires_a_registered_provider_origin_before_issue() {
        let index = Index::default();
        let mut issue = grant();
        if let Change::Issue { register, .. } = &mut issue.change {
            *register = false;
        }
        assert!(index.install(issue).is_err());
        assert_eq!(index.counts().unwrap(), (0, 0));
        let mut bind = grant();
        let mut issue = grant();
        if let Change::Issue { register, row, .. } = &mut issue.change {
            *register = false;
            bind.change = Change::Bind(row.grant.binding.clone());
        }
        index.install(bind).unwrap();
        index.install(issue).unwrap();
        assert_eq!(index.counts().unwrap(), (1, 1));
    }
    #[test]
    fn binding_cannot_be_reassigned_by_changing_request() {
        let index = Index::default();
        index.install(grant()).unwrap();
        let mut second = grant();
        second.task = "second".into();
        if let Change::Issue { row, request, .. } = &mut second.change {
            *request = "new".into();
            row.grant.task_id = "second".into();
            row.grant.id = "grant2".into();
        }
        assert!(index.install(second).is_err());
        assert!(index.get("grant2").unwrap().is_none());
    }
}
