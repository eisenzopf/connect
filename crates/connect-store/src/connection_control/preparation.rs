//! An admitted preparation, its immutable runtime name and the scoped
//! ciphertext reference have one commit point. A refused command owns only
//! its private original. Neither case grants physical media readiness.
use super::*;
use crate::{
    operations::{
        application::{ControlReceipt, Original, Originals},
        receipts::Saved,
        OperationCommit,
    },
    protected_sdp::{self, parent, Vault},
};
use connect_durable::session_journal::{
    Delivery, Entry, Fact, Phase, SUBJECT_CONNECTION_PREPARATION,
};
use connect_protocol::{events::ConnectionState, membership::MemberView, Operation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, RwLock, Weak},
};

mod projection;
pub(crate) use projection::{event, register};

fn io<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Address {
    identity: String,
    participant: String,
    epoch: u64,
    principal: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Preparation {
    pub(crate) value: PreparedConnection,
    pub(crate) runtime_connection_id: String,
    pub(crate) operation_id: String,
    pub(crate) owner: String,
    pub(crate) record: String,
    pub(crate) credential: String,
    pub(crate) offer: Value,
    pub(crate) operation: String,
    pub(crate) tenant: String,
    pub(crate) resources: Vec<String>,
    pub(crate) endpoint: String,
    pub(crate) created_at: i64,
    installation: String,
    sequence: i64,
    tenant_k: i64,
    actor_k: i64,
    room: i64,
    digest: String,
    participant: Option<String>,
    expected_revision: Option<u64>,
    session_revision: u64,
    recipients: Vec<Address>,
    object: Option<parent::Object>,
    problem: Option<Error>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    decision: Preparation,
    tag: [u8; 32],
}

#[derive(Default)]
struct State {
    connections: BTreeMap<String, Arc<Preparation>>,
    by_session: BTreeMap<String, BTreeMap<String, Arc<Preparation>>>,
    // A private reservation alone is not yet a native Connection. Only
    // admitted offers enter this set and retirement preserves their history.
    private_sessions: BTreeSet<String>,
    originals: BTreeMap<(String, String), Arc<Preparation>>,
    events: BTreeMap<i64, Arc<Preparation>>,
}
#[derive(Default)]
pub(crate) struct Index(RwLock<State>);

impl State {
    fn insert(&mut self, d: Arc<Preparation>) -> Result<()> {
        let original = (d.owner.clone(), d.operation.clone());
        if self.originals.contains_key(&original)
            || (d.problem.is_none()
                && (self.connections.contains_key(&d.value.connection_id)
                    || self.events.contains_key(&d.sequence)))
        {
            return Err(Error::storage());
        }
        if d.problem.is_none() {
            if d.offer.get("private_consultation").is_some() {
                self.private_sessions.insert(d.value.session_id.clone());
            }
            self.connections
                .insert(d.value.connection_id.clone(), d.clone());
            self.by_session
                .entry(d.value.session_id.clone())
                .or_default()
                .insert(d.value.connection_id.clone(), d.clone());
            self.events.insert(d.sequence, d.clone());
        }
        self.originals.insert(original, d);
        Ok(())
    }

    fn snapshot_connections(
        &self,
        session: &str,
        connection: Option<&str>,
    ) -> Vec<(ConnectionState, String, String)> {
        let Some(sources) = self.by_session.get(session) else {
            return Vec::new();
        };
        let project = |d: &Arc<Preparation>| {
            let v = &d.value;
            (
                ConnectionState {
                    connection_id: v.connection_id.clone(),
                    session_id: v.session_id.clone(),
                    participant_id: v.participant_id.clone(),
                    membership_epoch: v.membership_epoch,
                    endpoint_id: v.endpoint_id.clone(),
                    // The snapshot owner resolves the current verified device
                    // and overlays physical observations before disclosure.
                    device_id: String::new(),
                    generation: v.generation,
                    revision: v.revision,
                    stream_revision: None,
                    state: v.state.clone(),
                    replaces: None,
                },
                d.owner.clone(),
                d.tenant.clone(),
            )
        };
        match connection {
            Some(id) => sources.get(id).into_iter().map(project).collect(),
            None => sources.values().map(project).collect(),
        }
    }
}
impl Index {
    pub(crate) fn named(&self, id: &str) -> Result<Option<Arc<Preparation>>> {
        Ok(self.0.read().map_err(io)?.connections.get(id).cloned())
    }
    pub(crate) fn contains_name(&self, id: &str) -> Result<bool> {
        Ok(self.0.read().map_err(io)?.connections.contains_key(id))
    }

    pub(crate) fn private_session(&self, session: &str) -> Result<bool> {
        Ok(self
            .0
            .read()
            .map_err(io)?
            .private_sessions
            .contains(session))
    }

    pub(crate) fn restore_originals(
        &self,
        vault: &Arc<Vault>,
        originals: &Originals,
    ) -> Result<()> {
        for d in self.0.read().map_err(io)?.originals.values() {
            d.register(vault, originals)?;
        }
        Ok(())
    }
}
fn installed(c: &Connection) -> Option<Arc<Vault>> {
    let owner = crate::authority_facts::active_owner(c)?;
    let v = owner.session_writer.get()?.sdp.clone();
    crate::authority_facts::used_process_state();
    Some(v)
}
pub(crate) fn get(c: &Connection, id: &str) -> Result<Option<Arc<Preparation>>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let state = v.preparations.0.read().map_err(io)?;
    Ok(state.connections.get(id).cloned())
}
pub(crate) fn issued_count(c: &Connection) -> Result<usize> {
    let v = installed(c).ok_or_else(Error::forbidden)?;
    let state = v.preparations.0.read().map_err(io)?;
    Ok(state.connections.len())
}
/// Take only the selected session's immutable preparation handles. Release
/// the preparation lock before reading physical observations.
pub(crate) fn session_sources(c: &Connection, session: &str) -> Result<Vec<Arc<Preparation>>> {
    let v = installed(c).ok_or_else(Error::forbidden)?;
    let state = v.preparations.0.read().map_err(io)?;
    Ok(state
        .by_session
        .get(session)
        .into_iter()
        .flat_map(|sources| sources.values().cloned())
        .collect())
}

/// Only committed, successful preparations enter this index. Both replay
/// and publication use State::insert, with the same ordering by connection ID.
pub(crate) fn snapshot_connections(
    c: &Connection,
    session: &str,
    connection: Option<&str>,
) -> Result<Vec<(ConnectionState, String, String)>> {
    let Some(v) = installed(c) else {
        return Ok(Vec::new());
    };
    let state = v.preparations.0.read().map_err(io)?;
    Ok(state.snapshot_connections(session, connection))
}

pub(crate) fn endpoint(
    c: &Connection,
    id: &str,
) -> Result<Option<crate::provisioning::resources::Endpoint>> {
    let Some(owner) = crate::operations::application::installed(c) else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    // None denotes standalone operation only. A missing installed parent
    // must not let a caller retry against an old verified endpoint row.
    let e = owner.resources.endpoint(id)?.ok_or_else(Error::forbidden)?;
    if !e.verified()
        || owner
            .resources
            .device(&e.device.spec.id)?
            .is_none_or(|device| device.revoked || device != e.device)
    {
        return Err(Error::forbidden());
    }
    Ok(Some(e))
}
pub(crate) fn receipt(c: &Connection, actor: &str, id: &str) -> Result<Option<Saved>> {
    if !id.starts_with("nprep_") {
        return Ok(None);
    }
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let d = v
        .preparations
        .0
        .read()
        .map_err(io)?
        .originals
        .get(&(actor.into(), id.into()))
        .cloned();
    d.map(|d| d.saved(&v)).transpose()
}

struct Receipt(Arc<Preparation>, Weak<Vault>);
impl ControlReceipt for Receipt {
    fn materialize(&self) -> Result<Saved> {
        let vault = self.1.upgrade().ok_or_else(Error::storage)?;
        self.0.saved(&vault)
    }
}
impl Preparation {
    pub(crate) fn journal_scope(&self) -> (i64, (i64, i64, i64)) {
        (self.sequence, (self.tenant_k, self.actor_k, self.room))
    }

    fn original(&self) -> Original {
        Original {
            tenant: self.tenant.clone(),
            owner: self.owner.clone(),
            id: self.operation.clone(),
            command: "connection.prepare".into(),
            digest: self.digest.clone(),
            conversation: Some(self.value.conversation_id.clone()),
            at: self.created_at,
            receipt: None,
            result: None,
        }
    }
    fn register(self: &Arc<Self>, v: &Arc<Vault>, originals: &Originals) -> Result<()> {
        let mut value = self.original();
        value.receipt = Some(Arc::new(Receipt(self.clone(), Arc::downgrade(v))));
        originals.install(value)
    }
    fn request(
        &self,
        v: &Vault,
        index: &parent::Index,
    ) -> Result<(PrepareRequest, Option<String>)> {
        let mut offer = self.offer.clone();
        let name = match (&self.object, offer.pointer_mut("/substrate_setup/sdp")) {
            (Some(object), Some(slot)) if slot.as_str() == Some(object.commitment.as_str()) => {
                let scope = protected_sdp::offer_scope(
                    &self.owner,
                    &self.operation_id,
                    &self.value.conversation_id,
                    &self.value.session_id,
                    &self.value.connection_id,
                );
                let (sdp, name) = index.read(v, &scope, &object.commitment)?;
                *slot = Value::String(sdp);
                Some(name)
            }
            (None, None) => None,
            _ => return Err(Error::storage()),
        };
        let request = PrepareRequest {
            preparation_id: self.operation.clone(),
            endpoint_id: self.endpoint.clone(),
            intent: OfferIntent {
                operation_id: self.operation_id.clone(),
                conversation_id: self.value.conversation_id.clone(),
                session_id: self.value.session_id.clone(),
                connection_id: self.value.connection_id.clone(),
                by_participant: self.participant.clone(),
                expected_revision: self.expected_revision,
                offer,
            },
        };
        Ok((request, name))
    }
    fn outcome(&self) -> Result<Outcome> {
        match &self.problem {
            None => Ok(Outcome::ConnectionPrepared(self.value.clone())),
            Some(e) => Err(e.clone()),
        }
    }
    fn saved(&self, v: &Vault) -> Result<Saved> {
        let (request, _) = self.request(v, v.parents())?;
        Ok(Saved {
            digest: self.digest.clone(),
            operation: Operation::ConnectionPrepare { request },
            resources: self.resources.clone(),
            result: self.outcome(),
            task_id: None,
            grant_id: None,
            conversation_id: Some(self.value.conversation_id.clone()),
            participant: Some((
                self.value.participant_id.clone(),
                self.value.membership_epoch,
            )),
            authority: "member".into(),
        })
    }
    fn tag(&self, v: &Vault) -> Result<[u8; 32]> {
        v.custody_tag(&serde_json::to_vec(&("connection-preparation/v1", self)).map_err(io)?)
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let value = &self.value;
        if self.sequence <= 0
            || self.created_at <= 0
            || self.installation.is_empty()
            || self.digest.len() != 64
            || self.record != self.original().record()?
            || self.actor_k <= 0
            || self.tenant_k <= 0
            || self.room <= 0
            || self.credential.is_empty()
            || self.owner.is_empty()
            || self.tenant.is_empty()
            || value.revision != 0
            || value.generation != 1
            || value.state != "preparing"
            || self.endpoint != value.endpoint_id
            || value.membership_epoch == 0
            || self
                .participant
                .as_ref()
                .is_some_and(|id| id != &value.participant_id)
            || self
                .offer
                .pointer("/substrate_setup/sdp")
                .and_then(Value::as_str)
                != self.object.as_ref().map(|o| o.commitment.as_str())
            || self.recipients.len() > 256
            || self.problem.is_some() != self.recipients.is_empty()
            || self.problem.is_some() != self.runtime_connection_id.is_empty()
            // An accepted Session starts at revision 0 and stays there while
            // nobody else is invited. Only a refusal records no revision.
            || (self.problem.is_some() && self.session_revision != 0)
            || (self.problem.is_none()
                && (self.resources.len() != self.recipients.len()
                    || !self
                        .resources
                        .iter()
                        .eq(self.recipients.iter().map(|a| &a.identity))
                    || !self.recipients.iter().any(|a| {
                        a.identity == self.owner
                            && a.principal == self.actor_k
                            && a.participant == value.participant_id
                            && a.epoch == value.membership_epoch
                    })))
        {
            return Err(Error::storage());
        }
        let mut deliveries = self
            .recipients
            .iter()
            .map(|a| {
                if a.principal <= 0 || a.epoch == 0 {
                    return Err(Error::storage());
                }
                Ok(Delivery {
                    recipient_k: a.principal,
                    membership_epoch: Some(a.epoch.try_into().map_err(io)?),
                    projection: 1,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        deliveries.sort_by_key(|a| a.recipient_k);
        if deliveries
            .windows(2)
            .any(|a| a[0].recipient_k == a[1].recipient_k)
        {
            return Err(Error::storage());
        }
        Ok(Fact {
            tenant_k: self.tenant_k,
            actor_k: self.actor_k,
            conversation_k: Some(self.room),
            session_k: None,
            subject_kind: SUBJECT_CONNECTION_PREPARATION,
            subject_k: connect_durable::movement_ledger::session_address(
                self.tenant_k,
                self.actor_k,
                &self.record,
            ),
            revision: Some(1),
            occurred_ms: self
                .created_at
                .checked_mul(1000)
                .ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: self.operation.clone(),
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries,
        })
    }
}

fn decode(entry: &Entry) -> Result<Envelope> {
    let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(io)?;
    if entry.seq != env.decision.sequence
        || entry.fact != env.decision.fact(entry.fact.body.clone())?
    {
        return Err(Error::storage());
    }
    Ok(env)
}
impl Store {
    pub fn check_connection_preparation(entry: &Entry) -> Result<()> {
        decode(entry).map(|_| ())
    }
}

/// Also run against stopped backup snapshots. Only ciphertext named in
/// this snapshot's authenticated originals is eligible for retention.
pub(crate) fn recover(
    c: &Connection,
    vault: Option<&Vault>,
    parents: &parent::Index,
    refs: &mut BTreeSet<String>,
) -> Result<Index> {
    if !c.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_journal_facts')", [], |r| r.get::<_, bool>(0)).map_err(io)? {
        return Ok(Index::default());
    }
    let mut state = State::default();
    let mut after = 0;
    let mut installation: Option<String> = None;
    loop {
        let page = connect_durable::session_journal::preparation_recovery(c, after).map_err(io)?;
        if page.is_empty() {
            break;
        }
        for entry in page {
            let v = vault.ok_or_else(Error::storage)?;
            if installation.is_none() {
                installation = Some(
                    c.query_row("SELECT id FROM installation WHERE singleton=1", [], |r| {
                        r.get(0)
                    })
                    .map_err(io)?,
                );
            }
            after = entry.seq;
            let env = decode(&entry)?;
            let d = env.decision;
            if installation.as_ref() != Some(&d.installation) || d.tag(v)? != env.tag {
                return Err(Error::storage());
            }
            if let Some(o) = &d.object {
                parents.install(v, std::slice::from_ref(o))?;
            }
            let (mut request, name) = d.request(v, parents)?;
            request.normalize().map_err(io)?;
            let intent = crate::artifact_links::canonical_intent(
                serde_json::to_value(Operation::ConnectionPrepare { request }).map_err(io)?,
            );
            if crate::transitions::digest(&intent)?.0 != d.digest {
                return Err(Error::storage());
            }
            if let Some(name) = name {
                refs.insert(name);
            }
            state.insert(Arc::new(d))?;
        }
    }
    Ok(Index(RwLock::new(state)))
}

impl Index {
    pub(crate) fn snapshot(&self, connection: &str) -> Result<Arc<Preparation>> {
        self.0
            .read()
            .map_err(io)?
            .connections
            .get(connection)
            .cloned()
            .ok_or_else(Error::storage)
    }

    pub(crate) fn activate(self, vault: &Vault) -> Result<()> {
        *vault.preparations.0.write().map_err(io)? = self.0.into_inner().map_err(io)?;
        Ok(())
    }
}

pub(crate) fn stage(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    request: &PrepareRequest,
    resources: Vec<String>,
    digest: &str,
) -> Result<OperationCommit> {
    let v = protected_sdp::vault(c)?;
    let originals = crate::operations::application::installed(c).ok_or_else(Error::storage)?;
    let r = &request.intent;
    let member = own(c, actor, request)?;
    let info = crate::membership::journal::room(c, &r.conversation_id)?;
    let tenant = info.tenant;
    let room = info.key;
    let (tenant_k, actor_k) = crate::identity::directory::keys(c, &actor.identity_id, &tenant)?;
    let (installation, sequence) = crate::ephemeral_journal::application_address(c)?;
    let mut recipients = Vec::new();
    let (session_revision, runtime_connection_id, problem) =
        match validate(c, actor, request, store) {
            Ok((m, scope, ids, revision)) => {
                if m.participant_id != member.participant_id
                    || m.membership_epoch != member.membership_epoch
                    || scope != tenant
                    || resources != ids
                {
                    return Err(Error::forbidden());
                }
                for id in ids {
                    let a = crate::audience::member(c, &id, &r.conversation_id, true)?;
                    let (recipient_tenant, principal) =
                        crate::identity::directory::keys(c, &id, &tenant)?;
                    if recipient_tenant != tenant_k {
                        return Err(Error::forbidden());
                    }
                    recipients.push(Address {
                        identity: id,
                        participant: a.participant_id,
                        epoch: a.membership_epoch,
                        principal,
                    });
                }
                (
                    revision,
                    format!("conn_{}", uuid::Uuid::new_v4().simple()),
                    None,
                )
            }
            Err(e)
                if matches!(
                    e.code.as_str(),
                    "storage-unavailable"
                        | "authority-unavailable"
                        | "authority-busy"
                        | "forbidden"
                        | "unauthorized"
                ) =>
            {
                return Err(e)
            }
            Err(e) => (0, String::new(), Some(e)),
        };
    let mut offer = r.offer.clone();
    let mut object = None;
    if let Some(slot) = offer.pointer_mut("/substrate_setup/sdp") {
        let scope = protected_sdp::offer_scope(
            &actor.identity_id,
            &r.operation_id,
            &r.conversation_id,
            &r.session_id,
            &r.connection_id,
        );
        let o = parent::Object::stage(&v, &scope, slot.as_str().ok_or_else(Error::storage)?)?;
        *slot = Value::String(o.commitment.clone());
        object = Some(o);
    }
    let mut decision = Preparation {
        value: PreparedConnection {
            connection_id: r.connection_id.clone(),
            conversation_id: r.conversation_id.clone(),
            session_id: r.session_id.clone(),
            participant_id: member.participant_id,
            membership_epoch: member.membership_epoch,
            endpoint_id: request.endpoint_id.clone(),
            generation: 1,
            revision: 0,
            state: "preparing".into(),
        },
        runtime_connection_id,
        operation_id: r.operation_id.clone(),
        owner: actor.identity_id.clone(),
        record: String::new(),
        credential: actor.credential_id.clone(),
        offer,
        operation: request.preparation_id.clone(),
        tenant,
        resources,
        endpoint: request.endpoint_id.clone(),
        created_at: crate::now(),
        installation,
        sequence,
        tenant_k,
        actor_k,
        room,
        digest: digest.into(),
        participant: r.by_participant.clone(),
        expected_revision: r.expected_revision,
        session_revision,
        recipients,
        object,
        problem,
    };
    decision.record = decision.original().record()?;
    let env = Envelope {
        tag: decision.tag(&v)?,
        decision,
    };
    let fact = env.decision.fact(serde_json::to_vec(&env).map_err(io)?)?;
    let d = Arc::new(env.decision);
    let outcome = d.outcome();
    store.stage_application(fact, actor.expires_at, move |seq| {
        if seq != d.sequence {
            return Err(Error::storage());
        }
        if let Some(o) = &d.object {
            v.parents().install(&v, std::slice::from_ref(o))?;
        }
        let mut index = v.preparations.0.write().map_err(io)?;
        index.insert(d.clone())?;
        d.register(&v, &originals)
    })?;
    Ok(OperationCommit {
        new_receipt: true,
        outcome,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(session: &str, id: &str, seq: i64, accepted: bool) -> Result<Arc<Preparation>> {
        let mut d = Preparation {
            value: PreparedConnection {
                connection_id: id.into(),
                conversation_id: "room".into(),
                session_id: session.into(),
                participant_id: "participant".into(),
                membership_epoch: 3,
                endpoint_id: "endpoint".into(),
                generation: 1,
                revision: 0,
                state: "preparing".into(),
            },
            runtime_connection_id: if accepted {
                format!("runtime_{seq}")
            } else {
                String::new()
            },
            operation_id: format!("offer_{seq}"),
            owner: "owner".into(),
            record: String::new(),
            credential: "grant".into(),
            offer: json!({}),
            operation: format!("nprep_{seq}"),
            tenant: "tenant".into(),
            resources: vec!["owner".into()],
            endpoint: "endpoint".into(),
            created_at: 10,
            installation: "installation".into(),
            sequence: seq,
            tenant_k: 1,
            actor_k: 2,
            room: 3,
            digest: "0".repeat(64),
            participant: None,
            expected_revision: None,
            session_revision: u64::from(accepted),
            recipients: if accepted {
                vec![Address {
                    identity: "owner".into(),
                    participant: "participant".into(),
                    epoch: 3,
                    principal: 2,
                }]
            } else {
                Vec::new()
            },
            object: None,
            problem: (!accepted).then(conflict),
        };
        d.record = d.original().record()?;
        d.fact(serde_json::to_vec(&d).map_err(io)?)?;
        Ok(Arc::new(d))
    }

    /// The caller of a Session without invitees prepares at revision 0.
    #[test]
    fn an_accepted_preparation_keeps_the_first_session_revision() -> Result<()> {
        let seal = |accepted, revision| -> Result<()> {
            let mut d = Arc::into_inner(source("one", "solo", 1, accepted)?).unwrap();
            d.session_revision = revision;
            let env = Envelope {
                decision: d,
                tag: [0; 32],
            };
            let fact = env.decision.fact(serde_json::to_vec(&env).map_err(io)?)?;
            // A restart reads the same fact back.
            let restored = decode(&Entry { seq: 1, fact })?;
            assert_eq!(restored.decision.session_revision, revision);
            Ok(())
        };
        seal(true, 0)?;
        seal(true, 1)?;
        seal(false, 0)?;
        assert_eq!(seal(false, 1).unwrap_err().code, "storage-unavailable");
        Ok(())
    }

    #[test]
    fn preparation_snapshot_scopes_successes_to_the_exact_session_and_connection() -> Result<()> {
        let mut state = State::default();
        state.insert(source("one", "z", 1, true)?)?;
        state.insert(source("two", "b", 2, true)?)?;
        state.insert(source("one", "a", 3, true)?)?;
        state.insert(source("one", "denied", 4, false)?)?;
        assert!(state.insert(source("two", "a", 5, true)?).is_err());
        let all = state.snapshot_connections("one", None);
        assert_eq!(all.len(), 2);
        let (first, owner, tenant) = &all[0];
        assert_eq!(first.connection_id, "a");
        assert_eq!(all[1].0.connection_id, "z");
        assert_eq!((owner.as_str(), tenant.as_str()), ("owner", "tenant"));
        assert_eq!(
            (first.generation, first.revision, first.membership_epoch),
            (1, 0, 3)
        );
        assert_eq!(first.state, "preparing");
        assert!(first.stream_revision.is_none() && first.replaces.is_none());
        assert!(first.device_id.is_empty());
        assert_eq!(state.snapshot_connections("one", Some("a")), all[..1]);
        assert!(state.snapshot_connections("two", Some("a")).is_empty());
        assert!(state.snapshot_connections("one", Some("denied")).is_empty());
        assert!(state.snapshot_connections("missing", None).is_empty());
        Ok(())
    }
}
