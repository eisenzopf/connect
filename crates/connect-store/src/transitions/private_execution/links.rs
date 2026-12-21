//! Private candidate identity and delegate consent. Every step belongs to
//! one immutable consultation original. A reservation cannot authorize media.
//! The issuing transaction may inspect its own pending reservation
//! during COMMIT. Other threads see the previous generation until publication.
use super::*;
use crate::runtime_membership::topology::attempts::control::{self as native_control, Parent};
use rusqlite::{functions::FunctionFlags, Error as SqlError};
use serde_json::{json, Value};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Candidate {
    pub connection: String,
    pub tenant: Option<String>,
    pub credential: String,
    pub primary: String,
    pub endpoint: String,
    pub revision: u64,
    pub device: String,
    pub participant: String,
    pub epoch: u64,
    pub audience: String,
    pub offer: Option<String>,
    pub sip_policy: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Link {
    Candidate(Candidate),
    Joined {
        participant: String,
        epoch: u64,
        credential: String,
        endpoint: String,
        revision: u64,
        base: u64,
        effective: u64,
        invite: String,
        accept: String,
    },
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    origin: Origin,
    runtime: String,
    at: i64,
    link: Link,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    step: Step,
    seal: [u8; 32],
}
impl Step {
    fn sign(&self, key: &Signer) -> Result<[u8; 32]> {
        let mut mac = key.clone();
        mac.update(&serde_json::to_vec(&("private-binding/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let o = &self.origin;
        let revision = match &self.link {
            Link::Joined { .. } => 1,
            Link::Candidate(_) => 2,
        };
        if o.tenant <= 0
            || o.actor <= 0
            || o.room <= 0
            || o.id.is_empty()
            || o.restore
            || self.at <= 0
            || self.runtime.is_empty()
        {
            return Err(Error::storage());
        }
        Ok(Fact {
            tenant_k: o.tenant,
            actor_k: o.actor,
            conversation_k: Some(o.room),
            session_k: None,
            subject_kind: SUBJECT_PRIVATE_CONSULTATION,
            subject_k: session_address(o.tenant, o.actor, &o.id),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!(
                    "private_exec_link_{}_{}",
                    hex::encode(Sha256::digest(o.id.as_bytes())),
                    revision
                ),
                digest: Sha256::digest(&body).into(),
            },
            revision: Some(revision),
            deliveries: vec![],
            body,
        })
    }
}
pub(super) fn matches(entry: &Entry) -> bool {
    matches!(&entry.fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("private_exec_link_"))
}
fn decode(entry: &Entry) -> Result<Signed> {
    let s: Signed = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if s.step.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(s)
}
pub(super) fn check(entry: &Entry) -> Result<()> {
    decode(entry).map(|_| ())
}

#[derive(Default)]
pub(super) struct Directory {
    rows: HashMap<(String, &'static str), Arc<Step>>,
    names: HashSet<String>,
    candidates: HashMap<String, Arc<Step>>,
    // Every consultation asked for on one connection, open or over.
    primaries: HashMap<String, Vec<Arc<Step>>>,
    pub(super) phones: sip::Slots,
    pending: Option<(ThreadId, Arc<Step>)>,
}
impl Directory {
    pub(super) fn candidate(&self, id: &str) -> Option<&Candidate> {
        let Link::Candidate(c) = &self.rows.get(&(id.to_owned(), "candidate"))?.link else {
            return None;
        };
        Some(c)
    }
    /// The connection that a private candidate was admitted to speak with.
    pub(super) fn primary_of(&self, candidate: &str) -> Option<&str> {
        match &self.candidates.get(candidate)?.link {
            Link::Candidate(c) => Some(&c.primary),
            Link::Joined { .. } => None,
        }
    }
    pub(super) fn consulted_by<'a>(
        &'a self,
        primary: &str,
    ) -> impl Iterator<Item = (&'a str, &'a str)> + use<'a> {
        let steps = self.primaries.get(primary).into_iter().flatten();
        steps.filter_map(|step| match &step.link {
            Link::Candidate(c) => Some((step.origin.id.as_str(), c.connection.as_str())),
            Link::Joined { .. } => None,
        })
    }
    fn audience(&self, connection: &str) -> Option<&str> {
        let pending = self
            .pending
            .as_ref()
            .and_then(|(thread, step)| (*thread == std::thread::current().id()).then_some(step));
        let step = self.candidates.get(connection).or(pending)?;
        match &step.link {
            Link::Candidate(candidate) if candidate.connection == connection => {
                Some(&candidate.audience)
            }
            _ => None,
        }
    }

    fn verify(&self, parent: &Parent, s: &Step) -> Result<()> {
        let p = &parent.progress;
        let a = &parent.admission;
        if control_origin(parent) != s.origin
            || p.command != "session.consult"
            || p.state != OperationState::Accepted
            || a.runtime != s.runtime
            || self.rows.contains_key(&(p.record.clone(), s.kind()))
            || s.at >= a.expires
        {
            return Err(Error::storage());
        }
        let original = |pid: &str, epoch: u64| {
            a.members
                .get(pid)
                .is_some_and(|(_, e)| *e == epoch && epoch > 0)
        };
        match &s.link {
            Link::Joined {
                participant,
                epoch,
                credential,
                endpoint,
                revision,
                base,
                effective,
                invite,
                accept,
            } => {
                if !original(participant, *epoch)
                    || *base != a.expected
                    || base.checked_add(2) != Some(*effective)
                    || *revision == 0
                    || endpoint.is_empty()
                    || credential.is_empty()
                    || invite == accept
                    || invite.is_empty()
                    || accept.is_empty()
                    || self.names.contains(invite)
                    || self.names.contains(accept)
                    || self.candidate(&p.record).is_some()
                {
                    return Err(Error::storage());
                }
            }
            Link::Candidate(c) => {
                let audience: Vec<(String, String, u64)> =
                    serde_json::from_str(&c.audience).map_err(err)?;
                let command: Value = serde_json::from_str(&a.intent).map_err(err)?;
                let members = command["intent"]["private_participants"]
                    .as_array()
                    .ok_or_else(Error::storage)?;
                if !original(&c.participant, c.epoch)
                    || c.credential.is_empty()
                    || c.connection.is_empty()
                    || self.names.contains(&c.connection)
                    || Some(&c.primary) != a.connection.as_ref()
                    || c.primary == c.connection
                    || c.endpoint.is_empty()
                    || c.device.is_empty()
                    || c.revision == 0
                    || audience.len() != 2
                    || members.len() != 2
                    || audience[0].1 == audience[1].1
                    || !audience.iter().any(|(_, pid, _)| pid == &c.participant)
                    || audience.iter().any(|(identity, pid, e)| {
                        a.members.get(pid) != Some(&(identity.clone(), *e))
                            || !members.iter().any(|v| v.as_str() == Some(pid.as_str()))
                    })
                {
                    return Err(Error::storage());
                }
                match (&c.offer, &c.sip_policy) {
                    (Some(o), None)
                        if o.len() <= 65536
                            && serde_json::from_str::<Value>(o).is_ok_and(|v| {
                                v["connection_id"] == c.connection
                                    && v["session_id"] == p.session
                                    && v["conversation_id"] == p.conversation
                            }) =>
                    {
                        ()
                    }
                    (None, Some(v))
                        if c.tenant.as_ref() == Some(&a.tenant)
                            && v.len() <= 4096
                            && json(v)?.is_object() =>
                    {
                        ()
                    }
                    _ => return Err(Error::storage()),
                }
            }
        }
        Ok(())
    }
    fn publish(&mut self, s: Arc<Step>) {
        match &s.link {
            Link::Candidate(c) => {
                self.names.insert(c.connection.clone());
                self.candidates.insert(c.connection.clone(), s.clone());
                self.primaries
                    .entry(c.primary.clone())
                    .or_default()
                    .push(s.clone());
                // A private reservation is visible before the call starts.
                // Keep this binding after discard so history shows retirement.
                if c.sip_policy.is_some() {
                    self.phones
                        .bind(&s.origin.session, &c.connection, &s.origin.id);
                }
            }
            Link::Joined { invite, accept, .. } => {
                self.names.insert(invite.clone());
                self.names.insert(accept.clone());
            }
        }
        self.rows.insert((s.origin.id.clone(), s.kind()), s);
    }
}
/// Consult the exact candidate without materializing the private call
/// directory. Only the reserving thread can observe an unpublished link.
pub(crate) fn audience(c: &Connection, connection: &str) -> Result<Option<String>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    let state = index.0.read().map_err(err)?;
    Ok(state.links.audience(connection).map(str::to_owned))
}

fn control_origin(parent: &Parent) -> Origin {
    super::control::origin(parent)
}
impl Step {
    fn kind(&self) -> &'static str {
        match &self.link {
            Link::Candidate(_) => "candidate",
            Link::Joined { .. } => "join",
        }
    }
    fn adapter(&self, _dir: &Directory, kind: &str) -> Option<Value> {
        let o = &self.origin;
        let id = &o.id;
        let t = &self.runtime;
        Some(match (&self.link, kind) {
            (Link::Candidate(c), "native") if c.offer.is_some() => json!([
                c.connection,
                id,
                c.credential,
                o.hash,
                t,
                c.endpoint,
                c.offer,
                c.audience,
                c.primary,
                c.revision,
                c.device
            ]),
            (Link::Candidate(c), "sip") if c.sip_policy.is_some() => json!([
                c.connection,
                id,
                c.credential,
                o.hash,
                t,
                c.primary,
                c.endpoint,
                c.revision,
                c.device,
                c.participant,
                c.epoch,
                c.audience,
                c.sip_policy
            ]),
            (
                Link::Joined {
                    participant,
                    epoch,
                    credential,
                    endpoint,
                    revision,
                    base,
                    effective,
                    invite,
                    accept,
                },
                "join",
            ) => json!([
                id,
                t,
                o.hash,
                participant,
                epoch,
                credential,
                endpoint,
                revision,
                base,
                effective,
                invite,
                accept,
                self.at
            ]),
            _ => return None,
        })
    }
}
impl Directory {
    pub(super) fn restore(
        &mut self,
        entry: &Entry,
        w: &Signer,
        controls: &native_control::State,
    ) -> Result<()> {
        let signed = decode(entry)?;
        if signed.step.sign(w)? != signed.seal {
            return Err(Error::storage());
        }
        let p = controls
            .parent(&signed.step.origin.id)
            .ok_or_else(Error::storage)?;
        self.verify(&p, &signed.step)?;
        self.publish(Arc::new(signed.step));
        Ok(())
    }
}

pub(crate) struct Pending {
    owner: Arc<InstallationOwnership>,
    index: Arc<Index>,
    step: Arc<Step>,
    fact: Fact,
    until: i64,
}
impl Drop for Pending {
    fn drop(&mut self) {
        let mut state = self.index.0.write().unwrap_or_else(|e| e.into_inner());
        if state
            .links
            .pending
            .as_ref()
            .is_some_and(|(_, s)| Arc::ptr_eq(s, &self.step))
        {
            state.links.pending = None;
        }
    }
}
pub(crate) fn stage(store: &Store, c: &Connection, id: &str, link: Link) -> Result<Pending> {
    let owner = store.require_runtime_owner()?;
    let parent = native_control::parent(c, id)?.ok_or_else(Error::storage)?;
    let index = owner
        .private_executions
        .get()
        .cloned()
        .ok_or_else(Error::storage)?;
    let step = Step {
        origin: control_origin(&parent),
        runtime: store.runtime_epoch().into(),
        at: crate::now(),
        link,
    };
    let env = Signed {
        seal: step.sign(&index.1)?,
        step,
    };
    let fact = env.step.fact(serde_json::to_vec(&env).map_err(err)?)?;
    let step = Arc::new(env.step);
    let mut state = index.0.write().map_err(err)?;
    if state.links.pending.is_some() || state.records.contains_key(id) {
        return Err(Error::forbidden());
    }
    state.links.verify(&parent, &step)?;
    state.links.pending = Some((std::thread::current().id(), step.clone()));
    drop(state);
    Ok(Pending {
        owner,
        index,
        step,
        fact,
        until: parent.admission.expires,
    })
}
pub(crate) fn commit(tx: rusqlite::Transaction<'_>, pending: Option<Pending>) -> Result<()> {
    let Some(p) = pending else {
        return tx.commit().map_err(err);
    };
    let w = p
        .owner
        .session_writer
        .get()
        .and_then(|b| b.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let tx = MovementTransaction::new(tx);
    w.append_application(&tx, &p.fact).map_err(err)?;
    let mut state = p.index.0.write().map_err(err)?;
    if !state.links.pending.as_ref().is_some_and(|(thread, s)| {
        *thread == std::thread::current().id() && Arc::ptr_eq(s, &p.step)
    }) || !p.owner.current()
        || crate::now() >= p.until
    {
        return Err(Error::forbidden());
    }
    tx.commit().map_err(err)?;
    state.links.pending = None;
    state.links.publish(p.step.clone());
    Ok(())
}
pub(super) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_private_links_v1",
        1,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(owner) = owner.upgrade() else {
                return Ok(String::from("[]"));
            };
            let Some(index) = owner.private_executions.get() else {
                return Ok(String::from("[]"));
            };
            if !owner.current() {
                return Err(SqlError::InvalidQuery);
            }
            let state = index.0.read().map_err(|_| SqlError::InvalidQuery)?;
            let dir = &state.links;
            let kind = ctx.get::<String>(0)?;
            let pending = dir
                .pending
                .as_ref()
                .filter(|(thread, _)| *thread == std::thread::current().id())
                .map(|(_, p)| p);
            let rows = dir
                .rows
                .values()
                .chain(pending)
                .filter_map(|s| s.adapter(dir, &kind))
                .collect::<Vec<_>>();
            serde_json::to_string(&rows).map_err(|_| SqlError::InvalidQuery)
        },
    )
    .map_err(err)
}

pub(crate) fn views() -> std::collections::BTreeMap<String, String> {
    let mut views = std::collections::BTreeMap::new();
    for (table, kind, width) in [
        ("native_consultation_legs", "native", 11),
        ("sip_consultation_reservations", "sip", 13),
        ("native_consultation_joins", "join", 13),
    ] {
        let cols = (0..width)
            .map(|i| format!("json_extract(item.value,'$[{i}]')"))
            .collect::<Vec<_>>()
            .join(",");
        let name = format!("issued_{table}");
        let view=format!("CREATE VIEW {name} AS SELECT * FROM {table} UNION ALL SELECT {cols} FROM json_each(connect_private_links_v1('{kind}')) item");
        views.insert(name, view);
    }
    views.insert("issued_consultation_parents".into(),"CREATE VIEW issued_consultation_parents AS
        SELECT record_id,tenant_id,owner_id,command_type,conversation_id,session_id,digest,state,lease_owner,cancel_requested FROM operations
        UNION ALL SELECT i.value,connect_handoff_basis_v1(i.value,'tenant'),connect_handoff_basis_v1(i.value,'issuer'),
         connect_handoff_basis_v1(i.value,'command'),connect_handoff_basis_v1(i.value,'conversation'),
         connect_handoff_basis_v1(i.value,'session'),connect_handoff_basis_v1(i.value,'digest'),
         connect_handoff_basis_v1(i.value,'state'),connect_private_execution_v1(i.value,'attempt_id'),
         connect_handoff_basis_v1(i.value,'cancelled')
         FROM json_each(connect_handoff_records_v1()) i WHERE connect_handoff_basis_v1(i.value,'command')='session.consult'".into());
    views
}

#[test]
fn mounted_sip_snapshot_selects_exact_reserved_legs_before_signaling() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    let c = store.connection().unwrap();
    let owner = crate::authority_facts::active_owner(&c).unwrap();
    let index = owner.private_executions.get().unwrap();
    {
        let mut state = index.0.write().unwrap();
        for (session, name) in [("call", "one"), ("call", "two"), ("other", "three")] {
            state.links.publish(Arc::new(Step {
                origin: Origin {
                    tenant: 1,
                    actor: 2,
                    room: 3,
                    id: format!("parent-{name}"),
                    hash: "digest".into(),
                    restore: false,
                    session: session.into(),
                },
                runtime: "runtime".into(),
                at: 1,
                link: Link::Candidate(Candidate {
                    connection: name.into(),
                    tenant: Some("tenant".into()),
                    credential: "key".into(),
                    primary: "primary".into(),
                    endpoint: "endpoint".into(),
                    revision: 4,
                    device: "phone".into(),
                    participant: "callee".into(),
                    epoch: 8,
                    audience: json!([["host", "caller", 3], ["guest", "callee", 8]]).to_string(),
                    offer: None,
                    sip_policy: Some("{}".into()),
                }),
            }));
        }
    }
    let read =
        |session: &str, name: Option<&str>| sip::snapshot_connections(&c, session, name).unwrap();
    assert_eq!(read("call", None).len(), 2);
    assert_eq!(
        audience(&c, "one").unwrap().unwrap(),
        json!([["host", "caller", 3], ["guest", "callee", 8]]).to_string()
    );
    assert!(audience(&c, "unreserved").unwrap().is_none());
    assert!(read("call", Some("three")).is_empty());
    assert!(read("other", Some("one")).is_empty());
    let selected = read("call", Some("one"));
    assert_eq!(selected.len(), 1);
    let (row, identity, tenant) = &selected[0];
    assert_eq!(row.connection_id, "one");
    assert_eq!(row.session_id, "call");
    assert_eq!(row.participant_id, "callee");
    assert_eq!(row.membership_epoch, 8);
    assert_eq!(row.device_id, "phone");
    assert_eq!(row.state, "preparing");
    assert_eq!(
        (row.generation, row.revision, row.stream_revision),
        (1, 1, None)
    );
    assert_eq!(identity, "guest");
    assert_eq!(tenant, "tenant");
}
