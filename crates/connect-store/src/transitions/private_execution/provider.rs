//! Bind provider creation and export to the original private candidate.
//! Only observed closure can remove outstanding physical exposure.
use super::*;
use crate::runtime_membership::topology::attempts::control::{self as native_control, Parent};
use connect_durable::session_journal::Delivery;
use rusqlite::{functions::FunctionFlags, Error as SqlError};
use serde_json::{json, Value};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reservation {
    pub id: String,
    pub digest: String,
    pub attempt: String,
    pub candidate: String,
    pub credential: String,
    pub delegate: String,
    pub endpoint: String,
    pub description: String,
    pub audience: String,
    pub selection: String,
    pub view: String,
    pub watermark: u64,
    pub runtime: String,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Observation {
    Reserve(Box<Reservation>),
    Start(i64),
    Created(String),
    Export(String, i64),
    Uncertain,
    ExportUncertain,
    Delivered(String),
    Closed(String),
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Data {
    origin: Origin,
    at: i64,
    previous: [u8; 32],
    revision: i64,
    observation: Observation,
    progress: Option<Progress>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    provider: Data,
    seal: [u8; 32],
}
#[derive(Clone)]
pub(super) struct Provider {
    receipt: Arc<Reservation>,
    root: String,
    conversation: String,
    session: String,
    issuer: String,
    reserved: i64,
    pub(super) updated: i64,
    revision: i64,
    seal: [u8; 32],
    start: Option<i64>,
    created: Option<i64>,
    reference: Option<String>,
    uncertain: bool,
    export: Option<i64>,
    export_uncertain: bool,
    delivered: Option<i64>,
    closed: Option<i64>,
    pub(super) events: Vec<(u64, String)>,
}
impl Provider {
    pub(super) fn state(&self) -> OperationState {
        // An uncertain export is a fact of the context delivery. Only an
        // unconfirmed creation leaves the provider itself unknown.
        if self.uncertain {
            OperationState::Unknown
        } else if self.start.is_some() {
            OperationState::Preparing
        } else {
            OperationState::Accepted
        }
    }
    pub(super) fn unavailable(&self) -> bool {
        self.closed.is_some()
            || ((self.uncertain || self.export_uncertain) && self.delivered.is_none())
    }

    fn delivered(&self, runtime: &str) -> bool {
        self.receipt.runtime == runtime
            && self.start.is_some()
            && self.reference.is_some()
            && self.delivered.is_some()
            && self.closed.is_none()
    }

    pub(super) fn spent(&self) -> bool {
        self.start.is_some() && self.closed.is_none()
    }
    /// An unconfirmed creation has no captured instance whose end could be
    /// observed, so a later close is evidence only.
    pub(super) fn outstanding(&self) -> bool {
        self.start.is_some() && (self.closed.is_none() || self.uncertain)
    }
    pub(super) fn closing(&self) -> bool {
        self.spent() && !self.uncertain
    }
    pub(super) fn receipt(&self) -> Result<connect_protocol::ContextDelivery> {
        super::receipts::Observed {
            reservation: &self.receipt,
            session: &self.session,
            reference: self.reference.as_deref(),
            reserved: self.reserved,
            updated: self.updated,
            started: self.start.is_some(),
            created: self.created.is_some(),
            exported: self.export.is_some(),
            delivered: self.delivered.is_some(),
            uncertain: self.uncertain || self.export_uncertain,
            closed: self.closed.is_some(),
        }
        .view()
    }
    fn adapter(&self, kind: &str) -> Option<Value> {
        let r = &self.receipt;
        Some(match kind {
            "providers" => json!([
                r.id,
                self.root,
                r.candidate,
                r.runtime,
                r.digest,
                r.selection,
                r.audience,
                r.credential,
                r.delegate,
                r.endpoint,
                r.description,
                r.attempt,
                self.start.is_some(),
                self.start,
                self.uncertain,
                self.reference,
                self.created,
                self.export.is_some(),
                self.export,
                self.export_uncertain,
                self.delivered,
                self.closed
            ]),
            "deliveries" => json!([
                r.id,
                self.conversation,
                self.session,
                "vapi",
                r.watermark,
                r.view,
                super::receipts::Observed::state(
                    self.delivered.is_some(),
                    self.uncertain || self.export_uncertain,
                ),
                self.reference.as_ref().filter(|_| self.delivered.is_some()),
                self.reserved,
                self.updated,
                self.reserved,
                self.issuer,
                self.revision
            ]),
            _ => return None,
        })
    }
}
impl Data {
    fn event(&self) -> String {
        format!(
            "private_exec_provider_{}_{}",
            hex::encode(Sha256::digest(self.origin.id.as_bytes())),
            self.revision
        )
    }
    fn sign(&self, key: &Signer) -> Result<[u8; 32]> {
        let mut mac = key.clone();
        mac.update(&serde_json::to_vec(&("connect-private-provider/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let o = &self.origin;
        if o.restore
            || o.tenant <= 0
            || o.actor <= 0
            || o.room <= 0
            || self.at <= 0
            || !(1..=10).contains(&self.revision)
        {
            return Err(Error::storage());
        }
        let deliveries = if let Some(p) = &self.progress {
            vec![Delivery {
                recipient_k: o.actor,
                membership_epoch: Some(i64::try_from(p.epoch).map_err(err)?),
                projection: 1,
            }]
        } else if matches!(self.observation, Observation::Closed(_)) {
            vec![]
        } else {
            return Err(Error::storage());
        };
        Ok(Fact {
            tenant_k: o.tenant,
            actor_k: o.actor,
            conversation_k: Some(o.room),
            session_k: None,
            subject_kind: SUBJECT_PRIVATE_CONSULTATION,
            subject_k: session_address(o.tenant, o.actor, &o.id),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            revision: Some(
                self.progress
                    .as_ref()
                    .map_or(self.revision, |v| v.revision as i64),
            ),
            phase: Phase::Immediate {
                mutation_id: self.event(),
                digest: Sha256::digest(&body).into(),
            },
            deliveries,
            body,
        })
    }
}
pub(super) fn handles(entry: &Entry) -> bool {
    matches!(&entry.fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("private_exec_provider_"))
}
fn decode(entry: &Entry) -> Result<Signed> {
    let e: Signed = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if e.provider.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(e)
}
pub(super) fn check(entry: &Entry) -> Result<()> {
    decode(entry).map(|_| ())
}
pub(super) fn projection(body: &[u8]) -> Result<(Progress, String)> {
    let s: Signed = serde_json::from_slice(body).map_err(err)?;
    let id = s.provider.event();
    Ok((s.provider.progress.ok_or_else(Error::storage)?, id))
}
impl State {
    fn provider_step(&self, parent: &Parent, d: &Data) -> Result<(Provider, Progress)> {
        let p = &parent.progress;
        let a = &parent.admission;
        let old = self.providers.get(&p.record);
        let at = d.at;
        let physical = self.records.get(&p.record);
        if d.origin != super::control::origin(parent)
            || p.command != "session.consult"
            || at < parent.created
            || d.previous != old.map_or([0; 32], |v| v.seal)
            || d.revision != old.map_or(1, |v| v.revision + 1)
        {
            return Err(Error::storage());
        }
        let current = at < a.expires && p.state == OperationState::Accepted && physical.is_none();
        let mut n = match (&d.observation, old) {
            (Observation::Reserve(r), None) if current => {
                let candidate = self.links.candidate(&p.record).ok_or_else(Error::storage)?;
                let selection = json(&r.selection)?;
                let view: connect_protocol::ContextView =
                    serde_json::from_str(&r.view).map_err(err)?;
                if r.runtime != a.runtime
                    || r.candidate != candidate.connection
                    || r.digest != p.original_digest
                    || r.audience != candidate.audience
                    || candidate.offer.is_none()
                    || r.id.is_empty()
                    || r.attempt.is_empty()
                    || r.credential.is_empty()
                    || r.delegate.is_empty()
                    || r.endpoint.is_empty()
                    || r.view.len() > 65536
                    || view.watermark != r.watermark
                    || view.conversation_id != p.conversation
                    || !selection["private"].as_array().is_some_and(|members| {
                        members.iter().any(|m| {
                            m["connection_id"] == r.candidate
                                && m["credential_id"] == r.delegate
                                && m["participant_id"] == candidate.participant
                                && m["membership_epoch"] == candidate.epoch
                        })
                    })
                    || json(&r.description)?["id"] != r.endpoint
                    || self
                        .providers
                        .values()
                        .any(|v| v.receipt.id == r.id || v.receipt.attempt == r.attempt)
                {
                    return Err(Error::storage());
                }
                Provider {
                    receipt: Arc::new((**r).clone()),
                    root: p.record.clone(),
                    conversation: p.conversation.clone(),
                    session: p.session.clone(),
                    issuer: p.issuer.clone(),
                    reserved: at,
                    updated: at,
                    revision: 0,
                    seal: [0; 32],
                    start: None,
                    created: None,
                    reference: None,
                    uncertain: false,
                    export: None,
                    export_uncertain: false,
                    delivered: None,
                    closed: None,
                    events: Vec::new(),
                }
            }
            (step, Some(old)) if old.closed.is_none() => {
                let mut n = (**old).clone();
                match step {
                    Observation::Start(until)
                        if current && old.start.is_none() && *until > at && *until <= a.expires =>
                    {
                        n.start = Some(*until)
                    }
                    Observation::Created(key)
                        if old.start.is_some()
                            && old.reference.is_none()
                            && !key.is_empty()
                            && key.len() <= 512
                            && !self
                                .providers
                                .values()
                                .any(|v| v.reference.as_ref() == Some(key)) =>
                    {
                        n.created = Some(at);
                        n.reference = Some(key.clone());
                    }
                    Observation::Export(key, until)
                        if current
                            && old.reference.as_ref() == Some(key)
                            && old.export.is_none()
                            && !old.uncertain
                            && *until > at
                            && *until <= a.expires =>
                    {
                        n.export = Some(*until)
                    }
                    Observation::Uncertain
                        if old.start.is_some() && !old.uncertain && old.delivered.is_none() =>
                    {
                        n.uncertain = true
                    }
                    Observation::ExportUncertain
                        if old.export.is_some()
                            && !old.export_uncertain
                            && old.delivered.is_none() =>
                    {
                        n.export_uncertain = true
                    }
                    Observation::Delivered(key)
                        if old.reference.as_ref() == Some(key)
                            && old.export.is_some()
                            && old.delivered.is_none() =>
                    {
                        n.delivered = Some(at)
                    }
                    Observation::Closed(key) if old.reference.as_ref() == Some(key) => {
                        n.closed = Some(at)
                    }
                    _ => return Err(Error::storage()),
                }
                n
            }
            _ => return Err(Error::storage()),
        };
        n.updated = at;
        n.revision = d.revision;
        let mut next = p.clone();
        next.previous =
            parent.revision + physical.map_or(0, |v| v.events.len() as u64) + n.events.len() as u64;
        next.revision = next.previous.checked_add(1).ok_or_else(Error::storage)?;
        next.state = if p.state == OperationState::Unknown
            || physical.is_some_and(|a| a.uncertain || a.failure.is_some())
        {
            OperationState::Unknown
        } else {
            n.state()
        };
        Ok((n, next))
    }
    pub(super) fn restore_provider(
        &mut self,
        entry: &Entry,
        w: &Signer,
        controls: &native_control::State,
    ) -> Result<()> {
        let v = decode(entry)?;
        let d = v.provider;
        let parent = controls.parent(&d.origin.id).ok_or_else(Error::storage)?;
        let (mut next, p) = self.provider_step(&parent, &d)?;
        if d.sign(w)? != v.seal {
            return Err(Error::storage());
        }
        if let Some(saved) = &d.progress {
            if serde_json::to_vec(saved).map_err(err)? != serde_json::to_vec(&p).map_err(err)? {
                return Err(Error::storage());
            }
            next.events.push((p.revision, d.event()));
        }
        next.seal = v.seal;
        if matches!(d.observation, Observation::Reserve(_)) {
            let pair = self.receipts.check(&next.receipt.audience, entry.seq)?;
            self.receipts
                .install(&next.conversation, &next.root, pair, entry.seq);
        }
        self.providers.insert(d.origin.id, Arc::new(next));
        Ok(())
    }
}
pub(crate) fn installed(c: &Connection, id: &str) -> Result<bool> {
    Ok(native_control::parent(c, id)?.is_some())
}
pub(crate) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    observation: Observation,
    approve: impl FnOnce() -> bool,
) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
    let index = &bound.private_executions;
    let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
    let parent = native_control::parent(&tx, id)?.ok_or_else(Error::storage)?;
    let terminal = crate::runtime_membership::topology::settled(&tx, id)?.is_some();
    let at = crate::now();
    let until = match &observation {
        Observation::Reserve(_) => parent.admission.expires,
        Observation::Start(t) | Observation::Export(_, t) => *t,
        _ => i64::MAX,
    };
    if parent.admission.runtime != store.runtime_epoch() || at >= until {
        return Err(Error::forbidden());
    }
    let (mut data, mut next, p) = {
        let s = index.0.read().map_err(err)?;
        let old = s.providers.get(id);
        let d = Data {
            origin: super::control::origin(&parent),
            at,
            previous: old.map_or([0; 32], |v| v.seal),
            revision: old.map_or(1, |v| v.revision + 1),
            observation,
            progress: None,
        };
        let (next, p) = s.provider_step(&parent, &d)?;
        (d, next, p)
    };
    if !terminal {
        store
            .authority_writer_boundary
            .movement_notice(crate::OperationStateChange {
                owner_id: p.issuer.clone(),
                operation_id: p.operation.clone(),
                record_id: p.record.clone(),
                state: p.state.as_str().into(),
                revision: p.revision,
                conversation_id: Some(p.conversation.clone()),
                session_id: Some(p.session.clone()),
                progress: true,
            })?;
        next.events.push((p.revision, data.event()));
        data.progress = Some(p);
    }
    if next.closed.is_some() || next.uncertain || next.export_uncertain {
        store.authority_writer_boundary.stage_handoff_control(id)?;
    }
    next.seal = data.sign(&index.1)?;
    let env = Signed {
        provider: data,
        seal: next.seal,
    };
    let fact = env.provider.fact(serde_json::to_vec(&env).map_err(err)?)?;
    let starting = matches!(env.provider.observation, Observation::Start(_));
    let closing = matches!(env.provider.observation, Observation::Closed(_));
    let claim = format!("private-voice:{}", next.receipt.id);
    let reserved = matches!(env.provider.observation, Observation::Reserve(_))
        .then(|| writer.next_application_sequence(&tx))
        .transpose()
        .map_err(err)?;
    let tx = MovementTransaction::new(tx);
    let debit = store.reserve_journal_deliveries(&tx, fact.deliveries.len())?;
    writer.append_application(&tx, &fact).map_err(err)?;
    let mut s = index.0.write().map_err(err)?;
    if !approve()
        || !owner.current()
        || crate::now() >= until
        || s.providers.get(id).map_or([0; 32], |v| v.seal) != env.provider.previous
    {
        return Err(Error::forbidden());
    }
    let listed = reserved
        .map(|seq| Ok::<_, Error>((s.receipts.check(&next.receipt.audience, seq)?, seq)))
        .transpose()?;
    if starting {
        store.hold_voice_provider(&next.conversation, &next.session, claim.clone())?;
    }
    tx.commit().map_err(err)?;
    debit.committed();
    if let Some((pair, seq)) = listed {
        s.receipts
            .install(&next.conversation, &next.root, pair, seq);
    }
    s.providers.insert(id.into(), Arc::new(next));
    drop(s);
    if closing {
        store.retire_provider_release(
            &parent.progress.conversation,
            &parent.progress.session,
            claim,
        )?;
    }
    Ok(())
}

pub(super) fn find(c: &Connection, id: &str) -> Result<Option<Arc<Provider>>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let s = index.0.read().map_err(err)?;
    Ok(s.providers.get(id).cloned())
}
/// The delivery and provider projection come from one signed observation.
/// Re-read the same receipt after checking endpoint, credentials and export.
pub(crate) struct Delivered(Arc<Provider>);
impl Delivered {
    pub(crate) fn receipt(&self) -> (&Reservation, &str) {
        (&self.0.receipt, &self.0.conversation)
    }
    pub(crate) fn current(&self, c: &Connection) -> Result<bool> {
        Ok(find(c, &self.0.root)?.is_some_and(|now| Arc::ptr_eq(&now, &self.0)))
    }
}

pub(crate) fn delivered(c: &Connection, root: &str, runtime: &str) -> Result<Option<Delivered>> {
    crate::authority_facts::used_process_state();
    Ok(find(c, root)?
        .filter(|p| p.root == root && p.delivered(runtime))
        .map(Delivered))
}

pub(crate) fn spent(c: &Connection, id: &str) -> Result<bool> {
    Ok(find(c, id)?.is_some_and(|p| p.outstanding()))
}
/// The provider's owner still has time to report a creation, or holds the
/// created instance until it reports that instance's end.
pub(crate) fn owned(c: &Connection, id: &str) -> Result<bool> {
    Ok(find(c, id)?.is_some_and(|p| {
        p.closing() && (p.created.is_some() || p.start.is_some_and(|until| until > crate::now()))
    }))
}
pub(super) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_private_providers_v1",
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
            let s = index.0.read().map_err(|_| SqlError::InvalidQuery)?;
            let kind = ctx.get::<String>(0)?;
            let rows = s
                .providers
                .values()
                .filter_map(|p| p.adapter(&kind))
                .collect::<Vec<_>>();
            serde_json::to_string(&rows).map_err(|_| SqlError::InvalidQuery)
        },
    )
    .map_err(err)
}
pub(super) fn install(c: &Connection) -> Result<()> {
    for (table, name, kind, width) in [
        (
            "private_provider_contexts",
            "issued_private_provider_contexts",
            "providers",
            22,
        ),
        (
            "context_deliveries",
            "issued_private_context_deliveries",
            "deliveries",
            13,
        ),
    ] {
        let cols = (0..width)
            .map(|i| format!("json_extract(item.value,'$[{i}]')"))
            .collect::<Vec<_>>()
            .join(",");
        c.execute_batch(&format!("CREATE TEMP VIEW {name} AS SELECT * FROM main.{table} UNION ALL SELECT {cols} FROM json_each(connect_private_providers_v1('{kind}')) item;")).map_err(err)?;
    }
    Ok(())
}

impl Index {
    pub(crate) fn initial_releases(&self) -> Result<Vec<(String, String, String)>> {
        let s = self.0.read().map_err(err)?;
        let mut pending: Vec<_> = s
            .providers
            .values()
            .filter(|v| v.spent())
            .map(|v| {
                (
                    v.conversation.clone(),
                    v.session.clone(),
                    format!("private-voice:{}", v.receipt.id),
                )
            })
            .collect();
        pending.extend(s.sip.releases());
        Ok(pending)
    }
}

#[test]
fn provider_readiness_requires_exact_delivery_and_observes_closure_without_sql() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let mut c = store.connection().unwrap();
    let owner = crate::authority_facts::active_owner(&c).unwrap();
    let index = owner.private_executions.get().unwrap();
    let runtime = store.runtime_epoch();
    let mut context = Provider {
        receipt: Arc::new(Reservation {
            id: "delivery".into(),
            digest: "digest".into(),
            attempt: "a".into(),
            candidate: "peer".into(),
            credential: "key".into(),
            delegate: "delegate".into(),
            endpoint: "endpoint".into(),
            description: "{}".into(),
            audience: "[]".into(),
            selection: "{}".into(),
            view: "{}".into(),
            watermark: 1,
            runtime: runtime.into(),
        }),
        root: "root".into(),
        conversation: "room".into(),
        session: "call".into(),
        issuer: "alice".into(),
        reserved: 1,
        updated: 2,
        revision: 3,
        seal: [0; 32],
        start: Some(2),
        created: Some(3),
        reference: Some("ref".into()),
        uncertain: false,
        export: Some(4),
        export_uncertain: true,
        delivered: None,
        closed: None,
        events: Vec::new(),
    };
    let publish = |p: &Provider| {
        index
            .0
            .write()
            .unwrap()
            .providers
            .insert(p.root.clone(), Arc::new(p.clone()));
    };
    thread_local! {static READS:std::cell::Cell<u32>=const{std::cell::Cell::new(0)};}
    c.trace(Some(|_| READS.set(READS.get() + 1)));
    READS.set(0);
    publish(&context);
    assert!(context.unavailable());
    assert!(delivered(&c, "root", runtime).unwrap().is_none());
    context.delivered = Some(5);
    publish(&context);
    assert!(!context.unavailable());
    assert!(delivered(&c, "root", "old").unwrap().is_none());
    assert!(delivered(&c, "other", runtime).unwrap().is_none());
    let receipt = delivered(&c, "root", runtime).unwrap().unwrap();
    assert!(receipt.current(&c).unwrap());
    context.closed = Some(6);
    publish(&context);
    assert!(context.unavailable());
    assert!(!receipt.current(&c).unwrap());
    assert!(delivered(&c, "root", runtime).unwrap().is_none());
    c.trace(None);
    assert_eq!(READS.get(), 0);
}
