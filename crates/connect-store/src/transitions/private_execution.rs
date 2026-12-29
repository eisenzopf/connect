//! Private native plans, return bindings and physical observations. The issuing
//! writer can see its candidate while deriving the operation event. Other
//! readers see the last committed generation until the append succeeds.
use crate::{runtime_membership::topology::Progress, InstallationOwnership, Store};
use connect_protocol::transitions::{OperationRecord, OperationState};
use hmac::{Hmac, Mac};
type Signer = Hmac<Sha256>;
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_PRIVATE_CONSULTATION},
    MovementTransaction,
};
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU8, Ordering},
        Arc, RwLock, Weak,
    },
    thread::ThreadId,
};
pub(crate) mod candidate;
pub(super) mod consultation;
mod control;
#[cfg(test)]
pub(crate) mod fixture;
pub(crate) mod floor;
pub(crate) mod links;
pub(crate) mod provider;
pub(crate) mod sip;
pub(crate) mod standing;
#[cfg(test)]
pub(crate) use control::LOSE_ANSWER;
pub(crate) use control::{
    audience_cut, awaits_provider, bind_return, hand_out, hydrate, initializing, issued_return,
    physical, prepare_parent, provider_ending, AudienceCut, IssuedReturn, Physical, Return,
};
mod readers;
pub(crate) mod receipts;
mod streams;
mod unchanged;
use crate::runtime_membership::topology::attempts::media;
pub(crate) use readers::{install, register};
pub(super) use unchanged::problem as not_applied;
pub(crate) use unchanged::Proof as NotApplied;

fn err<T>(_: T) -> Error {
    Error::storage()
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    pub attempt: String,
    pub effect: String,
    pub plan: String,
    pub selection: String,
    pub digest: String,
    pub worker: String,
    pub until: i64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    pub source: String,
    pub context: String,
    pub audience: String,
}
/// The call the server restored because the agent or the consultant was gone.
/// It belongs to the consultation's own record and is nobody's operation.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct End {
    pub plan: String,
    pub selection: String,
    pub observation: String,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Change {
    Return {
        target: Target,
        credential: String,
        runtime: String,
    },
    Prepare {
        plan: Plan,
        credential: String,
        runtime: String,
        expires: i64,
    },
    Restore(Plan),
    Begin,
    Uncertain,
    /// The media engine proved that the submitted switch changed nothing.
    NotApplied,
    Applied(String),
    Decoded,
    Failure(String),
    Ended(End),
}
#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Origin {
    tenant: i64,
    actor: i64,
    room: i64,
    id: String,
    hash: String,
    restore: bool,
    session: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    origin: Origin,
    version: i64,
    at: i64,
    ordinary_anchor: i64,
    change: Change,
    progress: Option<Progress>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    media: Vec<media::Shift>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    data: Evidence,
    seal: [u8; 32],
}
impl Evidence {
    fn sign(&self, w: &Signer) -> Result<[u8; 32]> {
        let mut mac = w.clone();
        mac.update(&serde_json::to_vec(&("private-execution/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }
    fn event_id(&self) -> String {
        format!(
            "private_exec_{}_{}",
            hex::encode(Sha256::digest(self.origin.id.as_bytes())),
            self.version
        )
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let o = &self.origin;
        if o.tenant <= 0
            || o.actor <= 0
            || o.room <= 0
            || o.id.is_empty()
            || o.hash.is_empty()
            || !(1..=7).contains(&self.version)
            || self.at <= 0
            || self.ordinary_anchor < 0
            || (!self.media.is_empty()
                && !matches!(self.change, Change::Applied(_) | Change::Ended(_)))
        {
            return Err(Error::storage());
        }
        let (revision, deliveries) = match (&self.progress, &self.change) {
            (None, Change::Return { .. }) if self.ordinary_anchor == 0 => (1, Vec::new()),
            // Nobody's operation changes, so nobody's operation list does.
            (None, Change::Ended(_) | Change::Decoded | Change::Failure(_))
                if self.ordinary_anchor == 0 && !o.restore =>
            {
                (self.version, Vec::new())
            }
            (Some(p), change)
                if !matches!(change, Change::Return { .. } | Change::Ended(_))
                    && p.record == o.id
                    && p.session == o.session
                    && p.original_digest == o.hash
                    && p.epoch > 0
                    && p.revision == p.previous.checked_add(1).ok_or_else(Error::storage)?
                    && p.command
                        == (if o.restore {
                            "session.consult.return"
                        } else {
                            "session.consult"
                        })
                    && matches!(p.state, OperationState::Preparing | OperationState::Unknown)
                    && p.result.is_none()
                    && p.cancelled_by.is_none()
                    && !p.preparing
                    && p.retirements.is_empty() =>
            {
                (
                    i64::try_from(p.revision).map_err(err)?,
                    vec![connect_durable::session_journal::Delivery {
                        recipient_k: o.actor,
                        membership_epoch: Some(p.epoch.try_into().map_err(err)?),
                        projection: 1,
                    }],
                )
            }
            _ => return Err(Error::storage()),
        };
        Ok(Fact {
            tenant_k: o.tenant,
            actor_k: o.actor,
            conversation_k: Some(o.room),
            session_k: None,
            subject_kind: SUBJECT_PRIVATE_CONSULTATION,
            subject_k: session_address(o.tenant, o.actor, &o.id),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            revision: Some(revision),
            phase: Phase::Immediate {
                mutation_id: self.event_id(),
                digest: Sha256::digest(&body).into(),
            },
            deliveries,
            body,
        })
    }
}
fn decode(entry: &Entry) -> Result<Envelope> {
    let e: Envelope = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if e.data.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(e)
}
pub(crate) fn projection(body: &[u8]) -> Result<(Progress, String)> {
    let Ok(env) = serde_json::from_slice::<Envelope>(body) else {
        return provider::projection(body);
    };
    let id = env.data.event_id();
    Ok((env.data.progress.ok_or_else(Error::storage)?, id))
}
pub(super) fn project(c: &Connection, record: &mut OperationRecord) -> Result<()> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(());
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(());
    };
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let s = index.0.read().map_err(err)?;
    let a = s
        .staged
        .as_ref()
        .filter(|(thread, a)| {
            *thread == std::thread::current().id() && a.origin.id == record.record_id
        })
        .map(|(_, a)| a)
        .or_else(|| s.records.get(&record.record_id));
    if let Some(a) = a {
        record.updated_at = record.updated_at.max(a.at);
        record.revision = record
            .revision
            .checked_add(a.events.len() as u64)
            .filter(|x| *x < 9_007_199_254_740_991)
            .ok_or_else(Error::storage)?;
    }
    Ok(())
}
pub(super) fn owns(c: &Connection, id: &str) -> Result<bool> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(false);
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(false);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    let state = index.0.read().map_err(err)?;
    Ok(state.records.contains_key(id))
}

pub(super) fn publishing(c: &Connection, id: &str) -> Result<bool> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(false);
    };
    let Some(bound) = owner.session_writer.get() else {
        return Ok(false);
    };
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let s = bound.private_executions.0.read().map_err(err)?;
    Ok(s.staged
        .as_ref()
        .is_some_and(|(thread, a)| *thread == std::thread::current().id() && a.origin.id == id))
}
/// The bounded progress list is also restored before a writer is bound.
pub(super) fn events(c: &Connection, record: &str) -> Result<Vec<(i64, String)>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(Vec::new());
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(Vec::new());
    };
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let s = index.0.read().map_err(err)?;
    let a = s
        .staged
        .as_ref()
        .filter(|(thread, a)| *thread == std::thread::current().id() && a.origin.id == record)
        .map(|(_, a)| a)
        .or_else(|| s.records.get(record));
    Ok(a.map(|a| a.events.clone()).unwrap_or_default())
}
impl Store {
    pub fn validate_private_execution(entry: &Entry) -> Result<()> {
        if links::matches(entry) {
            return links::check(entry);
        }
        if sip::handles(entry) {
            return sip::check(entry);
        }
        if provider::handles(entry) {
            return provider::check(entry);
        }
        decode(entry).map(|_| ())
    }
}

#[derive(Clone)]
struct Attempt {
    origin: Origin,
    version: i64,
    at: i64,
    uncertain: bool,
    credential: String,
    runtime: String,
    expires: i64,
    target: Option<Arc<Target>>,
    plan: Option<Arc<Plan>>,
    remote: Option<Arc<str>>,
    started: bool,
    unchanged: bool,
    /// Set once a begin gave its caller the attempt, and never cleared. It
    /// outlives the attempt and every token made from it.
    handed_out: Arc<AtomicBool>,
    /// Whether the call is still open to everybody: see `AudienceCut`. Kept
    /// in this process only, beside the record.
    cut: Arc<AtomicU8>,
    applied: Option<Arc<String>>,
    decoded: bool,
    failure: Option<String>,
    ended: Option<Arc<End>>,
    events: Vec<(i64, String)>,
}
fn json(text: &str) -> Result<serde_json::Value> {
    if text.len() > 32768 {
        return Err(Error::storage());
    }
    serde_json::from_str(text).map_err(err)
}
#[derive(Default)]
struct State {
    links: links::Directory,
    sip: sip::Directory,
    providers: HashMap<String, Arc<provider::Provider>>,
    receipts: receipts::Receipts,
    records: HashMap<String, Arc<Attempt>>,
    native_candidates: HashMap<String, candidate::Issued>,
    /// Consultations whose private device was shut off in this process. No
    /// later device of the same person is let in for them.
    shut_off: HashSet<String>,
    attempts: HashSet<String>,
    effects: HashSet<String>,
    returning: HashMap<String, String>,
    // Prepared consultations by the exact physical remote they hold.
    remotes: HashMap<Arc<str>, Vec<String>>,
    staged: Option<(ThreadId, Arc<Attempt>)>,
}
impl State {
    fn next(&self, e: &Evidence) -> Result<Attempt> {
        let id = &e.origin.id;
        let old = self.records.get(id);
        if old.map_or(1, |a| a.version + 1) != e.version
            || old.is_some_and(|a| a.origin != e.origin)
        {
            return Err(Error::storage());
        }
        let bind = |credential: &String, runtime: &String| Attempt {
            origin: e.origin.clone(),
            version: 1,
            at: e.at,
            uncertain: false,
            credential: credential.clone(),
            runtime: runtime.clone(),
            expires: 0,
            target: None,
            plan: None,
            remote: None,
            started: false,
            unchanged: false,
            handed_out: Default::default(),
            cut: Default::default(),
            applied: None,
            decoded: false,
            failure: None,
            ended: None,
            events: Vec::new(),
        };
        let mut a = match (&e.change, old) {
            (
                Change::Prepare {
                    credential,
                    runtime,
                    plan,
                    expires,
                },
                None,
            ) if !e.origin.restore && *expires > e.at => {
                let mut a = bind(credential, runtime);
                a.expires = *expires;
                a.plan = Some(Arc::new(plan.clone()));
                a
            }
            (
                Change::Return {
                    credential,
                    runtime,
                    target,
                },
                None,
            ) if e.origin.restore => {
                if target.source.is_empty() || target.source == *id {
                    return Err(Error::storage());
                }
                serde_json::from_str::<serde_json::Value>(&target.context).map_err(err)?;
                serde_json::from_str::<serde_json::Value>(&target.audience).map_err(err)?;
                let mut a = bind(credential, runtime);
                a.target = Some(Arc::new(target.clone()));
                a
            }
            (_, Some(before)) => {
                let mut a = (**before).clone();
                // A return can't restore a call that is already restored.
                if matches!(
                    e.change,
                    Change::Restore(_) | Change::Begin | Change::Applied(_)
                ) && a.target.as_ref().is_some_and(|t| self.ended(&t.source))
                {
                    return Err(Error::storage());
                }
                match &e.change {
                    Change::Restore(p) if a.target.is_some() && a.plan.is_none() => {
                        a.plan = Some(Arc::new(p.clone()))
                    }
                    Change::Begin if !a.started && a.plan.is_some() => {
                        if let Some(t) = &a.target {
                            if self.returning.contains_key(&t.source) {
                                return Err(Error::storage());
                            }
                        }
                        a.started = true;
                    }
                    Change::Uncertain if a.submitted() && !a.uncertain && a.applied.is_none() => {
                        a.uncertain = true
                    }
                    Change::NotApplied if a.submitted() && !a.uncertain && a.applied.is_none() => {
                        a.unchanged = true
                    }
                    Change::Applied(v) if a.submitted() && a.applied.is_none() => {
                        json(v)?;
                        a.applied = Some(Arc::new(v.clone()));
                    }
                    Change::Decoded if a.applied.is_some() && !a.decoded && a.target.is_none() => {
                        a.decoded = true
                    }
                    Change::Failure(reason)
                        if a.applied.is_some()
                            && a.failure.is_none()
                            && a.target.is_none()
                            && matches!(
                                reason.as_str(),
                                "timeout"
                                    | "cancelled"
                                    | "primary-ended"
                                    | "remote-ended"
                                    | "consultant-ended"
                                    | "already-restored"
                                    | "native-confirmation-lost"
                            ) =>
                    {
                        a.failure = Some(reason.clone())
                    }
                    Change::Ended(end)
                        if a.applied.is_some() && a.target.is_none() && !self.returned(id) =>
                    {
                        a.ended = Some(Arc::new(end.clone()))
                    }
                    _ => return Err(Error::storage()),
                }
                a
            }
            _ => return Err(Error::storage()),
        };
        a.version = e.version;
        a.at = e.at;
        if e.progress.is_some() {
            if a.events.last().is_some_and(|(n, _)| *n > e.ordinary_anchor) {
                return Err(Error::storage());
            }
            a.events.push((e.ordinary_anchor, e.event_id()));
        }
        if a.credential.is_empty() || a.runtime.is_empty() {
            return Err(Error::storage());
        }
        if let Change::Prepare { plan: p, .. } | Change::Restore(p) = &e.change {
            let v = json(&p.plan)?;
            let selection = json(&p.selection)?;
            if !a.origin.restore {
                a.remote = selection["remote"]["connection_id"].as_str().map(Arc::from);
            }
            if !v.is_object()
                || (!e.origin.restore && v["operation_id"].as_str() != Some(id.as_str()))
                || p.worker.is_empty()
                || p.until <= e.at
                || p.attempt.is_empty()
                || p.effect.is_empty()
                || self.attempts.contains(&p.attempt)
                || self.effects.contains(&p.effect)
                || p.digest != hex::encode(Sha256::digest(p.plan.as_bytes()))
            {
                return Err(Error::storage());
            }
        }
        Ok(a)
    }
    fn publish(&mut self, a: Arc<Attempt>) {
        if a.version == 1 {
            if let Some(remote) = &a.remote {
                self.remotes
                    .entry(remote.clone())
                    .or_default()
                    .push(a.origin.id.clone());
            }
        }
        if let Some(p) = &a.plan {
            self.effects.insert(p.effect.clone());
            self.attempts.insert(p.attempt.clone());
        }
        if let Some(t) = &a.target {
            if a.submitted() {
                self.returning.insert(t.source.clone(), a.origin.id.clone());
            } else if a.unchanged {
                // The consultation is still private. Another return may begin.
                self.returning.remove(&t.source);
            }
        }
        self.records.insert(a.origin.id.clone(), a);
    }
}
pub(crate) struct Index(RwLock<State>, Signer);
#[cfg(test)]
impl Index {
    /// Takes the prepared media switch of `id` out of memory. The returned
    /// call puts it back, as if it had been prepared at that moment.
    pub(crate) fn hide_for_test(self: &Arc<Self>, id: &str) -> impl FnOnce() + 'static {
        let (index, id) = (self.clone(), id.to_owned());
        let attempt = index.0.write().unwrap().records.remove(&id).unwrap();
        move || {
            index.0.write().unwrap().records.insert(id, attempt);
        }
    }
}

fn origin(c: &Connection, id: &str) -> Result<Origin> {
    c.query_row("SELECT i.durable_tenant_k,i.durable_principal_k,v.conversation_k,o.digest,
             o.command_type='session.consult.return',o.session_id
         FROM operations o JOIN identities i ON i.id=o.owner_id AND i.tenant_id=o.tenant_id JOIN conversations v ON v.id=o.conversation_id AND v.tenant_id=o.tenant_id
         WHERE o.record_id=?1 AND o.ledger_version=1 AND o.command_type IN ('session.consult','session.consult.return')",
         [id],|r|Ok(Origin{tenant:r.get(0)?,actor:r.get(1)?,room:r.get(2)?,id:id.into(),hash:r.get(3)?,restore:r.get(4)?,session:r.get(5)?})).map_err(err)
}
impl Index {
    pub(crate) fn restore(c: &Connection, owner: &InstallationOwnership) -> Result<Arc<Self>> {
        crate::runtime_membership::topology::attempts::restore(c, owner)?;
        owner
            .private_executions
            .get()
            .cloned()
            .ok_or_else(Error::storage)
    }
}

/// Replayed by the same ordered reader as handoffs. A later handoff may
/// depend on a private gate revision, or a return on a handoff's revision.
#[derive(Default)]
pub(crate) struct Replay(State, crate::identity::History);
impl Replay {
    pub(crate) fn original_issuer(
        &mut self,
        c: &Connection,
        seq: i64,
        id: &str,
    ) -> Result<crate::identity::directory::Person> {
        self.1.before(c, seq)?.identities.get(id).map_err(err)
    }
    pub(crate) fn original_room(
        &mut self,
        c: &Connection,
        seq: i64,
        id: &str,
        tenant: &str,
        address: (i64, i64),
    ) -> Result<bool> {
        self.1.matches_room(c, seq, id, tenant, address)
    }
    pub(crate) fn apply(
        &mut self,
        c: &Connection,
        entry: &Entry,
        w: &Signer,
        media: &mut media::Index,
        controls: &crate::runtime_membership::topology::attempts::control::State,
    ) -> Result<()> {
        let s = &mut self.0;
        if links::matches(entry) {
            return s.links.restore(c, entry, w, controls);
        }
        if sip::handles(entry) {
            return s.restore_sip(c, entry, w, controls, media, &mut self.1);
        }
        if provider::handles(entry) {
            return s.restore_provider(entry, w, controls);
        }
        let e = decode(entry)?;
        if e.data.sign(w)? != e.seal {
            return Err(Error::storage());
        }
        let mut parent = controls.parent(&e.data.origin.id);
        if let Some(p) = parent.as_mut() {
            p.revision += s
                .providers
                .get(&e.data.origin.id)
                .map_or(0, |v| v.events.len() as u64);
        }
        if let Some(p) = &parent {
            control::validate(
                p,
                &e.data,
                s.records.get(&e.data.origin.id).map(Arc::as_ref),
            )?;
        } else if e.data.version == 1 && origin(c, &e.data.origin.id)? != e.data.origin {
            return Err(Error::storage());
        }
        let next = s.next(&e.data)?;
        if let Some(p) = parent {
            if next.runtime != p.admission.runtime
                // Later versions inherit the checked credential unchanged.
                // A withdrawal cannot erase an already attempted effect.
                || (next.version == 1 && !self.1.matches_credential(
                    c,
                    entry.seq,
                    &next.credential,
                    &p.progress.issuer,
                )?)
            {
                return Err(Error::storage());
            }
        } else if next.version == 1 {
            let valid:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM operations o
                        JOIN main.credentials k ON k.id=?2 AND k.identity_id=o.owner_id
                        WHERE o.record_id=?1 AND (?3 IS NULL OR EXISTS(
                          SELECT 1 FROM operations p WHERE p.record_id=?3 AND p.command_type='session.consult'
                          AND p.tenant_id=o.tenant_id AND p.conversation_id=o.conversation_id AND p.session_id=o.session_id)))",
                        params![next.origin.id,next.credential,next.target.as_ref().map(|t|&t.source)],|r|r.get(0)).map_err(err)?;
            if !valid {
                return Err(Error::storage());
            }
        }
        if let Change::Prepare { plan, .. } | Change::Restore(plan) = &e.data.change {
            let collision:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM main.operation_effects WHERE id=?1
                        OR (operation_record_id=?2 AND provider IN ('native-consultation','native-consultation-return')))",
                        params![plan.effect,next.origin.id],|r|r.get(0)).map_err(err)?;
            if collision {
                return Err(Error::storage());
            }
        }

        if let Some(capture) = streams::Observation::of(&next, &e.data.change)? {
            for stream in capture.fold(c, media, &e.data.media)? {
                media.insert(stream.connection.clone(), stream);
            }
        }
        s.publish(Arc::new(next));
        Ok(())
    }
    pub(crate) fn install(self, owner: &InstallationOwnership, signer: Signer) -> Result<()> {
        // Every record is read. The chart now says what each lost call holds.
        self.0.sip.check_restart(owner.runtime_epoch())?;
        owner
            .private_executions
            .get_or_init(|| Arc::new(Index(RwLock::new(self.0), signer)));
        Ok(())
    }
}

pub(super) struct Pending {
    candidate: Arc<Attempt>,
    index: Arc<Index>,
    owner: Arc<InstallationOwnership>,
    fact: Fact,
    streams: Vec<Arc<media::Projection>>,
    deadline: i64,
}
impl Drop for Pending {
    fn drop(&mut self) {
        let mut state = self.index.0.write().unwrap_or_else(|e| e.into_inner());
        if state
            .staged
            .as_ref()
            .is_some_and(|(_, v)| Arc::ptr_eq(v, &self.candidate))
        {
            state.staged = None;
        }
    }
}
pub(super) fn stage(
    store: &Store,
    c: &Connection,
    id: &str,
    change: Change,
) -> Result<Option<Pending>> {
    stage_inner(store, c, id, change, None)
}

pub(super) fn observed(
    store: &Store,
    c: &Connection,
    id: &str,
    observation: &str,
    metadata: &connect_protocol::native_audience::AudienceMetadata,
) -> Result<Option<Pending>> {
    stage_inner(
        store,
        c,
        id,
        Change::Applied(observation.into()),
        Some(metadata),
    )
}

/// Record that the server restored the call. Nobody's rights are asked here:
/// the audio is already back, and the record only says so.
pub(super) fn ended(
    store: &Store,
    c: &Connection,
    consultation: &str,
    end: End,
    metadata: &connect_protocol::native_audience::AudienceMetadata,
) -> Result<Option<Pending>> {
    stage_inner(store, c, consultation, Change::Ended(end), Some(metadata))
}

fn missing_attempt() -> Error {
    Error::new(
        "reconciliation-required",
        "Installed movement requires its original journal reservation",
    )
}

/// Historical rows may witness a read. They cannot authorize an installed
/// worker to issue, finish or reconstruct an attempt outside the journal.
pub(super) fn require_standalone(c: &Connection) -> Result<()> {
    if crate::runtime_membership::topology::attempts::installed(c) {
        return Err(missing_attempt());
    }
    Ok(())
}

fn stage_inner(
    store: &Store,
    c: &Connection,
    id: &str,
    change: Change,
    metadata: Option<&connect_protocol::native_audience::AudienceMetadata>,
) -> Result<Option<Pending>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(bound) = owner.session_writer.get() else {
        return Ok(None);
    };
    let index = bound.private_executions.clone();
    let previous = index.0.read().map_err(err)?.records.get(id).cloned();
    if previous.is_none() && !matches!(change, Change::Return { .. } | Change::Prepare { .. }) {
        return Err(missing_attempt());
    }
    let at = crate::now();
    let mut parent = control::original(c, id)?;
    if let Some(p) = parent.as_mut() {
        p.revision += provider::find(c, id)?.map_or(0, |v| v.events.len() as u64)
    }
    let origin = if let Some(p) = &parent {
        control::origin(p)
    } else {
        origin(c, id)?
    };
    let mut deadline = i64::MAX;
    match &change {
        Change::Return {
            target,
            credential,
            runtime,
        } => {
            crate::identity::actor_from_connection(c, credential)?;
            let valid: bool = c
                .query_row(
                    include_str!("private_execution/return.sql"),
                    params![
                        id,
                        target.source,
                        credential,
                        runtime,
                        origin.hash,
                        target.context,
                        target.audience
                    ],
                    |r| r.get(0),
                )
                .map_err(err)?;
            if !valid {
                return Err(Error::forbidden());
            }
        }
        Change::Prepare {
            plan,
            expires,
            credential,
            ..
        } => {
            let valid = if let Some(p) = &parent {
                p.progress.state == OperationState::Accepted
                    && p.admission.expires >= *expires
                    && p.admission.runtime == store.runtime_epoch()
                    && crate::identity::actor_from_connection(c, credential)?.identity_id
                        == p.progress.issuer
                    && bound
                        .prior_operations
                        .consultation_effect_available(id, &plan.effect)
            } else {
                c.query_row("SELECT EXISTS(SELECT 1 FROM operations o
                JOIN credentials k ON k.id=?2 AND k.identity_id=o.owner_id AND k.revoked=0
                WHERE o.record_id=?1 AND o.state IN ('accepted','preparing') AND o.lease_owner IS NULL AND o.expires_at>=?4 AND NOT EXISTS(SELECT 1 FROM main.operation_effects e WHERE e.id=?3 OR e.operation_record_id=o.record_id))",
                params![id,credential,plan.effect,expires],|r|r.get(0)).map_err(err)?
            };
            if !valid {
                return Err(Error::forbidden());
            }
            deadline = (*expires).min(plan.until);
        }
        Change::Begin => {
            // The original lease has already crossed the issue boundary.
            // This is an attempt to reconcile, never another dispatch event.
            if previous
                .as_ref()
                .is_some_and(|a| !a.origin.restore && a.started)
            {
                return Err(Error::new(
                    "reconciliation-required",
                    "Native consultation already attempted",
                ));
            }
            // A signed consultation could not have a return before the
            // installed writer. State::next arbitrates its single Begin,
            // including on replay. Imported roots still need the old proof.
            if let Some(t) = previous.as_ref().and_then(|a| a.target.as_ref()) {
                if control::original(c, &t.source)?.is_none() {
                    let spent: bool = c
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM main.native_consultation_returns
                    WHERE consultation_record_id=?1 AND started=1)",
                            [&t.source],
                            |r| r.get(0),
                        )
                        .map_err(err)?;
                    if spent {
                        return Err(Error::forbidden());
                    }
                }
            }
        }
        _ => (),
    }
    // These are the same commit-time owner and media fences as the
    // reservation and private lifetime trigger paths for historical rows.
    let reserve = matches!(change, Change::Return { .. } | Change::Prepare { .. });
    let route = match (&change, previous.as_deref()) {
        (Change::Begin | Change::NotApplied, Some(a)) if !a.origin.restore => Some(id),
        (Change::Failure(reason), Some(a)) if !a.origin.restore && links::ends_pair(reason) => {
            Some(id)
        }
        // An unclear return may already have joined the agent to the customer.
        (Change::Applied(_) | Change::Uncertain, Some(a)) => {
            a.target.as_ref().map(|t| t.source.as_str())
        }
        (Change::Ended(_), Some(_)) => Some(id),
        _ => None,
    };
    if reserve || route.is_some() {
        store.authority_writer_boundary.stage_handoff_attempt(
            &origin.session,
            id,
            reserve,
            route,
        )?;
    }
    // The commit that closes the call's audience ends the routes between the
    // caller and everybody but the consulted person. For a consulted device
    // that is the record of the switch, or of a switch nobody can vouch for.
    // Until then the media engine has changed nothing and the call goes on.
    let late = match &change {
        Change::Prepare { plan, .. } if !origin.restore => {
            floor::closes_at_the_switch(c, id, &origin.session, &json(&plan.selection)?)?
        }
        _ => false,
    };
    if matches!(change, Change::Prepare { .. }) {
        tracing::debug!(target: "connect_store::private_execution", original = %id,
            at_the_switch = late, "When this consultation closes its call");
    }
    let closes = match (&change, previous.as_deref()) {
        (Change::Prepare { .. }, _) => !late,
        (Change::Applied(_) | Change::Uncertain, Some(a)) => {
            a.target.is_none() && !a.origin.restore
        }
        _ => false,
    };
    if closes {
        if let Some(primary) = floor::primary(c, id)? {
            store
                .authority_writer_boundary
                .stage_private_context(&primary)?;
        }
    }
    // Use the same allocation prefix as the journal INSERT. The writer
    // holds this transaction through append, including gaps after pruning.
    let (progress, ordinary_anchor) = if matches!(
        change,
        Change::Return { .. } | Change::Ended(_) | Change::Decoded | Change::Failure(_)
    ) {
        (None, 0)
    } else if let Some(parent) = &parent {
        let p = control::basis(parent, previous.as_deref(), &change)?;
        store
            .authority_writer_boundary
            .movement_notice(crate::OperationStateChange {
                owner_id: p.issuer.clone(),
                operation_id: p.operation.clone(),
                record_id: id.to_owned(),
                state: p.state.as_str().into(),
                revision: p.revision,
                conversation_id: Some(p.conversation.clone()),
                session_id: Some(p.session.clone()),
                progress: true,
            })?;
        let anchor = i64::try_from(p.revision).map_err(err)?;
        (Some(p), anchor)
    } else {
        let anchor = crate::events::high_watermark(c)?;
        let (operation,issuer,conversation,participant,epoch,previous,state):(String,String,String,String,u64,u64,String)=
            c.query_row("SELECT o.operation_id,o.owner_id,o.conversation_id,m.participant_id,m.membership_epoch,o.revision+COALESCE(connect_private_execution_v1(o.record_id,'steps'),0),o.state
                FROM private_execution_operations o JOIN operation_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
                WHERE o.record_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).map_err(err)?;
        let state = if matches!(change, Change::Uncertain) || state == "unknown" {
            OperationState::Unknown
        } else if state == "preparing"
            || (state == "accepted"
                && matches!(change, Change::Prepare { .. } | Change::Restore(_)))
        {
            OperationState::Preparing
        } else {
            return Err(Error::forbidden());
        };
        let revision = previous.checked_add(1).ok_or_else(Error::storage)?;
        store
            .authority_writer_boundary
            .movement_notice(crate::OperationStateChange {
                owner_id: issuer.clone(),
                operation_id: operation.clone(),
                record_id: id.into(),
                state: state.as_str().into(),
                revision,
                conversation_id: Some(conversation.clone()),
                session_id: Some(origin.session.clone()),
                progress: true,
            })?;
        (
            Some(Progress {
                record: id.into(),
                operation,
                issuer,
                conversation,
                participant,
                epoch,
                previous,
                revision,
                state,
                command: (if origin.restore {
                    "session.consult.return"
                } else {
                    "session.consult"
                })
                .into(),
                session: origin.session.clone(),
                original_digest: origin.hash.clone(),
                preparing: false,
                cancelled_by: None,
                retirements: Vec::new(),
                result: None,
            }),
            anchor,
        )
    };
    let capture = match previous.as_deref() {
        Some(saved) => streams::Observation::of(saved, &change)?,
        None => None,
    };
    let (media, streams) = if let Some(capture) = capture {
        let media = capture.capture(c, metadata.ok_or_else(Error::storage)?)?;
        let streams = {
            let prior = media::directory(&owner)?.read().map_err(err)?;
            capture.fold(c, &prior, &media)?
        };
        for stream in &streams {
            store
                .authority_writer_boundary
                .stage_observed_stream(&stream.connection)?;
        }
        (media, streams)
    } else {
        (Vec::new(), Vec::new())
    };
    let data = Evidence {
        origin,
        media,
        version: previous.as_ref().map_or(1, |a| a.version + 1),
        at,
        ordinary_anchor,
        change,
        progress,
    };
    if let Some(parent) = &parent {
        control::validate(parent, &data, previous.as_deref())?;
    }
    let env = Envelope {
        seal: data.sign(&index.1)?,
        data,
    };
    let fact = env.data.fact(serde_json::to_vec(&env).map_err(err)?)?;
    let candidate = {
        let mut state = index.0.write().map_err(err)?;
        if state.staged.is_some() {
            return Err(Error::storage());
        }
        let next = Arc::new(state.next(&env.data)?);
        if late {
            next.opens_until_the_switch();
        }
        state.staged = Some((std::thread::current().id(), next.clone()));
        next
    };
    Ok(Some(Pending {
        candidate,
        index,
        owner,
        fact,
        streams,
        deadline,
    }))
}
pub(super) fn limit(pending: Option<Pending>, until: i64) -> Option<Pending> {
    pending.map(|mut value| {
        value.deadline = value.deadline.min(until);
        value
    })
}
pub(super) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    pending: Option<Pending>,
) -> Result<()> {
    commit_if(store, tx, pending, || Ok(()))
}

pub(super) fn commit_if(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    pending: Option<Pending>,
    approve: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let Some(pending) = pending else {
        approve()?;
        return tx.commit().map_err(err);
    };
    let w = pending
        .owner
        .session_writer
        .get()
        .and_then(|v| v.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let tx = MovementTransaction::new(tx);
    let debit = store.reserve_journal_deliveries(&tx, pending.fact.deliveries.len())?;
    w.append_application(&tx, &pending.fact).map_err(err)?;
    if !pending.owner.current() || crate::now() >= pending.deadline {
        return Err(Error::forbidden());
    }
    let mut index = pending.index.0.write().map_err(err)?;
    let (issuer, a) = index.staged.as_ref().ok_or_else(Error::storage)?;
    if *issuer != std::thread::current().id() || !Arc::ptr_eq(a, &pending.candidate) {
        return Err(Error::storage());
    }
    let (_, a) = index.staged.take().ok_or_else(Error::storage)?;
    let streams = if pending.streams.is_empty() {
        None
    } else {
        Some(media::directory(&pending.owner)?.write().map_err(err)?)
    };
    approve()?;
    if !pending.owner.current() || crate::now() >= pending.deadline {
        return Err(Error::forbidden());
    }
    tx.commit().map_err(err)?;
    debit.committed();
    if let Some(mut streams) = streams {
        for stream in &pending.streams {
            streams.insert(stream.connection.clone(), stream.clone());
        }
    }
    let session = a.origin.session.clone();
    index.publish(a);
    drop(index);
    for stream in &pending.streams {
        stream.publish(&pending.owner, &session);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn evidence(restore: bool, id: &str, version: i64, change: Change) -> Evidence {
        Evidence {
            origin: Origin {
                tenant: 1,
                actor: 2,
                room: 3,
                id: id.into(),
                hash: "original".into(),
                restore,
                session: "session".into(),
            },
            version,
            at: 10,
            ordinary_anchor: 0,
            change,
            progress: None,
            media: Vec::new(),
        }
    }
    fn plan(id: &str) -> Plan {
        let json = serde_json::json!({"operation_id":id}).to_string();
        Plan {
            worker: "worker".into(),
            until: 50,
            attempt: format!("attempt-{id}"),
            effect: format!("effect-{id}"),
            selection: "{}".into(),
            digest: hex::encode(Sha256::digest(json.as_bytes())),
            plan: json,
        }
    }
    fn accept(s: &mut State, e: Evidence) {
        let a = s.next(&e).unwrap();
        s.publish(Arc::new(a));
    }
    #[test]
    fn mounted_movement_never_finishes_a_missing_private_attempt_on_ordinary_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
        {
            let c = store.connection().unwrap();
            require_standalone(&c).unwrap();
            assert!(stage(&store, &c, "old", Change::Begin).unwrap().is_none());
        }
        let _writer = crate::artifacts::bind_test_writer(&store, &[]);
        let c = store.connection().unwrap();
        let before = c.total_changes();
        assert_eq!(
            require_standalone(&c).unwrap_err().code,
            "reconciliation-required"
        );
        for change in [
            Change::Begin,
            Change::Restore(plan("old")),
            Change::Uncertain,
            Change::Applied("{}".into()),
            Change::Decoded,
            Change::Failure("failed".into()),
        ] {
            let Err(error) = stage(&store, &c, "old", change) else {
                panic!("missing reservation reached the ordinary writer");
            };
            assert_eq!(error.code, "reconciliation-required");
        }
        assert_eq!(c.total_changes(), before);
    }

    #[test]
    fn private_execution_cannot_repeat_begin_or_rebind_a_source() {
        let mut s = State::default();
        let e = |version, change| evidence(false, "op", version, change);
        let reserve = || {
            e(
                1,
                Change::Prepare {
                    plan: plan("op"),
                    credential: "cred".into(),
                    runtime: "runtime".into(),
                    expires: 50,
                },
            )
        };
        assert!(s.next(&e(1, Change::Begin)).is_err());
        accept(&mut s, reserve());
        assert!(s.next(&reserve()).is_err());
        let mut other = e(2, Change::Begin);
        other.origin.actor = 222;
        assert!(s.next(&other).is_err());
        assert!(s.next(&e(2, Change::Applied("{}".into()))).is_err());
        accept(&mut s, e(2, Change::Begin));
        assert!(s.next(&e(3, Change::Begin)).is_err());
        assert!(s.next(&e(3, Change::Decoded)).is_err());
        accept(&mut s, e(3, Change::Applied("{}".into())));
        accept(&mut s, e(4, Change::Decoded));
        assert!(s.next(&e(5, Change::Decoded)).is_err());
        assert!(s.next(&e(5, Change::Applied("{}".into()))).is_err());
    }
    /// The call of a consultation is open to everybody only between the
    /// prepare and the step before the media engine is given the switch, only
    /// in the process that prepared and began it, and only for the kind of
    /// consultation that was said to close at the switch.
    #[test]
    fn the_call_is_open_only_until_the_engine_is_given_the_switch() {
        let e = |version, change| evidence(false, "op", version, change);
        let prepared = |open: bool| {
            let mut s = State::default();
            let reserve = Change::Prepare {
                plan: plan("op"),
                credential: "cred".into(),
                runtime: "runtime".into(),
                expires: 50,
            };
            let a = s.next(&e(1, reserve)).unwrap();
            if open {
                a.opens_until_the_switch();
            }
            s.publish(Arc::new(a));
            s
        };
        let cut = |s: &State| control::AudienceCut::of_for_test(&s.records["op"]);
        let handed_out = |s: &State| s.records["op"].handed_out.store(true, Ordering::Release);

        // Every other consultation closes its call when it is prepared.
        let mut s = prepared(false);
        assert_eq!(s.closed("op"), Some(true));
        accept(&mut s, e(2, Change::Begin));
        handed_out(&s);
        cut(&s).nothing_published();
        assert_eq!(s.closed("op"), Some(true));

        let mut s = prepared(true);
        assert_eq!(s.closed("op"), Some(false));
        accept(&mut s, e(2, Change::Begin));
        // The begin is saved and its caller has not got the attempt: nobody
        // in this process can say what the engine did.
        assert_eq!(s.closed("op"), Some(true));
        handed_out(&s);
        assert_eq!(s.closed("op"), Some(false));
        // The claims of the three people stand all the time.
        assert_eq!(s.holding("op"), Some(true));
        cut(&s).close();
        assert_eq!(s.closed("op"), Some(true));
        cut(&s).nothing_published();
        assert_eq!(s.closed("op"), Some(false));
        // A recorded switch or a doubted one closes it whatever the mark says.
        for change in [Change::Applied("{}".into()), Change::Uncertain] {
            let mut s = prepared(true);
            accept(&mut s, e(2, Change::Begin));
            handed_out(&s);
            accept(&mut s, e(3, change));
            cut(&s).nothing_published();
            assert_eq!(s.closed("op"), Some(true));
        }
        // A switch that is proved to have changed nothing leaves it open.
        let mut s = prepared(true);
        accept(&mut s, e(2, Change::Begin));
        handed_out(&s);
        cut(&s).close();
        cut(&s).nothing_published();
        accept(&mut s, e(3, Change::NotApplied));
        assert_eq!(s.closed("op"), Some(false));

        // Read back from the journal by another process: prepared and begun,
        // no result. Nothing is open, whatever kind it was.
        let mut s = State::default();
        accept(
            &mut s,
            e(
                1,
                Change::Prepare {
                    plan: plan("op"),
                    credential: "cred".into(),
                    runtime: "runtime".into(),
                    expires: 50,
                },
            ),
        );
        assert_eq!(s.closed("op"), Some(true));
        accept(&mut s, e(2, Change::Begin));
        assert_eq!(s.closed("op"), Some(true));
        cut(&s).nothing_published();
        assert_eq!(s.closed("op"), Some(true));
    }
    #[test]
    fn private_stream_replay_needs_the_intervening_handoff_for_exact_receiver_order() {
        use serde_json::json;
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE native_stream_snapshots(connection_id TEXT,generation INTEGER,stream_revision INTEGER,available INTEGER,projection_json TEXT)").unwrap();
        let signer = Signer::new_from_slice(&[5; 32]).unwrap();
        let receiver = json!({"connection_id":"c","runtime_connection_id":"r","generation":2});
        let delta = |n: u64| {
            serde_json::from_value::<media::Shift>(json!({
                "connection":"c","receiver":"r","generation":2,"base":4,"previous":n,
                "revision":n+1,"gates":[]
            }))
            .unwrap()
        };
        let mut recovery = Replay::default();
        let mut streams = media::Index::default();
        let mut applied = Vec::new();
        for (id, returning, n) in [("consult", false, 4_u64), ("return", true, 6_u64)] {
            let mut p = plan(id);
            p.plan = json!({"operation_id":id,"expected_receiver_revisions":{"r":n}}).to_string();
            p.digest = hex::encode(Sha256::digest(p.plan.as_bytes()));
            let version = if returning {
                p.selection = json!([receiver]).to_string();
                accept(
                    &mut recovery.0,
                    evidence(
                        true,
                        id,
                        1,
                        Change::Return {
                            target: Target {
                                source: "consult".into(),
                                context: "{}".into(),
                                audience: "[]".into(),
                            },
                            credential: "cred".into(),
                            runtime: "boot".into(),
                        },
                    ),
                );
                accept(&mut recovery.0, evidence(true, id, 2, Change::Restore(p)));
                4
            } else {
                p.selection = json!({"remote":receiver,"private":[],"outside":[]}).to_string();
                accept(
                    &mut recovery.0,
                    evidence(
                        false,
                        id,
                        1,
                        Change::Prepare {
                            plan: p,
                            credential: "cred".into(),
                            runtime: "boot".into(),
                            expires: 45,
                        },
                    ),
                );
                3
            };
            accept(
                &mut recovery.0,
                evidence(returning, id, version - 1, Change::Begin),
            );
            let observation = json!({"operation_id":id,"receiver_revisions":{"r":n+1}});
            let mut data = evidence(
                returning,
                id,
                version,
                Change::Applied(observation.to_string()),
            );
            data.media = vec![delta(n)];
            data.progress = Some(Progress {
                record: id.into(),
                operation: id.into(),
                issuer: "issuer".into(),
                session: "session".into(),
                conversation: "room".into(),
                participant: "participant".into(),
                epoch: 3,
                command: if returning {
                    "session.consult.return".into()
                } else {
                    "session.consult".into()
                },
                previous: 3,
                revision: 4,
                state: OperationState::Preparing,
                original_digest: "original".into(),
                cancelled_by: None,
                retirements: vec![],
                result: None,
                preparing: false,
            });
            let env = Envelope {
                seal: data.sign(&signer).unwrap(),
                data,
            };
            applied.push(Entry {
                seq: n as i64,
                fact: env.data.fact(serde_json::to_vec(&env).unwrap()).unwrap(),
            });
        }
        let controls = crate::runtime_membership::topology::attempts::control::State::default();
        recovery
            .apply(&c, &applied[0], &signer, &mut streams, &controls)
            .unwrap();
        assert!(recovery
            .apply(&c, &applied[1], &signer, &mut streams, &controls)
            .is_err());
        let handoff = media::project(
            &c,
            &streams,
            "boot",
            &json!({"expected_receiver_revisions":{"r":5}}),
            &[receiver],
            &json!({"receiver_revisions":{"r":6}}),
            &[delta(5)],
        )
        .unwrap();
        for change in handoff {
            streams.insert(change.connection.clone(), change);
        }
        recovery
            .apply(&c, &applied[1], &signer, &mut streams, &controls)
            .unwrap();
        assert!(recovery
            .apply(&c, &applied[1], &signer, &mut streams, &controls)
            .is_err());
        assert!(recovery.0.records["return"].applied.is_some());
    }

    #[test]
    fn uncertain_return_denies_a_second_attempt_against_the_same_consultation() {
        let mut state = State::default();
        for id in ["first", "second"] {
            let e = |v, change| evidence(true, id, v, change);
            accept(
                &mut state,
                e(
                    1,
                    Change::Return {
                        target: Target {
                            source: "consult".into(),
                            context: "{}".into(),
                            audience: "[]".into(),
                        },
                        credential: "cred".into(),
                        runtime: "rt".into(),
                    },
                ),
            );
            accept(&mut state, e(2, Change::Restore(plan(id))));
        }
        accept(&mut state, evidence(true, "first", 3, Change::Begin));
        assert!(state
            .next(&evidence(true, "second", 3, Change::Begin))
            .is_err());
        assert!(state
            .next(&evidence(true, "first", 4, Change::Decoded))
            .is_err());
    }

    #[test]
    fn a_consultation_holds_its_caller_until_the_return_is_applied() {
        let mut state = State::default();
        let prepare = Change::Prepare {
            plan: plan("consult"),
            credential: "cred".into(),
            runtime: "rt".into(),
            expires: 50,
        };
        assert_eq!(state.holding("consult"), None);
        accept(&mut state, evidence(false, "consult", 1, prepare));
        assert_eq!(state.holding("consult"), Some(false));
        accept(&mut state, evidence(false, "consult", 2, Change::Begin));
        accept(
            &mut state,
            evidence(false, "consult", 3, Change::Applied("{}".into())),
        );
        assert_eq!(state.holding("consult"), Some(true));
        let back = [
            Change::Return {
                target: Target {
                    source: "consult".into(),
                    context: "{}".into(),
                    audience: "[]".into(),
                },
                credential: "cred".into(),
                runtime: "rt".into(),
            },
            Change::Restore(plan("return")),
            Change::Begin,
        ];
        for (n, change) in (1..).zip(back) {
            accept(&mut state, evidence(true, "return", n, change));
            assert_eq!(state.holding("consult"), Some(true), "return step {n}");
        }
        accept(
            &mut state,
            evidence(true, "return", 4, Change::Applied("{}".into())),
        );
        assert_eq!(state.holding("consult"), None);
    }

    /// Whoever is first ends the consultation. An answer that comes after the
    /// server's own end changes nothing any more, and neither does a second end.
    #[test]
    fn the_servers_end_and_a_return_exclude_each_other() {
        let end = || {
            Change::Ended(End {
                plan: "{}".into(),
                selection: "[]".into(),
                observation: "{}".into(),
            })
        };
        let private = || {
            let mut state = State::default();
            let prepare = Change::Prepare {
                plan: plan("consult"),
                credential: "cred".into(),
                runtime: "rt".into(),
                expires: 50,
            };
            for (n, change) in (1..).zip([prepare, Change::Begin]) {
                accept(&mut state, evidence(false, "consult", n, change));
                assert!(state
                    .next(&evidence(false, "consult", n + 1, end()))
                    .is_err());
            }
            let applied = Change::Applied("{}".into());
            accept(&mut state, evidence(false, "consult", 3, applied));
            state
        };
        let returning = |n: usize| {
            [
                Change::Return {
                    target: Target {
                        source: "consult".into(),
                        context: "{}".into(),
                        audience: "[]".into(),
                    },
                    credential: "cred".into(),
                    runtime: "rt".into(),
                },
                Change::Restore(plan("return")),
                Change::Begin,
                Change::Applied("{}".into()),
            ]
            .into_iter()
            .take(n)
            .enumerate()
        };
        let mut state = private();
        for (n, change) in returning(3) {
            accept(&mut state, evidence(true, "return", n as i64 + 1, change));
        }
        accept(&mut state, evidence(false, "consult", 4, end()));
        assert_eq!(state.holding("consult"), None);
        assert!(state.next(&evidence(false, "consult", 5, end())).is_err());
        assert!(state
            .next(&evidence(true, "return", 4, Change::Applied("{}".into())))
            .is_err());

        let mut state = private();
        for (n, change) in returning(4) {
            accept(&mut state, evidence(true, "return", n as i64 + 1, change));
        }
        assert!(state.next(&evidence(false, "consult", 4, end())).is_err());
    }

    #[test]
    fn only_a_decided_end_without_effect_releases_a_consultation() {
        use OperationState::*;
        for started in [false, true] {
            for state in [Accepted, Ready, Committing, Completed] {
                assert!(!floor::over(state, started), "{state:?} {started}");
            }
            for state in [Cancelled, Failed] {
                assert!(floor::over(state, started), "{state:?} {started}");
            }
        }
        for state in [Preparing, Unknown] {
            assert!(floor::over(state, false), "{state:?}");
            assert!(!floor::over(state, true), "{state:?}");
        }
    }
}
