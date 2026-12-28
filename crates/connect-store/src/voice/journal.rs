//! The telephone connector owns only physical work. The installation owns
//! the call, its immutable audience, end generation and provider evidence.
//! Private credentials and control URLs never enter a recipient projection.
use super::*;
use crate::operations::{
    application::{Original, Originals},
    receipts::Saved,
    OperationCommit,
};
use connect_connector_api::lifecycle::Projection;
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Delivery, Entry, Fact, Phase, SUBJECT_TELEPHONE},
    MovementTransaction,
};
use connect_protocol::{membership::MemberView, Operation};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, RwLock},
};
mod commands;
#[cfg(test)]
mod refused_dials;
#[cfg(test)]
mod tests;
#[path = "jobs.rs"]
mod worker;
pub(crate) use commands::{event, inbox, members, original, owner, saved, source_revision, stage};

fn err<T>(_: T) -> Error {
    Error::storage()
}
fn conflict() -> Error {
    Error::new("conflict", "Telephone generation is no longer current")
}
fn unavailable() -> Error {
    Error::new(
        "authority-unavailable",
        "Telephone work requires the installed journal",
    )
}
pub(crate) fn installed(c: &Connection) -> Option<Arc<Index>> {
    Some(
        crate::authority_facts::active_owner(c)?
            .session_writer
            .get()?
            .telephone
            .clone(),
    )
}
pub(super) fn required(c: &Connection) -> Result<Arc<Index>> {
    installed(c).ok_or_else(unavailable)
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Address {
    identity: String,
    principal: i64,
    participant: String,
    epoch: u64,
}
impl Address {
    fn matches(&self, m: &MemberView) -> bool {
        m.active
            && m.identity_id == self.identity
            && m.participant_id == self.participant
            && m.membership_epoch == self.epoch
    }
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Scope {
    cid: String,
    room: i64,
    tenant: i64,
    tenant_id: String,
    owner: String,
    issuer: i64,
}
impl Scope {
    fn new(c: &Connection, cid: &str, who: &str) -> Result<Self> {
        let room = crate::membership::journal::room(c, cid)?;
        let (tenant, issuer) = crate::identity::directory::keys(c, who, &room.tenant)?;
        Ok(Self {
            cid: cid.into(),
            room: room.key,
            tenant,
            tenant_id: room.tenant,
            owner: who.into(),
            issuer,
        })
    }
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Status {
    Pending,
    Claimed,
    Dispatched,
    Blocked,
    Fulfilled,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    id: String,
    request: String,
    credential: String,
    status: Status,
    prior: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Row {
    pub(super) call: Call,
    pub(super) credential: String,
    pub(super) control: Option<String>,
    pub(super) projection: Option<Projection>,
    scope: Scope,
    audience: Vec<Address>,
    end: Option<Intent>,
    start_task: Option<String>,
    /// The installation copy that accepted this call. Another copy of the
    /// same state never dials or ends it, because the original may be on it.
    /// Absent means unknown, so not this copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    installation_copy: Option<String>,
    /// Nothing is held for this call. Either it was still queued when this
    /// state was copied, so this copy never sent it, or a person released it.
    /// What the original did with it is unknown.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    released: bool,
    #[serde(skip)]
    revision: i64,
    #[serde(skip)]
    order: i64,
}
impl Row {
    fn new(c: &Connection, actor: &Actor, call: Call) -> Result<Self> {
        let cid = &call.conversation_id;
        let scope = Scope::new(c, cid, &actor.identity_id)?;
        let audience = crate::membership::journal::active(c, cid)?
            .ok_or_else(unavailable)?
            .into_iter()
            .map(|(m, principal)| Address {
                identity: m.identity_id,
                participant: m.participant_id,
                epoch: m.membership_epoch,
                principal,
            })
            .collect();
        Ok(Self {
            scope,
            audience,
            call,
            credential: actor.credential_id.clone(),
            end: None,
            start_task: None,
            installation_copy: Some(required(c)?.copy.clone()),
            released: false,
            control: None,
            projection: None,
            revision: 0,
            order: 0,
        })
    }
    pub(super) fn accepts_end(&self, job: &VoiceJob) -> bool {
        self.end.as_ref().is_some_and(|i| {
            Some(&i.id) == job.end_intent_id.as_ref() && i.status != Status::Blocked
        })
    }
    fn terminal(&self) -> bool {
        matches!(
            self.call.state.as_str(),
            "ended" | "failed" | "cancelled" | "forbidden"
        )
    }
    /// What a release of this call is decided on. With a provider ID a read can
    /// still settle the call.
    fn copied(&self) -> connect_call_settlement::CopiedCall<'_> {
        connect_call_settlement::CopiedCall {
            accepted_by: self.installation_copy.as_deref(),
            uncertain: self.call.state == "uncertain" && self.call.provider_id.is_none(),
            released: self.released,
        }
    }
    fn foreign(&self, copy: &str) -> bool {
        self.installation_copy.as_deref() != Some(copy)
    }
    pub fn custody(&self) -> Option<connect_protocol::transitions::CallCustody> {
        crate::copied_calls::shown(self.call.state == "uncertain", self.holds_conversation())
    }
    fn holds_conversation(&self) -> bool {
        !self.terminal() && !self.released
    }
    fn pending(&self) -> Option<(u8, i64, String)> {
        if self.terminal() || matches!(self.call.state.as_str(), "starting" | "ending") {
            return None;
        }
        let priority = if self.call.state == "pending" {
            1
        } else if self.call.provider_id.is_some()
            && self
                .end
                .as_ref()
                .is_some_and(|i| i.status == Status::Pending)
        {
            0
        } else {
            return None;
        };
        Some((priority, self.order, self.call.id.clone()))
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Ingress {
    scope: Scope,
    pub(super) route: String,
    pub(super) phone: String,
    pub(super) credential: String,
    pub(super) since: i64,
    pub(super) scanned: i64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    operation: Operation,
    digest: String,
    resources: Vec<String>,
    task: Option<crate::artifact_links::TaskLinkContext>,
    participant: (String, u64),
    outcome: Result<Call>,
    /// Only for a release: who decided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    released_by: Option<Releaser>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Releaser {
    by: crate::copied_calls::Decider,
    credential: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Change {
    Call(Box<Row>),
    Ingress(Ingress),
    Rejection,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    installation: String,
    scope: Scope,
    at: i64,
    version: i64,
    previous: Option<[u8; 32]>,
    change: Change,
    command: Option<Command>,
    announce: bool,
}
type Schedule = (u8, i64, String);
#[derive(Default)]
struct Rows {
    heads: HashMap<String, (i64, [u8; 32])>,
    calls: HashMap<String, Row>,
    providers: HashMap<String, String>,
    ingress: HashMap<String, Ingress>,
    commands: HashMap<(String, String), Saved>,
    events: HashMap<i64, (Call, i64, i64)>,
    addressed: HashMap<String, BTreeSet<i64>>,
    #[cfg(feature = "test-support")]
    committed_claims: usize,
    intents: HashMap<(String, String), Status>,
    pending: BTreeSet<Schedule>,
    observable: BTreeSet<(i64, String)>,
    last_observed: Option<(i64, String)>,
    // A process-local admission cannot survive restart. Its earlier durable
    // claim already prevents replay of an interrupted physical mutation.
    dispatched: HashMap<String, String>,
    /// When a provider read last found a call live. One end of a call that
    /// another copy accepted uses it up. Never durable.
    live: HashMap<String, std::time::Instant>,
    /// The end intent for which such a read was already requested, and when.
    asked: HashMap<String, (String, std::time::Instant)>,
    active: HashMap<String, usize>,
}
pub(crate) struct Index {
    pub(crate) installation: String,
    /// This installation copy, from the Store's authority manager.
    copy: String,
    /// This copy took the provider account over, so it may also end the calls
    /// that another copy accepted, right after a read that finds them live.
    takes_over: bool,
    pub(crate) sip: Arc<crate::sip_legs::journal::Index>,
    rows: RwLock<Rows>,
    work: tokio::sync::Notify,
    discovery: tokio::sync::Notify,
    #[cfg(feature = "test-support")]
    changes: tokio::sync::watch::Sender<u64>,
    pub(crate) retired: tokio_util::sync::CancellationToken,
}
impl Index {
    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, Rows>> {
        self.rows.read().map_err(err)
    }
    pub(super) fn row(&self, id: &str) -> Result<Row> {
        self.read()?
            .calls
            .get(id)
            .cloned()
            .ok_or_else(Error::forbidden)
    }
    pub(super) fn ingress(&self, id: &str) -> Result<Ingress> {
        self.read()?
            .ingress
            .get(id)
            .cloned()
            .ok_or_else(Error::forbidden)
    }
    pub(super) fn bindings(&self) -> Result<Vec<Ingress>> {
        let mut out: Vec<_> = self.read()?.ingress.values().cloned().collect();
        out.sort_unstable_by(|a, b| a.route.cmp(&b.route));
        Ok(out)
    }
    pub(crate) fn unfinished_elsewhere(&self) -> Result<usize> {
        let rows = self.read()?;
        Ok(rows
            .calls
            .values()
            .filter(|row| !row.terminal() && row.foreign(&self.copy))
            .count())
    }
    fn decider(&self) -> crate::copied_calls::Decider {
        crate::copied_calls::Decider {
            copy: self.copy.clone(),
            taken_over: self.takes_over,
        }
    }
    pub(crate) fn busy(&self, cid: &str) -> Result<bool> {
        Ok(self.read()?.active.get(cid).copied().unwrap_or(0) > 0 || self.sip.busy(cid)?)
    }
    pub(crate) fn provider(&self, id: &str) -> Result<Option<String>> {
        Ok(self.read()?.providers.get(id).cloned())
    }
    pub(crate) fn check_capacity(&self, store: &Store) -> Result<()> {
        if self.read()?.calls.len() as u64 >= store.limits.operation_receipts {
            return Err(Error::new(
                "capacity-exceeded",
                "Durable call capacity exceeded",
            ));
        }
        Ok(())
    }
}
impl Decision {
    fn name(&self) -> Result<String> {
        Ok(match &self.change {
            Change::Call(v) => format!("call_{}", v.call.id),
            Change::Ingress(i) => format!("ingress_{}", i.route),
            Change::Rejection => format!("denied_{}_{}", self.scope.owner, self.request()?),
        })
    }
    fn request(&self) -> Result<&str> {
        self.command
            .as_ref()
            .and_then(|v| v.operation.request_id())
            .ok_or_else(Error::storage)
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let key = self.name()?;
        let mutation_id = if self.command.is_some() {
            let id = self.request()?;
            if id.starts_with("telephone_progress_") {
                return Err(invalid());
            }
            id.to_owned()
        } else {
            format!(
                "telephone_progress_{:x}_{}",
                Sha256::digest(key.as_bytes()),
                self.version
            )
        };
        let deliveries = match &self.change {
            Change::Call(r) if self.announce => r
                .audience
                .iter()
                .map(|m| Delivery {
                    recipient_k: m.principal,
                    membership_epoch: Some(m.epoch as i64),
                    projection: 1,
                })
                .collect(),
            _ => vec![],
        };
        Ok(Fact {
            tenant_k: self.scope.tenant,
            actor_k: self.scope.issuer,
            conversation_k: Some(self.scope.room),
            session_k: None,
            subject_kind: SUBJECT_TELEPHONE,
            subject_k: session_address(self.scope.tenant, self.scope.issuer, &key),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            revision: Some(self.version),
            phase: Phase::Immediate {
                mutation_id,
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries,
        })
    }
}
impl Decision {
    /// A hold ends when this copy finds a call it never sent, or when a person
    /// releases it. Such a release changes nothing else, and no hold returns.
    fn keeps_or_ends_hold(&self, old: Option<&Row>, new: &Row) -> Result<bool> {
        let command = self.command.as_ref();
        if let Some(Command {
            operation: Operation::CallRelease {
                call_id, release, ..
            },
            released_by: Some(by),
            task: None,
            ..
        }) = command
        {
            let Some(old) = old.filter(|old| *call_id == old.call.id) else {
                return Ok(false);
            };
            crate::copied_calls::replay(&by.credential, &old.copied(), &by.by, release)?;
            let released = Row {
                released: true,
                ..old.clone()
            };
            return Ok(!self.announce
                && serde_json::to_vec(&released).map_err(err)?
                    == serde_json::to_vec(new).map_err(err)?);
        }
        Ok(match (old.is_some_and(|r| r.released), new.released) {
            (before, after) if before == after => true,
            (false, true) => {
                command.is_none()
                    && new.call.state == "uncertain"
                    && old.is_some_and(|r| r.call.state == "pending")
            }
            _ => false,
        } && command.is_none_or(|c| {
            c.released_by.is_none() && !matches!(c.operation, Operation::CallRelease { .. })
        }))
    }
}
impl Rows {
    fn validate(&self, d: &Decision) -> Result<()> {
        let head = self.heads.get(&d.name()?);
        if d.version
            != head
                .map_or(0, |p| p.0)
                .checked_add(1)
                .ok_or_else(Error::storage)?
            || d.previous != head.map(|p| p.1)
            || d.at <= 0
            || d.scope.owner.is_empty()
            || d.scope.cid.is_empty()
        {
            return Err(conflict());
        }
        if let Some(command) = &d.command {
            let id = d.request()?;
            if self
                .commands
                .contains_key(&(d.scope.owner.clone(), id.into()))
                || command.operation.conversation_id() != Some(d.scope.cid.as_str())
                || !matches!(
                    command.operation,
                    Operation::CallStart { .. }
                        | Operation::CallEnd { .. }
                        | Operation::CallRelease { .. }
                )
                || command.participant.1 == 0
            {
                return Err(conflict());
            }
        }
        match &d.change {
            Change::Rejection
                if !d.announce && d.command.as_ref().is_some_and(|v| v.outcome.is_err()) =>
            {
                ()
            }
            Change::Rejection => return Err(Error::storage()),
            Change::Ingress(i) => {
                if d.announce
                    || d.command.is_some()
                    || d.scope != i.scope
                    || i.since <= 0
                    || i.route.is_empty()
                    || i.credential.is_empty()
                    || i.scanned < 0
                    || self.ingress.get(&i.route).is_some_and(|v| {
                        v.credential != i.credential
                            || v.phone != i.phone
                            // Later only after a takeover.
                            || v.since > i.since
                            || v.scope != i.scope
                            || v.scanned >= i.scanned
                    })
                {
                    return Err(conflict());
                }
            }
            Change::Call(r) => {
                let call = &r.call;
                if r.scope.cid != call.conversation_id
                    || d.scope.cid != r.scope.cid
                    || d.scope.tenant != r.scope.tenant
                    || d.scope.room != r.scope.room
                    || r.credential.is_empty()
                    || r.audience.is_empty()
                    || r.audience.len() > 256
                    || r.audience
                        .iter()
                        .any(|m| m.epoch == 0 || m.principal <= 0 || m.participant.is_empty())
                    || r.audience
                        .windows(2)
                        .any(|p| p[0].principal >= p[1].principal)
                    || r.control.as_ref().is_some_and(|v| v.len() > 8192)
                    || r.projection.as_ref().is_some_and(|p| {
                        p.mutation_id != call.id
                            || (p.external_id.is_some() && p.external_id != call.provider_id)
                    })
                    || call
                        .provider_id
                        .as_ref()
                        .is_some_and(|p| self.providers.get(p).is_some_and(|id| id != &call.id))
                    || d.command
                        .as_ref()
                        .is_some_and(|v| v.outcome.as_ref().ok() != Some(call))
                {
                    return Err(conflict());
                }
                if !d.keeps_or_ends_hold(self.calls.get(&call.id), r)? {
                    return Err(conflict());
                }
                if let Some(old) = self.calls.get(&call.id) {
                    if old.scope != r.scope
                        || old.start_task != r.start_task
                        || old.installation_copy != r.installation_copy
                        || old.credential != r.credential
                        || old.audience != r.audience
                        || old.call.route_id != call.route_id
                        || old.call.direction != call.direction
                        || old.call.destination != call.destination
                        || (old.call.provider_id.is_some()
                            && old.call.provider_id != call.provider_id)
                    {
                        return Err(conflict());
                    }
                } else if d.version != 1
                    || !d.announce
                    || !matches!(call.direction.as_str(), "inbound" | "outbound")
                {
                    return Err(conflict());
                }
            }
        }
        Ok(())
    }
    fn publish(
        &mut self,
        d: Decision,
        seq: i64,
        digest: [u8; 32],
        originals: &Originals,
    ) -> Result<()> {
        self.heads.insert(d.name()?, (d.version, digest));
        if let Some(cmd) = d.command {
            self.register(cmd, &d.scope, d.at, originals)?;
        }
        match d.change {
            Change::Rejection => (),
            Change::Ingress(v) => {
                self.ingress.insert(v.route.clone(), v);
            }
            Change::Call(row) => {
                let mut row = *row;
                let key = row.call.id.clone();
                row.order = seq;
                row.revision = d.version;
                if let Some(old) = self.calls.get(&key) {
                    row.order = old.order;
                    if let Some(task) = old.pending() {
                        self.pending.remove(&task);
                    }
                    if old.holds_conversation() {
                        let count = self
                            .active
                            .get_mut(&old.scope.cid)
                            .ok_or_else(Error::storage)?;
                        *count = count.checked_sub(1).ok_or_else(Error::storage)?;
                    }
                    if let Some(intent) = &old.end {
                        if row.end.as_ref().is_none_or(|i| i.id != intent.id)
                            && intent.status != Status::Fulfilled
                        {
                            self.intents
                                .insert((key.clone(), intent.request.clone()), Status::Blocked);
                        }
                    }
                }
                if row.holds_conversation() {
                    *self.active.entry(row.scope.cid.clone()).or_default() += 1;
                }
                if let Some(i) = &row.end {
                    self.intents
                        .insert((key.clone(), i.request.clone()), i.status.clone());
                }
                if let Some(p) = &row.call.provider_id {
                    self.providers.insert(p.clone(), key.clone());
                }
                #[cfg(feature = "test-support")]
                if !d.announce && row.call.state == "starting" {
                    self.committed_claims += 1;
                }
                if d.announce {
                    for a in &row.audience {
                        self.addressed
                            .entry(a.identity.clone())
                            .or_default()
                            .insert(seq);
                    }
                    self.events.insert(seq, (row.call.clone(), d.version, d.at));
                }
                let observation = (row.order, key.clone());
                if row.call.provider_id.is_some()
                    && !row.terminal()
                    && !matches!(row.call.state.as_str(), "starting" | "ending")
                {
                    self.observable.insert(observation);
                } else {
                    self.observable.remove(&observation);
                    self.pending.remove(&(2, row.order, key.clone()));
                }
                if let Some(task) = row.pending() {
                    self.pending.insert(task);
                }
                if !matches!(row.call.state.as_str(), "starting" | "ending") {
                    self.dispatched.remove(&key);
                }
                self.calls.insert(key, row);
            }
        }
        Ok(())
    }
}

pub(crate) fn recover(
    c: &Connection,
    vault: &crate::protected_sdp::Vault,
    originals: &Originals,
    copy: &str,
    account_since: Option<i64>,
) -> Result<Arc<Index>> {
    let installation = c
        .query_row("SELECT id FROM installation WHERE singleton=1", [], |r| {
            r.get::<_, String>(0)
        })
        .map_err(err)?;
    let mut rows = Rows::default();
    let sip = Arc::new(crate::sip_legs::journal::Index::new(
        copy,
        account_since.is_some(),
    ));
    let mut after = 0;
    // Provisioning may precede worker activation. Never infer the fate of an
    // ordinary in-flight call from an empty durable log.
    let unresolved:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM main.voice_calls WHERE state NOT IN ('ended','failed','cancelled','forbidden')) OR EXISTS(SELECT 1 FROM main.sip_legs WHERE state NOT IN ('ended','failed','cancelled'))",[],|r|r.get(0)).map_err(err)?;
    if unresolved {
        return Err(Error::new(
            "conflict",
            "Reconcile outstanding pre-journal telephone work before activation",
        ));
    }
    loop {
        let entries =
            connect_durable::session_journal::telephone_recovery(c, after).map_err(err)?;
        if entries.is_empty() {
            break;
        }
        for entry in entries {
            Store::check_telephone(&entry)?;
            let mut bytes = entry.fact.body.clone();
            let plaintext = vault.open_provider(&mut bytes)?;
            if sip.recover(&entry, plaintext, &installation, originals)? {
                after = entry.seq;
                continue;
            }
            let d: Decision = serde_json::from_slice(plaintext).map_err(err)?;
            if d.installation != installation || d.fact(entry.fact.body.clone())? != entry.fact {
                return Err(Error::storage());
            }
            rows.validate(&d).map_err(err)?;
            rows.publish(
                d,
                entry.seq,
                Sha256::digest(&entry.fact.body).into(),
                originals,
            )?;
            after = entry.seq;
        }
    }
    // Calls that rang before this copy took the account are the original's.
    let since = account_since.unwrap_or(0);
    for ingress in rows.ingress.values_mut() {
        ingress.since = ingress.since.max(since);
        ingress.scanned = ingress.scanned.max(since.saturating_mul(1000));
    }
    Ok(Arc::new(Index {
        installation,
        copy: copy.into(),
        takes_over: account_since.is_some(),
        sip,
        rows: RwLock::new(rows),
        work: Default::default(),
        retired: Default::default(),
        discovery: Default::default(),
        #[cfg(feature = "test-support")]
        changes: tokio::sync::watch::channel(0).0,
    }))
}
impl Store {
    pub fn check_telephone(entry: &Entry) -> Result<()> {
        let f = &entry.fact;
        if f.subject_kind != SUBJECT_TELEPHONE
            || entry.seq <= 0
            || f.session_k.is_some()
            || f.conversation_k.is_none()
            || f.body.len() <= 28
            || f.deliveries.len() > 256
            || f.deliveries
                .iter()
                .any(|v| v.projection != 1 || v.membership_epoch.is_none())
            || !matches!(&f.phase,Phase::Immediate{digest,..} if *digest==<[u8;32]>::from(Sha256::digest(&f.body)))
        {
            return Err(Error::storage());
        }
        Ok(())
    }
}

impl Index {
    fn prepare(
        &self,
        store: &Store,
        scope: Scope,
        change: Change,
        command: Option<Command>,
        announce: bool,
    ) -> Result<(Decision, Fact)> {
        let mut d = Decision {
            installation: self.installation.clone(),
            scope,
            change,
            command,
            at: crate::now(),
            version: 1,
            previous: None,
            announce,
        };
        {
            let rows = self.read()?;
            if let Some((v, prev)) = rows.heads.get(&d.name()?) {
                d.version = v.checked_add(1).ok_or_else(Error::storage)?;
                d.previous = Some(*prev);
            }
            if let Change::Call(row) = &d.change {
                if row.revision != d.version - 1 {
                    return Err(conflict());
                }
            }
            rows.validate(&d)?;
        }
        let owner = store.require_runtime_owner()?;
        let writer = owner.session_writer.get().ok_or_else(unavailable)?;
        let bytes = writer
            .sdp
            .seal_provider(serde_json::to_vec(&d).map_err(err)?)?;
        let f = d.fact(bytes)?;
        Ok((d, f))
    }
    fn publish(&self, d: Decision, seq: i64, seal: [u8; 32], originals: &Originals) -> Result<()> {
        let ingress = matches!(&d.change,Change::Ingress(i) if i.scanned==0);
        let ready = matches!(&d.change,Change::Call(r) if r.pending().is_some());
        self.rows
            .write()
            .map_err(err)?
            .publish(d, seq, seal, originals)?;
        if ready {
            self.work.notify_one()
        }
        if ingress {
            self.discovery.notify_one()
        }
        #[cfg(feature = "test-support")]
        self.changes.send_modify(|v| *v = v.wrapping_add(1));
        Ok(())
    }
    fn commit(
        &self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        change: Change,
        announce: bool,
        until: i64,
    ) -> Result<()> {
        let scope = match &change {
            Change::Call(r) => r.scope.clone(),
            Change::Ingress(i) => i.scope.clone(),
            _ => return Err(Error::storage()),
        };
        let (decision, fact) = self.prepare(store, scope, change, None, announce)?;
        let owner = store.require_runtime_owner()?;
        let writer = owner.session_writer.get().ok_or_else(unavailable)?;
        let durable = writer.durable.upgrade().ok_or_else(unavailable)?;
        let tx = MovementTransaction::new(tx);
        let charge = store.reserve_journal_deliveries(&tx, fact.deliveries.len())?;
        durable.append_application(&tx, &fact).map_err(err)?;
        if !owner.current() || until <= crate::now() {
            return Err(Error::forbidden());
        }
        // Keep the Rust write guard across the durable boundary. A subsequent
        // writer can never derive another successor from the previous row.
        let mut rows = self.rows.write().map_err(err)?;
        rows.validate(&decision)?;
        let seq = tx.commit().map_err(err)?;
        charge.committed();
        let ingress = matches!(&decision.change,Change::Ingress(i) if i.scanned==0);
        let ready = matches!(&decision.change,Change::Call(r) if r.pending().is_some());
        rows.publish(
            decision,
            seq,
            Sha256::digest(&fact.body).into(),
            &writer.originals,
        )?;
        drop(rows);
        if ready {
            self.work.notify_one()
        }
        if ingress {
            self.discovery.notify_one()
        }
        #[cfg(feature = "test-support")]
        self.changes.send_modify(|v| *v = v.wrapping_add(1));
        Ok(())
    }
    pub(super) fn save(
        &self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        row: Row,
        announce: bool,
        until: i64,
    ) -> Result<()> {
        self.commit(store, tx, Change::Call(Box::new(row)), announce, until)
    }
}
