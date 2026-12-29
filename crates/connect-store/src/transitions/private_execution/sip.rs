//! Initial SIP calls bind to exactly one invitation or private consultation.
//! Reservation, signaling, answer and observed readiness carry distinct
//! authority. Only same-call absence retires a submitted provider claim.
use super::*;
use crate::runtime_membership::topology::attempts::control::{self as native_control, Parent};
use crate::transitions::consultation_owner;
use crate::{
    InitialTelephoneParent, InitialTelephonePolicy as Policy, InitialTelephoneSource as Source,
};
use connect_durable::session_journal::Delivery;
use connect_protocol::events::ConnectionState;
use rusqlite::{functions::FunctionFlags, Error as SqlError};
use serde_json::{json, Value};

mod capture;
pub(crate) mod custody;
#[cfg(test)]
pub(crate) mod fixture;
pub(crate) mod reservation;
mod unanswered;
pub(crate) use capture::{
    captured, ready_replay, receiver_revision, retain_ready_origins, submitted, Captured,
};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Start {
    pub source: Source,
    pub policy: Policy,
    pub credential: String,
    pub operation: String,
    pub record: String,
    pub digest: String,
    pub intent: String,
    pub expires: i64,
    pub worker: String,
    audience: Vec<(i64, String, String, u64)>,
    public: Option<Invitation>,
    /// Seconds the phone may ring, as its INVITE says. None if it says nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ring_limit: Option<u32>,
    /// The copy of the installation that dials. A dial that names it is made
    /// under the rule that no answer is acknowledged before it is recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    copy: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Invitation {
    connection: String,
    tenant: String,
    runtime: String,
    origin: Origin,
}
impl Start {
    pub(crate) fn new(
        c: &Connection,
        source: Source,
        policy: Policy,
        credential: String,
        operation: String,
        record: String,
        digest: String,
        intent: String,
        expires: i64,
        worker: String,
    ) -> Result<Self> {
        let audience = source
            .audience
            .iter()
            .map(|member| {
                let person = crate::identity::directory::lookup(c, &member.identity_id)?;
                let (_, key) = person.keys.ok_or_else(Error::forbidden)?;
                Ok((
                    key,
                    member.identity_id.clone(),
                    member.participant_id.clone(),
                    member.membership_epoch,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            source,
            policy,
            credential,
            operation,
            record,
            digest,
            intent,
            expires,
            worker,
            audience,
            public: None,
            ring_limit: None,
            copy: None,
        })
    }
    /// `ring_limit` is what the INVITE will state at most.
    pub(crate) fn dialled_by(self, store: &Store, ring_limit: u32) -> Self {
        Self {
            copy: Some(store.authority.state_identity().to_owned()),
            ring_limit: Some(ring_limit),
            ..self
        }
    }
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Prepare(Box<Start>),
    Discard,
    Allocate(String),
    Allocated(String, String),
    Signal(String),
    Observe {
        observation: String,
        codec: String,
        topology: Option<u64>,
    },
    Accept(String),
    Reject,
    Answer {
        codec: String,
        observation: String,
        accepted: bool,
    },
    Ready(String),
    Receive(String),
    Abandon,
    Retire(String),
    Release(Box<custody::Release>),
    Free(unanswered::Freed),
    Fence,
    Cancel(native_control::Decision),
}
#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Notice {
    pub connection: ConnectionState,
    pub audience: Vec<(i64, String, String, u64)>,
    pub private: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Data {
    origin: Origin,
    at: i64,
    revision: i64,
    previous: [u8; 32],
    action: Action,
    progress: Option<Progress>,
    notice: Option<Notice>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    sip: Data,
    seal: [u8; 32],
}

#[derive(Clone)]
struct Child {
    start: Arc<Start>,
    name: String,
    runtime: String,
    tenant: String,
    created: i64,
    at: i64,
    revision: i64,
    seal: [u8; 32],
    state: OperationState,
    attempt: Option<String>,
    core: Option<String>,
    call: Option<String>,
    effect: Option<String>,
    signalled: Option<i64>,
    answer: Option<String>,
    codec: Option<String>,
    answered: Option<i64>,
    accepted: bool,
    topology: Option<u64>,
    acceptance: Option<String>,
    connected: Option<String>,
    ready: Option<i64>,
    retired: Option<i64>,
    released: Option<i64>,
    closure: Option<String>,
    receives: HashMap<String, String>,
    events: Vec<String>,
    cancelled: bool,
}

/// Published private reservations and public offers have distinct originals.
/// Both keep a direct Session -> Connection -> original lookup through retire.
#[derive(Default)]
pub(super) struct Slots {
    by_session: HashMap<String, HashMap<String, String>>,
    // Unscoped authority lookups must neither scan sessions nor accidentally
    // choose one of two sessions that claim the same physical name.
    session_by_connection: HashMap<String, Option<String>>,
}

impl Slots {
    pub(super) fn has_session(&self, session: &str) -> bool {
        self.by_session.contains_key(session)
    }

    pub(super) fn bind(&mut self, session: &str, connection: &str, parent: &str) {
        self.session_by_connection
            .entry(connection.into())
            .and_modify(|value| *value = None)
            .or_insert_with(|| Some(session.into()));
        self.by_session
            .entry(session.into())
            .or_default()
            .insert(connection.into(), parent.into());
    }

    fn visit(
        &self,
        scope: Option<(&str, Option<&str>)>,
        mut emit: impl FnMut(&str, &str, &str) -> Result<()>,
    ) -> Result<()> {
        if let Some((session, connection)) = scope {
            if let Some(rows) = self.by_session.get(session) {
                if let Some(name) = connection {
                    if let Some(id) = rows.get(name) {
                        emit(session, name, id)?;
                    }
                } else {
                    for (name, id) in rows {
                        emit(session, name, id)?;
                    }
                }
            }
        } else {
            // Only the unscoped SQLite adapter requests every Session.
            for (session, rows) in &self.by_session {
                for (name, id) in rows {
                    emit(session, name, id)?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Directory {
    children: HashMap<String, Arc<Child>>,
    // Counts actual child retirement edges, including during cold fold.
    // Calls that hold nothing more, retired or released. A later
    // cancellation of the same call returns nothing again.
    retired: usize,
    public_slots: Slots,
    discarded: HashSet<String>,
    names: HashMap<(String, String, String), String>,
    records: HashMap<String, String>,
    outstanding: std::collections::BTreeSet<(i64, String)>,
    // Sent, unknown and still held. Only a request that would be refused
    // because of them looks through these.
    unsettled: std::collections::BTreeSet<String>,
    snapshots: HashMap<(String, String), Vec<(i64, String)>>,
    invitations: HashMap<(String, String), String>,
    decisions: HashMap<String, (String, native_control::Decision, i64, String)>,
}
impl Directory {
    /// This consultation called a phone.
    pub(super) fn calls(&self, parent: &str) -> bool {
        self.children.contains_key(parent)
    }
    /// The Core port of the private call of this consultation.
    pub(super) fn port(&self, parent: &str) -> Option<String> {
        self.children.get(parent)?.core.clone()
    }

    /// Ready already verified the connected event's core, stream revision
    /// and private audio. Match this selection to that exact live child.
    pub(super) fn require_private_ready(
        &self,
        parent: &str,
        runtime: &str,
        candidate: &links::Candidate,
        selection: &str,
    ) -> Result<()> {
        let child = self.children.get(parent).ok_or_else(Error::forbidden)?;
        let start = &child.start;
        let source = &start.source;
        let connected = json(child.connected.as_deref().ok_or_else(Error::forbidden)?)?;
        let selection = json(selection)?;
        let pair = selection["private"]
            .as_array()
            .filter(|p| p.len() == 2)
            .ok_or_else(Error::forbidden)?;
        let selected = pair
            .iter()
            .find(|x| x["connection_id"] == candidate.connection)
            .ok_or_else(Error::forbidden)?;
        if self.discarded.contains(parent)
            || start.public.is_some()
            || source.parent.record_id() != parent
            || child.runtime != runtime
            || child.name != candidate.connection
            || child.state != OperationState::Completed
            || child.attempt.is_none()
            || child.effect.is_none()
            || child.answered.is_none()
            || !child.accepted
            || child.acceptance.is_some()
            || child.ready.is_none()
            || child.gone()
            || connected["private_audio"] != true
            || connected["private_consultation_record_id"] != parent
            || connected["connection_id"] != candidate.connection
            || connected["runtime_connection_id"].as_str() != child.core.as_deref()
            || connected["call_id"].as_str() != child.call.as_deref()
            || connected["stream_revision"] != 2
            || source.endpoint_id != candidate.endpoint
            || source.endpoint_revision != candidate.revision
            || selected["source_kind"] != "private-initial-sip"
            || selected["consultation_record_id"] != parent
            || selected["generation"] != 1
            || selected["record_id"] != start.record
            || child.core.is_none()
            || child.call.is_none()
            || selected["runtime_connection_id"].as_str() != child.core.as_deref()
            || selected["sip_call_id"].as_str() != child.call.as_deref()
            || selected["endpoint_id"] != source.endpoint_id
            || selected["endpoint_revision"] != source.endpoint_revision
            || selected["endpoint_credential_id"] != start.policy.endpoint_credential_id
            || selected["participant_id"] != source.target.participant_id
            || selected["membership_epoch"] != source.target.membership_epoch
            || !pair
                .iter()
                .any(|x| x["connection_id"] == candidate.primary && x["source_kind"].is_null())
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(super) fn releases(&self) -> impl Iterator<Item = (String, String, String)> + '_ {
        self.children
            .values()
            .filter(|v| v.effect.is_some() && !v.gone())
            .map(|v| {
                (
                    v.start.source.conversation_id.clone(),
                    v.start.source.session_id.clone(),
                    format!("sip:{}", v.start.record),
                )
            })
    }
    /// An INVITE may have left. A release does not change that, or a cancelled
    /// consultation above the call would claim that nothing was sent.
    pub(super) fn spent(&self, id: &str) -> bool {
        self.children
            .get(id)
            .is_some_and(|v| v.attempt.is_some() && v.retired.is_none())
    }
    fn publish(&mut self, d: Data, next: Option<Child>, seal: [u8; 32]) {
        let id = d.origin.id.clone();
        if let Some(mut child) = next {
            child.seal = seal;
            let r = &child.start;
            let scope = (
                r.source.caller.identity_id.clone(),
                r.source.conversation_id.clone(),
            );
            if !self.children.contains_key(&id) {
                if r.public.is_some() {
                    self.public_slots
                        .bind(&r.source.session_id, &child.name, &id);
                }
                self.snapshots
                    .entry(scope.clone())
                    .or_default()
                    .push((child.created, r.record.clone()));
            }
            if child.state.terminal() || child.state == OperationState::Unknown {
                self.outstanding.remove(&(r.expires, id.clone()));
            } else {
                self.outstanding.insert((r.expires, id.clone()));
            }
            if child.state == OperationState::Unknown && child.effect.is_some() && !child.gone() {
                self.unsettled.insert(id.clone());
            } else {
                self.unsettled.remove(&id);
            }
            self.names.insert(
                (
                    child.tenant.clone(),
                    r.source.caller.identity_id.clone(),
                    r.operation.clone(),
                ),
                r.record.clone(),
            );
            if let Some(decision) = d.action.decision() {
                self.snapshots
                    .entry(scope)
                    .or_default()
                    .push((d.at, decision.record.clone()));
                self.names.insert(
                    (
                        child.tenant.clone(),
                        r.source.caller.identity_id.clone(),
                        decision.operation.clone(),
                    ),
                    decision.record.clone(),
                );
                self.decisions.insert(
                    decision.record.clone(),
                    (r.record.clone(), decision.clone(), d.at, d.event()),
                );
            }
            if r.public.is_some() {
                self.invitations.insert(
                    (
                        r.source.parent.record_id().to_owned(),
                        r.source.target.participant_id.clone(),
                    ),
                    r.record.clone(),
                );
            }
            self.records.insert(r.record.clone(), id.clone());
            if child.gone() && self.children.get(&id).is_none_or(|old| !old.gone()) {
                self.retired += 1;
            }
            self.children.insert(id, Arc::new(child));
        } else {
            self.discarded.insert(id);
        }
    }
}
impl Data {
    fn event(&self) -> String {
        format!(
            "private_exec_sip_{}_{}",
            hex::encode(Sha256::digest(self.origin.id.as_bytes())),
            self.revision
        )
    }
    fn sign(&self, key: &Signer) -> Result<[u8; 32]> {
        let mut mac = key.clone();
        mac.update(&serde_json::to_vec(&("connect-private-sip/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let o = &self.origin;
        if o.restore
            || o.tenant <= 0
            || o.actor <= 0
            || o.room <= 0
            || self.at <= 0
            || !(1..=9_007_199_254_740_991).contains(&self.revision)
        {
            return Err(Error::storage());
        }
        let mut deliveries = vec![];
        if let Some(p) = &self.progress {
            deliveries.push(Delivery {
                recipient_k: o.actor,
                membership_epoch: Some(i64::try_from(p.epoch).map_err(err)?),
                projection: 1,
            });
            if let Some(n) = &self.notice {
                deliveries.clear();
                for (key, _, _, epoch) in &n.audience {
                    if *key <= 0 || *epoch == 0 {
                        return Err(Error::storage());
                    }
                    deliveries.push(Delivery {
                        recipient_k: *key,
                        membership_epoch: Some(i64::try_from(*epoch).map_err(err)?),
                        projection: 1,
                    });
                }
                deliveries.sort_by_key(|d| d.recipient_k);
                if n.private && deliveries.len() != 2
                    || !(2..=256).contains(&deliveries.len())
                    || deliveries
                        .windows(2)
                        .any(|w| w[0].recipient_k == w[1].recipient_k)
                {
                    return Err(Error::storage());
                }
            }
        } else if !matches!(self.action, Action::Discard) || self.notice.is_some() {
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
            revision: Some(
                self.progress
                    .as_ref()
                    .map_or(self.revision, |p| p.revision as i64),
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
    matches!(&entry.fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("private_exec_sip_"))
}
fn decode(entry: &Entry) -> Result<Signed> {
    let e: Signed = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if e.sip.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(e)
}
pub(super) fn check(entry: &Entry) -> Result<()> {
    decode(entry).map(|_| ())
}
pub(crate) fn projection(body: &[u8]) -> Result<Option<(Progress, String, Option<Notice>)>> {
    let Ok(s) = serde_json::from_slice::<Signed>(body) else {
        return Ok(None);
    };
    let id = s.sip.event();
    Ok(Some((
        s.sip.progress.ok_or_else(Error::storage)?,
        id,
        s.sip.notice,
    )))
}
fn validate_target(
    c: &Connection,
    start: &Start,
    tenant: i64,
    mut history: Option<(&mut crate::identity::History, i64)>,
) -> Result<()> {
    // This verifies the original scope only. Recovery cannot turn a withdrawn
    // grant back into permission for fresh media.
    if let Some(v) = &start.public {
        let id = &start.source.conversation_id;
        let room = match &mut history {
            Some((index, seq)) => {
                index.matches_room(c, *seq, id, &v.tenant, (v.origin.tenant, v.origin.room))?
            }
            None => {
                let room = crate::membership::journal::room(c, id)?;
                room.tenant == v.tenant && room.key == v.origin.room
            }
        };
        if !room {
            let refused = Err(Error::storage());
            return if history.is_some() {
                crate::ephemeral_journal::recovering("initial-telephone-room", refused)
            } else {
                refused
            };
        }
    }
    let mut person = |id: &str| match &mut history {
        Some((index, seq)) => index.before(c, *seq)?.identities.get(id).map_err(err),
        None => crate::identity::directory::lookup(c, id).map_err(err),
    };
    if let Some(v) = &start.public {
        let caller = person(&start.source.caller.identity_id)?;
        if caller.tenant_id != v.tenant || caller.keys != Some((v.origin.tenant, v.origin.actor)) {
            return Err(Error::storage());
        }
    }
    for (key, id, _, _) in &start.audience {
        if person(id)?.keys != Some((tenant, *key)) {
            return Err(Error::storage());
        }
    }
    Ok(())
}
impl Action {
    fn decision(&self) -> Option<&native_control::Decision> {
        match self {
            Self::Cancel(decision) => Some(decision),
            Self::Release(release) => Some(&release.decision),
            _ => None,
        }
    }
}
impl Directory {
    /// A decision names its target truly, and its own IDs are new.
    fn fresh(&self, d: &native_control::Decision, target: &Child, issuer: &str) -> Result<()> {
        let value = json(&d.intent)?;
        let (digest, intent) = crate::transitions::digest(&value)?;
        if d.record.is_empty()
            || d.operation.is_empty()
            || d.digest != digest
            || intent != d.intent
            || value["target_operation_id"] != target.start.operation
            || self.records.contains_key(&d.record)
            || self.decisions.contains_key(&d.record)
            || self.names.contains_key(&(
                target.tenant.clone(),
                issuer.to_owned(),
                d.operation.clone(),
            ))
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    pub(super) fn check_restart(&self, runtime: &str) -> Result<()> {
        self.children
            .values()
            .try_for_each(|child| child.check_restart(runtime))
    }
}
type Outcome = (Option<Child>, Option<Progress>, Option<Notice>);
impl State {
    fn sip_step(&self, a: &Basis, d: &Data) -> Result<Outcome> {
        let p = &a.progress;
        let id = &p.record;
        let leg = &a.leg;
        let at = d.at;
        let old = self.sip.children.get(id);
        if self.sip.discarded.contains(id)
            || leg.sip_policy.is_none()
            || d.origin != a.origin
            || at < a.created
            || self.providers.contains_key(id)
            || d.previous != old.map_or([0; 32], |v| v.seal)
            || d.revision != old.map_or(1, |v| v.revision + 1)
            || old.is_some_and(|v| v.gone() && !matches!(d.action, Action::Cancel(_)) || at < v.at)
        {
            return Err(Error::storage());
        }
        let active = p.state == OperationState::Accepted
            && !self.records.contains_key(id)
            && at < a.expires
            && old.is_none_or(|v| {
                at < v.start.expires && !v.state.terminal() && v.state != OperationState::Unknown
            });
        let mut v = match (&d.action, old) {
            (Action::Discard, None) => return Ok((None, None, None)),
            (Action::Prepare(start), None) if active => {
                let r = start.as_ref();
                let s = &r.source;
                let mut members = s
                    .audience
                    .iter()
                    .map(|m| {
                        (
                            m.identity_id.clone(),
                            m.participant_id.clone(),
                            m.membership_epoch,
                        )
                    })
                    .collect::<Vec<_>>();
                members.sort();
                let mut keys = r
                    .audience
                    .iter()
                    .map(|(_, identity, pid, e)| (identity.clone(), pid.clone(), *e))
                    .collect::<Vec<_>>();
                keys.sort();
                let op = if a.private {
                    format!(
                        "tpinit_{}",
                        hex::encode(Sha256::digest(format!("{}\0{}", id, leg.connection)))
                    )
                } else {
                    format!(
                        "tinit_{}",
                        hex::encode(Sha256::digest(format!(
                            "{}\0{}",
                            s.parent.record_id(),
                            s.target.participant_id
                        )))
                    )
                };
                let (digest, intent) = crate::transitions::digest(
                    &json!({"parent":s.parent,"target":s.target.participant_id,"policy":r.policy}),
                )?;
                if a.private == r.public.is_some()
                    || a.private
                        && !matches!(&s.parent,InitialTelephoneParent::Consultation{record_id,connection_id} if record_id==id && *connection_id==leg.connection)
                    || !a.private
                        && self.sip.invitations.contains_key(&(
                            s.parent.record_id().into(),
                            s.target.participant_id.clone(),
                        ))
                    || !a.private
                        && self
                            .sip
                            .public_slots
                            .by_session
                            .get(&s.session_id)
                            .is_some_and(|rows| rows.contains_key(&leg.connection))
                    || s.caller.identity_id != p.issuer
                    || s.caller.participant_id != p.participant
                    || s.caller.membership_epoch != p.epoch
                    || s.conversation_id != p.conversation
                    || s.session_id != p.session
                    || r.credential != leg.credential
                    || s.endpoint_id != leg.endpoint
                    || s.endpoint_revision != leg.revision
                    || s.device_id != leg.device
                    || s.target.participant_id != leg.participant
                    || s.target.membership_epoch != leg.epoch
                    || !s.audience.contains(&s.target)
                    || a.private && s.audience.len() != 2
                    || keys != members
                    || serde_json::to_string(&members).map_err(err)? != leg.audience
                    || serde_json::to_string(&r.policy).map_err(err)?.as_str()
                        != leg.sip_policy.as_deref().ok_or_else(Error::storage)?
                    || r.policy.endpoint_id != s.endpoint_id
                    || r.digest != digest
                    || r.intent != intent
                    || r.operation != op
                    || r.record.is_empty()
                    || r.worker.is_empty()
                    || r.expires <= at
                    || r.expires > a.expires
                    || self.sip.records.contains_key(&r.record)
                    || self
                        .sip
                        .names
                        .contains_key(&(a.tenant.clone(), p.issuer.clone(), op))
                {
                    return Err(Error::storage());
                }
                Child {
                    start: Arc::new(r.clone()),
                    name: leg.connection.clone(),
                    runtime: a.runtime.clone(),
                    tenant: a.tenant.clone(),
                    created: at,
                    at,
                    revision: 1,
                    seal: [0; 32],
                    state: OperationState::Accepted,
                    attempt: None,
                    core: None,
                    call: None,
                    effect: None,
                    signalled: None,
                    answer: None,
                    codec: None,
                    answered: None,
                    accepted: false,
                    topology: None,
                    acceptance: None,
                    connected: None,
                    ready: None,
                    retired: None,
                    released: None,
                    closure: None,
                    receives: HashMap::new(),
                    events: vec![],
                    cancelled: false,
                }
            }
            (action, Some(old)) => {
                let mut v = old.as_ref().clone();
                match action {
                    Action::Allocate(t) if active && v.attempt.is_none() && !t.is_empty() => {
                        v.attempt = Some(t.clone());
                        v.state = OperationState::Preparing;
                    }
                    Action::Allocated(core, call)
                        if active
                            && v.attempt.is_some()
                            && v.call.is_none()
                            && !core.is_empty()
                            && !call.is_empty() =>
                    {
                        v.core = Some(core.clone());
                        v.call = Some(call.clone());
                    }
                    Action::Signal(effect)
                        if active
                            && v.call.is_some()
                            && v.effect.is_none()
                            && !effect.is_empty() =>
                    {
                        v.effect = Some(effect.clone());
                        v.signalled = Some(at);
                    }
                    Action::Answer {
                        codec,
                        observation,
                        accepted,
                    } if a.private
                        && v.effect.is_some()
                        && v.answer.is_none()
                        && (!*accepted || active)
                        && !codec.is_empty()
                        && json(observation)?.is_object() =>
                    {
                        v.answer = Some(observation.clone());
                        v.codec = Some(codec.clone());
                        v.answered = Some(at);
                        v.accepted = *accepted;
                        if !v.accepted {
                            v.state = OperationState::Unknown
                        }
                    }
                    Action::Observe {
                        observation,
                        codec,
                        topology,
                    } if !a.private && v.effect.is_some() && v.answer.is_none() => {
                        v.answer = Some(observation.clone());
                        v.codec = Some(codec.clone());
                        v.answered = Some(at);
                        v.topology = *topology;
                        if topology.is_none() {
                            v.state = OperationState::Unknown;
                        }
                    }
                    Action::Accept(operation)
                        if !a.private
                            && active
                            && v.answer.is_some()
                            && v.topology.is_some()
                            && !v.accepted
                            && operation == &format!("answer_{}", v.start.record) =>
                    {
                        v.acceptance = Some(operation.clone());
                        v.accepted = true;
                    }
                    Action::Reject
                        if !a.private
                            && v.state == OperationState::Preparing
                            && v.answer.is_some()
                            && !v.accepted =>
                    {
                        v.state = OperationState::Unknown;
                    }
                    Action::Ready(details) if active && v.accepted && v.ready.is_none() => {
                        let x = json(details)?;
                        if x["connection_id"] != v.name
                            || x["membership_epoch"] != leg.epoch
                            || x["participant_id"] != leg.participant
                            || x["device_id"] != leg.device
                            || x["endpoint_id"] != leg.endpoint
                            || x["generation"] != 1
                            || a.private
                                && (x["private_audio"] != true
                                    || x["private_consultation_record_id"] != *id
                                    || x["runtime_connection_id"].as_str() != v.core.as_deref()
                                    || x["call_id"].as_str() != v.call.as_deref()
                                    || x["stream_revision"] != 2)
                            || !a.private
                                && (x.get("private_audio").is_some()
                                    || x["stream_revision"].as_u64().is_none())
                            || x["codec"].as_str() != v.codec.as_deref()
                        {
                            return Err(Error::storage());
                        }
                        v.connected = Some(details.clone());
                        v.ready = Some(at);
                        v.state = OperationState::Completed;
                    }
                    Action::Receive(details)
                        if !a.private
                            && v.ready.is_some()
                            && v.state == OperationState::Completed =>
                    {
                        let x = json(details)?;
                        let pid = x["participant_id"].as_str().ok_or_else(Error::storage)?;
                        if x["kind"] != "original-participant-receive"
                            || x["generation"] != 1
                            || x["runtime_connection_id"].as_str() != v.core.as_deref()
                            || x["call_id"].as_str() != v.call.as_deref()
                            || !x["streams"].as_array().is_some_and(|s| s.len() == 1)
                            || pid == v.start.source.target.participant_id
                            || !v
                                .start
                                .audience
                                .iter()
                                .any(|(_, _, p, e)| p == pid && x["membership_epoch"] == *e)
                            || v.receives
                                .insert(pid.to_string(), details.clone())
                                .is_some()
                        {
                            return Err(Error::storage());
                        }
                    }
                    Action::Abandon if v.effect.is_none() => {
                        v.retired = Some(at);
                        v.state = OperationState::Failed;
                    }
                    Action::Retire(details) if v.effect.is_some() => {
                        let x = json(details)?;
                        if x["kind"] != "owned-runtime-absent"
                            || x["generation"] != 1
                            || x["runtime_connection_id"].as_str() != v.core.as_deref()
                            || x["call_id"].as_str() != v.call.as_deref()
                        {
                            return Err(Error::storage());
                        }
                        let refused = match &x["refused"] {
                            serde_json::Value::Null => false,
                            status => {
                                if !status.as_u64().is_some_and(|s| (300..700).contains(&s)) {
                                    return Err(Error::storage());
                                }
                                true
                            }
                        };
                        // Our side is gone, so what this runtime kept for the
                        // dial is free. What became of the dial is known only
                        // if it was answered or its refusal was received: a
                        // phone that never replied may have been picked up.
                        v.retired = Some(at);
                        v.closure = Some(details.clone());
                        if !v.state.terminal() {
                            v.state = if refused || v.answer.is_some() {
                                OperationState::Failed
                            } else {
                                OperationState::Unknown
                            };
                        }
                    }
                    Action::Cancel(decision) => {
                        let (state, disposition) = v.cancel_state();
                        let expected = json!({"target_operation_id":v.start.operation,"state_at_decision":state,"disposition":disposition,"evidence_id":null});
                        if decision.command != "operation.cancel" || decision.result != expected {
                            return Err(Error::storage());
                        }
                        self.sip.fresh(decision, &v, &p.issuer)?;
                        if !v.state.terminal() {
                            v.cancelled = true;
                            v.state = state;
                            if state == OperationState::Cancelled {
                                v.retired = Some(at);
                            }
                        }
                    }
                    Action::Release(release) => {
                        self.sip.fresh(&release.decision, &v, &p.issuer)?;
                        v.release(release, at)?;
                    }
                    Action::Free(freed) => v.free(freed, at)?,
                    Action::Fence if !v.state.terminal() && v.state != OperationState::Unknown => {
                        if v.effect.is_some() {
                            v.state = OperationState::Unknown;
                        } else {
                            v.state = OperationState::Failed;
                            v.retired = Some(at);
                        }
                    }
                    _ => return Err(Error::storage()),
                }
                v
            }
            _ => return Err(Error::storage()),
        };
        if let Some(answer) = &v.answer {
            let x = json(answer)?;
            if answer.len() > 4096
                || x["kind"] != "answered"
                || x["runtime_connection_id"].as_str() != v.core.as_deref()
                || x["call_id"].as_str() != v.call.as_deref()
                || x["codec"].as_str() != v.codec.as_deref()
                || v.codec
                    .as_ref()
                    .is_none_or(|c| c.is_empty() || c.len() > 64)
            {
                return Err(Error::storage());
            }
        }
        v.at = at;
        v.revision = d.revision;
        let notice = if matches!(
            d.action,
            Action::Ready(_) | Action::Retire(_) | Action::Release(_)
        ) && v.answered.is_some()
        {
            let retired = v.gone();
            Some(Notice {
                private: a.private,
                audience: v.start.audience.clone(),
                connection: ConnectionState {
                    connection_id: v.name.clone(),
                    session_id: p.session.clone(),
                    endpoint_id: leg.endpoint.clone(),
                    participant_id: leg.participant.clone(),
                    membership_epoch: leg.epoch,
                    device_id: leg.device.clone(),
                    state: if retired { "retired" } else { "ready" }.into(),
                    generation: if retired { 2 } else { 1 },
                    revision: v.connection_revision(),
                    stream_revision: if retired {
                        None
                    } else {
                        json(v.connected.as_deref().ok_or_else(Error::storage)?)?["stream_revision"]
                            .as_u64()
                    },
                    replaces: None,
                },
            })
        } else {
            None
        };
        let mut progress = p.clone();
        progress.record = v.start.record.clone();
        progress.operation = v.start.operation.clone();
        progress.original_digest = v.start.digest.clone();
        progress.command = "connection.offer".into();
        progress.revision = d.revision as u64;
        progress.previous = progress.revision - 1;
        progress.state = v.state;
        progress.result = None;
        progress.preparing = v.state == OperationState::Preparing;
        if let Some(decision) = d.action.decision() {
            progress.record = decision.record.clone();
            progress.operation = decision.operation.clone();
            progress.original_digest = decision.digest.clone();
            progress.command = decision.command.clone();
            progress.state = OperationState::Completed;
            progress.revision = 1;
            progress.previous = 0;
            progress.preparing = false;
        } else if notice.is_none() || v.start.audience.iter().any(|(_, i, _, _)| *i == p.issuer) {
            v.events.push(d.event());
        }
        Ok((Some(v), Some(progress), notice))
    }
    pub(super) fn restore_sip(
        &mut self,
        c: &Connection,
        entry: &Entry,
        w: &Signer,
        controls: &native_control::State,
        media: &mut media::Index,
        history: &mut crate::identity::History,
    ) -> Result<()> {
        let env = decode(entry)?;
        let d = env.sip;
        let parent = self.call_basis(
            controls.parent(&d.origin.id).as_ref(),
            &d.origin.id,
            &d.action,
        )?;
        if d.sign(w)? != env.seal {
            return Err(Error::storage());
        }
        if let Action::Prepare(start) = &d.action {
            validate_target(c, start, d.origin.tenant, Some((history, entry.seq)))?;
        }
        let (child, p, notice) = self.sip_step(&parent, &d)?;
        if p != d.progress || notice != d.notice {
            return Err(Error::storage());
        }
        if let Some(projection) = receive_update(&d, child.as_ref(), media, true)? {
            media.insert(projection.connection.clone(), projection);
        }
        self.sip.publish(d, child, env.seal);
        Ok(())
    }
}
/// Resolve one issued private call by its original parent. Prepare and
/// Ready validate the exact audience, connection, generation, endpoint,
/// stream and private-audio tuple on both publication and replay. A matched
/// parent must never fall through to a historical connection on failure.
pub(crate) fn private_call(
    c: &Connection,
    phone: &crate::InitialTelephoneMediaOrigin,
    policy: &Policy,
    observation: &str,
    runtime: &str,
) -> Result<bool> {
    match private_answer(c, phone, policy, observation, runtime, false)? {
        Some(true) => Ok(true),
        Some(false) => Err(Error::forbidden()),
        None => Ok(false),
    }
}

/// A private answer may authorize quarantine before Ready, only while
/// the signed parent is accepted and has no lease or effect. The same
/// immutable attempt is required for a subsequent connected reader.
pub(crate) fn private_answer(
    c: &Connection,
    phone: &crate::InitialTelephoneMediaOrigin,
    policy: &Policy,
    observation: &str,
    runtime: &str,
    quarantine: bool,
) -> Result<Option<bool>> {
    let source = phone.source();
    let parent = source.parent.record_id();
    let Some(root) = native_control::parent(c, parent)? else {
        if crate::operations::application::history::installed(c)?
            .is_some_and(|names| !names.prior_connection(phone.connection_id()))
        {
            return Err(Error::forbidden());
        }
        return Ok(None);
    };
    if quarantine && !unclaimed(c, parent)?.unwrap_or(false) {
        return Err(Error::forbidden());
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let state = index.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    let (origin, issued, leg) = state.links.binding(parent).ok_or_else(Error::forbidden)?;
    let child = state
        .sip
        .children
        .get(parent)
        .ok_or_else(Error::forbidden)?;
    let start = &child.start;
    if !owner.current()
        || quarantine && state.attempt(parent).is_some()
        || root.progress.command != "session.consult"
        || root.progress.conversation != source.conversation_id
        || root.progress.session != source.session_id
        || root.admission.connection.as_ref() != Some(&leg.primary)
        || root.admission.runtime != runtime
        || origin != &control::origin(&root)
        || issued != runtime
        || leg.sip_policy.is_none()
        || leg.offer.is_some()
        || leg.credential != start.credential
        || !root
            .admission
            .members
            .get(&leg.participant)
            .is_some_and(|(identity, epoch)| {
                identity == &source.target.identity_id && *epoch == leg.epoch
            })
        || leg.connection != phone.connection_id()
        || leg.endpoint != source.endpoint_id
        || leg.device != source.device_id
        || leg.revision != source.endpoint_revision
        || leg.participant != source.target.participant_id
        || leg.epoch != source.target.membership_epoch
        || state.sip.discarded.contains(parent)
        || start.public.is_some()
        || start.record != phone.record_id()
        || &start.source != source
        || &start.policy != policy
        || child.name != leg.connection
        || child.runtime != runtime
        || child.cancelled
        || child.attempt.is_none()
        || child.core.as_deref() != Some(phone.runtime_connection_id())
        || child.call.as_deref() != Some(phone.sip_call_id())
        || child.effect.is_none()
        || child.answered.is_none()
        || !child.accepted
        || child.acceptance.is_some()
        || child.answer.as_deref() != Some(observation)
        || child.codec.as_deref() != Some(phone.codec())
        || child.gone()
    {
        return Err(Error::forbidden());
    }
    match (child.state, child.ready, &child.connected) {
        (OperationState::Preparing, None, None) if quarantine => Ok(Some(false)),
        (OperationState::Completed, Some(_), Some(ready)) => {
            let details = json(ready)?;
            if details["private_audio"] != true
                || details["private_consultation_record_id"] != parent
                || details["connection_id"] != child.name
                || details["generation"] != 1
                || details["runtime_connection_id"] != phone.runtime_connection_id()
                || details["call_id"] != phone.sip_call_id()
            {
                return Err(Error::forbidden());
            }
            Ok(Some(true))
        }
        _ => Err(Error::forbidden()),
    }
}

pub(in crate::transitions) fn unclaimed(c: &Connection, record: &str) -> Result<Option<bool>> {
    Ok(native_control::row(c, record, false)?.map(|row| {
        row.record.command_type == "session.consult"
            && row.record.record_id == record
            && row.record.state == OperationState::Accepted
            && row.worker.is_none()
            && !row.record.cancel_requested
            && row.record.effects.is_empty()
            && !row.tombstoned
    }))
}

pub(crate) fn installed(c: &Connection, id: &str) -> Result<bool> {
    Ok(native_control::parent(c, id)?.is_some())
}

/// Keep all ambiguous initial calls in the Session fence until actual
/// retirement or an attributed release. A different Session or a mere cancellation is not a release.
pub(crate) fn session_unknown(c: &Connection, session: &str) -> Result<bool> {
    if crate::operations::application::history::installed(c)?.is_none() {
        return c.query_row(
            "SELECT EXISTS(SELECT 1 FROM current_native_connections WHERE session_id=?1 AND state='unknown')",
            [session], |row| row.get(0),
        ).map_err(err);
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    {
        let state = index.0.read().map_err(err)?;
        for slots in [&state.links.phones, &state.sip.public_slots] {
            if let Some(rows) = slots.by_session.get(session) {
                for (connection, parent) in rows {
                    let Some(child) = state.sip.children.get(parent) else {
                        // A private reservation is visible before allocation.
                        continue;
                    };
                    if child.name != *connection || child.start.source.session_id != session {
                        return Err(Error::storage());
                    }
                    if child.state == OperationState::Unknown && !child.gone() {
                        return Ok(true);
                    }
                }
            }
        }
    }
    let unknown = crate::transitions::native_command::has_unknown_connection(c, session)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(unknown)
}

/// Resolve an existing private call without constructing a display row.
/// Immutable Start metadata still requires the caller's current parent read.
pub(in crate::transitions) fn private_original(
    c: &Connection,
    parent: &str,
    connection: &str,
    runtime: &str,
) -> Result<Option<Arc<Start>>> {
    let Some(child) = read(c, |d| d.children.get(parent).cloned())? else {
        return Ok(None);
    };
    if child.runtime != runtime
        || child.name != connection
        || child.start.public.is_some()
        || !matches!(&child.start.source.parent, InitialTelephoneParent::Consultation {
            record_id, connection_id,
        } if record_id == parent && connection_id == connection)
    {
        return Err(Error::forbidden());
    }
    Ok(Some(child.start.clone()))
}
pub(crate) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    action: Action,
) -> Result<()> {
    commit_if(store, tx, id, action, || Ok(()))
}
/// One signed step of a call, not yet written.
struct Step {
    env: Signed,
    child: Option<Child>,
    fact: Fact,
    /// The call was being placed and this step ends that.
    ending: bool,
    parent: Option<native_control::Parent>,
}
/// Decide the next step and stage what its commit tells the live routes.
fn step(
    store: &Store,
    tx: &rusqlite::Transaction<'_>,
    index: &Index,
    id: &str,
    action: Action,
    at: i64,
) -> Result<Step> {
    let parent = native_control::parent(tx, id)?;
    // Only these may touch a call that another runtime dialled.
    let fence = matches!(
        action,
        Action::Fence | Action::Cancel(_) | Action::Release(_) | Action::Free(_)
    );
    let (d, child, ending) = {
        let s = index.0.read().map_err(err)?;
        let old = s.sip.children.get(id);
        let going = old.is_some_and(|v| v.ready.is_none() && calling(v.state));
        let parent = s.call_basis(parent.as_ref(), id, &action)?;
        if !fence && parent.runtime != store.runtime_epoch() {
            return Err(Error::forbidden());
        }
        let d = Data {
            origin: parent.origin.clone(),
            at,
            previous: old.map_or([0; 32], |v| v.seal),
            revision: old.map_or(1, |v| v.revision + 1),
            action,
            progress: None,
            notice: None,
        };
        let (next, progress, notice) = s.sip_step(&parent, &d)?;
        let over = next
            .as_ref()
            .is_some_and(|v| v.ready.is_none() && !calling(v.state));
        let ending = going && over;
        (
            Data {
                progress,
                notice,
                ..d
            },
            next,
            ending,
        )
    };
    if let Action::Prepare(start) = &d.action {
        validate_target(tx, start, d.origin.tenant, None)?;
    }
    if let Some(p) = &d.progress {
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
    }
    if fence
        || matches!(
            d.action,
            Action::Retire(_)
                | Action::Abandon
                | Action::Answer {
                    accepted: false,
                    ..
                }
        )
    {
        store.authority_writer_boundary.stage_handoff_control(id)?;
    }
    if matches!(d.action, Action::Receive(_)) {
        store
            .authority_writer_boundary
            .stage_observed_stream(&child.as_ref().ok_or_else(Error::storage)?.name)?;
    }
    let env = Signed {
        seal: d.sign(&index.1)?,
        sip: d,
    };
    let fact = env.sip.fact(serde_json::to_vec(&env).map_err(err)?)?;
    Ok(Step {
        env,
        child,
        fact,
        ending,
        parent,
    })
}
pub(crate) fn commit_if(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    action: Action,
    approve: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    let index = owner.private_executions.get().ok_or_else(Error::storage)?;
    let writer = owner
        .session_writer
        .get()
        .and_then(|b| b.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let Step {
        env,
        child,
        fact,
        ending,
        parent,
    } = step(store, &tx, index, id, action, crate::now())?;
    // The phone that was being called for a consultation will not join it.
    let session = if ending {
        parent
            .as_ref()
            .map(|p| {
                let cancelled = matches!(env.sip.action, Action::Cancel(_));
                consultation_owner::Decision::of(
                    &tx,
                    &owner,
                    &p.progress,
                    &p.admission,
                    consultation_owner::Moment::Ended { cancelled },
                )
            })
            .transpose()?
            .flatten()
    } else {
        None
    };
    let until = match &env.sip.action {
        Action::Prepare(_)
        | Action::Allocate(_)
        | Action::Allocated(..)
        | Action::Signal(_)
        | Action::Answer { accepted: true, .. }
        | Action::Ready(_)
        | Action::Accept(_) => child.as_ref().ok_or_else(Error::storage)?.start.expires,
        _ => i64::MAX,
    };
    let receive = matches!(env.sip.action, Action::Receive(_));
    let tx = MovementTransaction::new(tx);
    let debit = store.reserve_journal_deliveries(&tx, fact.deliveries.len())?;
    writer.append_application(&tx, &fact).map_err(err)?;
    approve()?;
    let mut s = index.0.write().map_err(err)?;
    if !owner.current()
        || crate::now() >= until
        || s.sip.discarded.contains(id)
        || s.sip.children.get(id).map_or([0; 32], |v| v.seal) != env.sip.previous
    {
        return Err(Error::forbidden());
    }
    let mut streams = if receive {
        Some(media::directory(&owner)?.write().map_err(err)?)
    } else {
        None
    };
    let update = if let Some(m) = streams.as_ref() {
        receive_update(&env.sip, child.as_ref(), m, false)?
    } else {
        None
    };
    let reserved = if matches!(env.sip.action, Action::Signal(_)) {
        let p = env.sip.progress.as_ref().ok_or_else(Error::storage)?;
        store.hold_telephone_provider(&p.conversation, &p.session, &p.record, false)?;
        Some(p)
    } else {
        None
    };
    // The hold is named after the call. A release's progress names the decision.
    let ended = matches!(
        env.sip.action,
        Action::Retire(_) | Action::Release(_) | Action::Free(_)
    )
    .then(|| child.as_ref().map(|v| v.start.clone()))
    .flatten();
    let mut vetoed = false;
    if tx.commit_with_veto(|| vetoed = true).is_err() {
        // No INVITE can have been granted on a veto. Never release a prior
        // submission or interpret an ambiguous commit as a failed attempt.
        drop(streams);
        drop(s);
        if let Some(p) = reserved.filter(|_| vetoed) {
            store.retire_provider_release(
                &p.conversation,
                &p.session,
                format!("sip:{}", p.record),
            )?;
        }
        return Err(Error::storage());
    }
    debit.committed();
    if let (Some(index), Some(entry)) = (streams.as_mut(), update) {
        index.insert(entry.connection.clone(), entry);
    }
    s.sip.publish(env.sip, child, env.seal);
    drop(streams);
    drop(s);
    if let Some(session) = session {
        session.kept();
    }
    if let Some(start) = ended {
        let (cid, sid) = (&start.source.conversation_id, &start.source.session_id);
        store.retire_provider_release(cid, sid, format!("sip:{}", start.record))?;
    }
    Ok(())
}
fn calling(state: OperationState) -> bool {
    matches!(state, OperationState::Accepted | OperationState::Preparing)
}
fn read<T>(c: &Connection, f: impl FnOnce(&Directory) -> Option<T>) -> Result<Option<T>> {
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
    Ok(f(&s.sip))
}
pub(crate) fn find(c: &Connection, tenant: &str, owner: &str, id: &str) -> Result<Option<String>> {
    read(c, |d| {
        d.names
            .get(&(tenant.into(), owner.into(), id.into()))
            .cloned()
    })
}
fn causal_page(ids: &[String]) -> (Vec<String>, u64) {
    (
        ids.iter().take(100).cloned().collect(),
        ids.len().saturating_sub(100) as u64,
    )
}
pub(crate) fn events(c: &Connection, id: &str) -> Result<Option<(Vec<String>, u64)>> {
    read(c, |d| {
        Some(causal_page(&d.children.get(d.records.get(id)?)?.events))
    })
}
pub(crate) fn parent(c: &Connection, id: &str) -> Result<Option<String>> {
    read(c, |d| d.records.get(id).cloned())
}
/// Snapshot one signed child without rendering a public operation or its
/// causal events. An attempt owns this exact dialog only while its principal,
/// runtime and lease are still current. The caller verifies those live facts.
pub(in crate::transitions) struct Call {
    pub root: String,
    pub start: Arc<Start>,
    pub connection: String,
    pub runtime: String,
    pub state: OperationState,
    pub cancelled: bool,
    pub attempt: Option<String>,
    pub binding: Option<(String, String)>,
    pub submitted: bool,
}

pub(in crate::transitions) fn call(c: &Connection, id: &str) -> Result<Option<Call>> {
    let snapshot = read(c, |d| {
        let root = d.records.get(id)?;
        Some((root.clone(), d.children.get(root).cloned()))
    })?;
    if let Some((root, child)) = snapshot {
        crate::authority_facts::used_process_state();
        let child = child.ok_or_else(Error::storage)?;
        if child.start.record != id || child.core.is_some() != child.call.is_some() {
            return Err(Error::storage());
        }
        return Ok(Some(Call {
            root,
            start: child.start.clone(),
            connection: child.name.clone(),
            runtime: child.runtime.clone(),
            state: child.state,
            cancelled: child.cancelled,
            attempt: child.attempt.clone(),
            binding: child.core.clone().zip(child.call.clone()),
            submitted: child.effect.is_some(),
        }));
    }
    // Unissued and substituted child records have no SQL authority. Only a
    // sealed pre-journal original can still require its historical reader.
    if crate::operations::application::history::installed(c)?
        .is_some_and(|names| !names.prior_record(id))
    {
        return Err(Error::forbidden());
    }
    Ok(None)
}
pub(crate) fn outstanding(c: &Connection, id: &str) -> Result<bool> {
    Ok(read(c, |d| Some(d.spent(id)))?.unwrap_or(false))
}
impl Child {
    fn cancel_state(&self) -> (OperationState, &'static str) {
        if self.state.terminal() {
            (self.state, "already_terminal")
        } else if self.effect.is_some() {
            (OperationState::Unknown, "reconciliation_required")
        } else {
            (OperationState::Cancelled, "cancelled_before_commit")
        }
    }
    fn due(&self, store: &Store) -> bool {
        !self.state.terminal()
            && self.state != OperationState::Unknown
            && (self.start.expires <= crate::now()
                || (store.recover_foreign_runtime && self.runtime != store.runtime_epoch()))
    }
    fn connection_revision(&self) -> u64 {
        1 + self.receives.len() as u64
            + u64::from(
                self.ready.is_some()
                    || self.state == OperationState::Unknown
                    || self.answer.is_some() && !self.accepted && self.retired.is_some(),
            )
            + u64::from(self.gone())
    }
    fn view(&self, kind: &str) -> Option<Value> {
        let r = &self.start;
        let s = &r.source;
        let a = self.attempt.is_some();
        let live = a && !self.state.terminal() && self.state != OperationState::Unknown;
        let allocated = a.then_some(&self.runtime);
        let submitted = self.effect.is_some();
        Some(match kind {
            "operations" => json!([
                r.record,
                self.tenant,
                s.caller.identity_id,
                r.operation,
                r.digest,
                "connection.offer",
                s.conversation_id,
                s.session_id,
                self.name,
                null,
                r.intent,
                self.state,
                self.revision,
                self.connected,
                null,
                false,
                u64::from(a),
                self.attempt.as_ref().filter(|_| live),
                live.then_some(r.expires),
                self.created,
                self.at,
                r.expires,
                1,
                live.then_some(&r.worker),
                false,
                self.cancelled
            ]),
            "phone" => json!([
                r.record,
                s.parent.record_id(),
                if r.public.is_some() {
                    "invitation"
                } else {
                    "consultation"
                },
                r.credential,
                s.target.participant_id,
                s.endpoint_id,
                serde_json::to_string(s).ok()?,
                serde_json::to_string(&r.policy).ok()?,
                a,
                self.attempt,
                allocated,
                self.core,
                self.call,
                submitted,
                self.effect
            ]),
            "answers" if self.answered.is_some() => json!([
                r.record,
                self.answer,
                self.codec,
                self.answered,
                self.topology,
                self.accepted,
                self.accepted
                    .then_some(self.acceptance.as_ref().unwrap_or(&r.record)),
                self.connected,
                self.ready,
                self.retired,
                self.accepted.then_some(if r.public.is_some() {
                    "public-session"
                } else {
                    "private-connection"
                })
            ]),
            "consent" if self.accepted && r.public.is_none() => json!([
                r.record,
                s.parent.record_id(),
                r.policy.endpoint_credential_id,
                s.endpoint_id,
                s.endpoint_revision,
                s.target.participant_id,
                s.target.membership_epoch,
                self.codec,
                serde_json::to_string(&s.audience).ok()?,
                self.answered
            ]),
            "effects" if submitted => json!([
                self.effect,
                r.record,
                "sip-initial",
                r.record,
                "none",
                if self.answered.is_some() {
                    "confirmed"
                } else if self.retired.is_some() || self.state == OperationState::Unknown {
                    "unknown"
                } else {
                    "submitting"
                },
                1,
                null,
                1,
                self.call,
                self.answer
            ]),
            "cleanup" if self.closure.is_some() => json!([
                format!("{}-cleanup", r.record),
                r.record,
                "sip-initial",
                format!("{}-cleanup", r.record),
                "none",
                "confirmed",
                1,
                self.effect,
                1,
                self.call,
                self.closure
            ]),
            _ => return None,
        })
    }
}
// The scoped reader and the SQL relationship adapter share the same
// reservation, discard, readiness and retirement semantics.
impl State {
    fn visit_sip(
        &self,
        scope: Option<(&str, Option<&str>)>,
        mut emit: impl FnMut(ConnectionState, String, String, Option<Arc<Child>>),
    ) -> Result<()> {
        for (slots, private) in [(&self.links.phones, true), (&self.sip.public_slots, false)] {
            slots.visit(scope, |session, name, id| {
                let child = self.sip.children.get(id);
                if child.is_some_and(|p| {
                    p.name != name
                        || p.start.source.session_id != session
                        || private == p.start.public.is_some()
                }) {
                    return Err(Error::storage());
                }
                let (participant, epoch, endpoint, device, identity, tenant) = if private {
                    let v = self.links.candidate(id).ok_or_else(Error::storage)?;
                    let audience: Vec<(String, String, u64)> =
                        serde_json::from_str(&v.audience).map_err(err)?;
                    let (identity, _, _) = audience
                        .into_iter()
                        .find(|(_, pid, e)| *pid == v.participant && *e == v.epoch)
                        .ok_or_else(Error::storage)?;
                    (
                        &v.participant,
                        v.epoch,
                        &v.endpoint,
                        &v.device,
                        identity,
                        v.tenant.as_ref().ok_or_else(Error::storage)?,
                    )
                } else {
                    let p = child.ok_or_else(Error::storage)?;
                    let v = &p.start.source;
                    (
                        &v.target.participant_id,
                        v.target.membership_epoch,
                        &v.endpoint_id,
                        &v.device_id,
                        v.target.identity_id.clone(),
                        &p.tenant,
                    )
                };
                let retired = self.sip.discarded.contains(id) || child.is_some_and(|p| p.gone());
                let ready = child.filter(|p| !retired && p.ready.is_some());
                let state = if retired {
                    "retired"
                } else if ready.is_some() {
                    "ready"
                } else if child.is_some_and(|p| p.state == OperationState::Unknown) {
                    "unknown"
                } else {
                    "preparing"
                };
                emit(
                    ConnectionState {
                        connection_id: name.into(),
                        session_id: session.into(),
                        participant_id: participant.clone(),
                        membership_epoch: epoch,
                        endpoint_id: endpoint.clone(),
                        device_id: device.clone(),
                        generation: if retired { 2 } else { 1 },
                        replaces: None,
                        state: state.into(),
                        revision: child
                            .map_or(if retired { 2 } else { 1 }, |p| p.connection_revision()),
                        stream_revision: None,
                    },
                    identity,
                    tenant.clone(),
                    ready.cloned(),
                );
                Ok(())
            })?;
        }
        Ok(())
    }
}

/// The mount seals historical Connection names, including established
/// telephone replacements. Only those Sessions and unmounted stores need
/// the relationship adapter. An empty mounted roster is authoritative.
pub(crate) fn installed_roster(
    c: &Connection,
    conversation: &str,
    session: &str,
    runtime: &str,
) -> Result<Option<std::collections::BTreeSet<String>>> {
    let Some(names) = crate::operations::application::history::installed(c)? else {
        return Ok(None);
    };
    if names.prior_session_connections(session) {
        return Ok(None);
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    let state = writer.private_executions.0.read().map_err(err)?;
    // Inspect public invitations and private reservations under one lock.
    let mut expected = std::collections::BTreeSet::new();
    let mut valid = true;
    state.visit_sip(Some((session, None)), |_, _, _, ready| {
        let Some(child) = ready
            .filter(|v| v.runtime == runtime && v.start.source.conversation_id == conversation)
        else {
            return;
        };
        valid &= child.accepted
            && child.answered.is_some()
            && child.connected.is_some()
            && child.state == OperationState::Completed
            && child
                .core
                .as_ref()
                .is_some_and(|id| expected.insert(id.clone()));
    })?;
    if !valid || !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(Some(expected))
}

/// Match an initial phone to the accepted answer and the same observed
/// call. The Ready fold already checked endpoint, member and generation.
pub(in crate::transitions) fn issued_connection(
    c: &Connection,
    connection: &str,
    runtime: &str,
) -> Result<Option<crate::transitions::authority::IssuedConnection>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    issued_by_owner(&owner, connection, runtime)
}
pub(crate) fn issued_by_owner(
    owner: &InstallationOwnership,
    connection: &str,
    runtime: &str,
) -> Result<Option<crate::transitions::authority::IssuedConnection>> {
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let (slot, identity, tenant, ready) = {
        let state = index.0.read().map_err(err)?;
        let session = match (
            state.links.phones.session_by_connection.get(connection),
            state.sip.public_slots.session_by_connection.get(connection),
        ) {
            (None, None) => return Ok(None),
            (Some(Some(id)), None) | (None, Some(Some(id))) => id,
            _ => return Err(Error::forbidden()),
        };
        let mut current = None;
        state.visit_sip(
            Some((session, Some(connection))),
            |row, id, tenant, ready| {
                current = Some((row, id, tenant, ready));
            },
        )?;
        current.ok_or_else(Error::forbidden)?
    };
    let retained = if let Some(child) = &ready {
        let answer = json(child.answer.as_deref().ok_or_else(Error::forbidden)?)?;
        let connected = json(child.connected.as_deref().ok_or_else(Error::forbidden)?)?;
        child.runtime == runtime
            && connected["generation"] == slot.generation
            && child.state == OperationState::Completed
            && !child.cancelled
            && child.effect.is_some()
            && child.answered.is_some()
            && child.accepted
            && !child.gone()
            && child.core.is_some()
            && child.call.is_some()
            && answer["runtime_connection_id"].as_str() == child.core.as_deref()
            && answer["call_id"].as_str() == child.call.as_deref()
            && !crate::runtime_membership::topology::withdrawn(&owner, connection, slot.generation)?
    } else {
        false
    };
    Ok(Some(crate::transitions::authority::IssuedConnection {
        session: slot.session_id,
        participant: slot.participant_id,
        identity,
        tenant,
        epoch: slot.membership_epoch,
        generation: slot.generation,
        endpoint: slot.endpoint_id,
        state: slot.state,
        runtime: ready.map(|child| child.runtime.clone()),
        retained,
    }))
}

pub(crate) fn snapshot_connections(
    c: &Connection,
    session: &str,
    connection: Option<&str>,
) -> Result<Vec<(ConnectionState, String, String)>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(Vec::new());
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(Vec::new());
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    let mut rows = Vec::new();
    {
        let state = index.0.read().map_err(err)?;
        state.visit_sip(Some((session, connection)), |row, id, tenant, ready| {
            rows.push((row, id, tenant, ready));
        })?;
    }
    // Release call custody before consulting the independent movement ledger.
    rows.into_iter()
        .map(|(mut row, identity, tenant, ready)| {
            if let Some(call) = ready {
                let base = crate::events::stream_revision(
                    row.state.clone(),
                    call.connected.clone(),
                    Some(call.runtime.clone()),
                )
                .map_err(err)?;
                if let Some(base) = base {
                    row.stream_revision = Some(media::revision(
                        c,
                        &row.connection_id,
                        row.generation,
                        &call.runtime,
                        base,
                    )?);
                }
            }
            Ok((row, identity, tenant))
        })
        .collect()
}

pub(super) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_private_calls_v1",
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
            crate::authority_facts::used_process_state();
            let s = index.0.read().map_err(|_| SqlError::InvalidQuery)?;
            let kind = ctx.get::<String>(0)?;
            let rows = if kind == "connections" {
                let mut list = vec![];
                s.visit_sip(None, |row, identity, tenant, active| {
                    list.push(json!([
                        row.connection_id,
                        row.session_id,
                        row.participant_id,
                        row.membership_epoch,
                        identity,
                        tenant,
                        row.endpoint_id,
                        row.generation,
                        row.replaces,
                        row.state,
                        row.revision,
                        active.as_ref().map(|p| &p.runtime),
                        active.as_ref().and_then(|p| p.ready),
                        active.as_ref().and_then(|p| p.connected.as_ref())
                    ]));
                })
                .map_err(|_| SqlError::InvalidQuery)?;
                list
            } else {
                s.sip
                    .children
                    .values()
                    .filter_map(|p| p.view(&kind))
                    .collect::<Vec<_>>()
            };
            serde_json::to_string(&rows).map_err(|_| SqlError::InvalidQuery)
        },
    )
    .map_err(err)
}
pub(super) fn install(c: &Connection) -> Result<()> {
    for (base, name, kind, width) in [
        (
            "initial_telephone_operations",
            "issued_initial_telephone_operations",
            "phone",
            15,
        ),
        (
            "initial_telephone_answers",
            "issued_initial_telephone_answers",
            "answers",
            11,
        ),
        (
            "initial_telephone_private_acceptances",
            "issued_initial_telephone_private_acceptances",
            "consent",
            10,
        ),
        (
            "external_operation_effects",
            "issued_private_external_effects",
            "effects",
            11,
        ),
        ("", "issued_sip_child_operations", "operations", 26),
        ("", "issued_sip_connections", "connections", 14),
    ] {
        let cols = (0..width)
            .map(|i| format!("json_extract(item.value,'$[{i}]')"))
            .collect::<Vec<_>>()
            .join(",");
        let mut sql = format!("CREATE TEMP VIEW {name} AS ");
        if !base.is_empty() {
            sql.push_str(&format!("SELECT * FROM main.{base} UNION ALL "));
        }
        sql.push_str(&format!(
            "SELECT {cols} FROM json_each(connect_private_calls_v1('{kind}')) item"
        ));
        if kind == "effects" {
            sql.push_str(&format!(
                " UNION ALL SELECT {cols} FROM json_each(connect_private_calls_v1('cleanup')) item"
            ));
        }
        c.execute_batch(&sql).map_err(err)?;
    }
    Ok(())
}
pub(crate) fn decision(c: &Connection, id: &str) -> Result<Option<(String, String)>> {
    read(c, |d| {
        let (target, decision, ..) = d.decisions.get(id)?;
        let kind = decision.command.strip_prefix("operation.")?;
        Some((target.clone(), kind.into()))
    })
}
pub(crate) fn decision_row(
    c: &Connection,
    id: &str,
    events: bool,
) -> Result<Option<crate::transitions::rows::Saved>> {
    let Some((target, d, at, event)) = read(c, |dir| dir.decisions.get(id).cloned())? else {
        return Ok(None);
    };
    let mut row = crate::transitions::rows::unlisted(c, &target)?;
    row.initial_telephone = false;
    row.ledger = false;
    row.native_decision = true;
    row.intent = Some(d.intent);
    row.digest = d.digest;
    row.generation = 0;
    row.lease_until = None;
    row.worker = None;
    row.runtime = None;
    let r = &mut row.record;
    r.operation_id = d.operation;
    r.record_id = d.record;
    r.command_type = d.command;
    r.state = OperationState::Completed;
    r.revision = 1;
    r.connection_id = None;
    r.created_at = at;
    r.updated_at = at;
    r.expires_at = None;
    r.expected_revision = None;
    r.cancel_requested = false;
    r.effects.clear();
    r.custody = None;
    r.result = Some(d.result);
    r.problem = None;
    if events {
        r.causal_event_ids = vec![event];
    }
    Ok(Some(row))
}
pub(crate) fn due(c: &Connection, store: &Store, id: &str) -> Result<bool> {
    Ok(read(c, |d| Some(d.children.get(d.records.get(id)?)?.due(store)))?.unwrap_or(false))
}
pub(crate) fn due_ids(c: &Connection, store: &Store, limit: u32) -> Result<Vec<String>> {
    Ok(read(c, |d| {
        Some(
            d.outstanding
                .iter()
                .take_while(|(at, _)| store.recover_foreign_runtime || *at <= crate::now())
                .filter_map(|(_, id)| d.children.get(id))
                .filter(|v| v.due(store))
                .take(limit as usize)
                .map(|v| v.start.record.clone())
                .collect(),
        )
    })?
    .unwrap_or_default())
}
pub(crate) fn cancel_state(c: &Connection, id: &str) -> Result<(OperationState, &'static str)> {
    read(c, |d| {
        Some(d.children.get(d.records.get(id)?)?.cancel_state())
    })?
    .ok_or_else(Error::forbidden)
}
impl Start {
    pub(crate) fn on_invitation(
        mut self,
        c: &Connection,
        connection: String,
        tenant: String,
        runtime: String,
    ) -> Result<Self> {
        let s = &self.source;
        let (t, actor) = crate::identity::directory::keys(c, &s.caller.identity_id, &tenant)?;
        let room = crate::membership::journal::room(c, &s.conversation_id)?;
        if room.tenant != tenant {
            return Err(Error::storage());
        }
        let origin = Origin {
            tenant: t,
            actor,
            room: room.key,
            id: self.record.clone(),
            hash: self.digest.clone(),
            restore: false,
            session: s.session_id.clone(),
        };
        self.public = Some(Invitation {
            connection,
            tenant,
            runtime,
            origin,
        });
        Ok(self)
    }
}
struct Basis {
    origin: Origin,
    progress: Progress,
    tenant: String,
    runtime: String,
    expires: i64,
    leg: links::Candidate,
    private: bool,
    created: i64,
}
impl Basis {
    fn from_invitation(r: &Start) -> Result<Self> {
        let a = r.public.as_ref().ok_or_else(Error::storage)?;
        let s = &r.source;
        let o = &a.origin;
        let InitialTelephoneParent::Invitation { record_id, request } = &s.parent else {
            return Err(Error::storage());
        };
        if !matches!(
            request.action,
            connect_protocol::session_control::Action::Invite { .. }
        ) || record_id.is_empty()
            || request.session_id != s.session_id
            || request.conversation_id != s.conversation_id
            || o.restore
            || o.id != r.record
            || o.hash != r.digest
            || o.session != s.session_id
            || a.connection.is_empty()
            || a.tenant.is_empty()
            || a.runtime.is_empty()
            || r.credential.is_empty()
            || s.caller.identity_id == s.target.identity_id
            || !s.audience.contains(&s.caller)
            || !s.audience.contains(&s.target)
            || !(2..=256).contains(&s.audience.len())
        {
            return Err(Error::storage());
        }
        let progress = Progress {
            record: r.record.clone(),
            operation: r.operation.clone(),
            issuer: s.caller.identity_id.clone(),
            command: "connection.offer".into(),
            conversation: s.conversation_id.clone(),
            session: s.session_id.clone(),
            participant: s.caller.participant_id.clone(),
            epoch: s.caller.membership_epoch,
            state: OperationState::Accepted,
            original_digest: r.digest.clone(),
            previous: 0,
            revision: 1,
            result: None,
            cancelled_by: None,
            retirements: vec![],
            preparing: false,
        };
        let mut participants = s
            .audience
            .iter()
            .map(|m| {
                (
                    m.identity_id.clone(),
                    m.participant_id.clone(),
                    m.membership_epoch,
                )
            })
            .collect::<Vec<_>>();
        participants.sort();
        let leg = links::Candidate {
            connection: a.connection.clone(),
            tenant: Some(a.tenant.clone()),
            credential: r.credential.clone(),
            primary: String::new(),
            endpoint: s.endpoint_id.clone(),
            revision: s.endpoint_revision,
            device: s.device_id.clone(),
            participant: s.target.participant_id.clone(),
            epoch: s.target.membership_epoch,
            audience: serde_json::to_string(&participants).map_err(err)?,
            offer: None,
            sip_policy: Some(serde_json::to_string(&r.policy).map_err(err)?),
        };
        Ok(Self {
            origin: o.clone(),
            progress,
            tenant: a.tenant.clone(),
            runtime: a.runtime.clone(),
            expires: r.expires,
            leg,
            private: false,
            created: 0,
        })
    }
}
impl State {
    fn call_basis(&self, parent: Option<&Parent>, id: &str, action: &Action) -> Result<Basis> {
        if let Some(parent) = parent {
            if parent.progress.command != "session.consult" {
                return Err(Error::storage());
            }
            let a = &parent.admission;
            let leg = self
                .links
                .candidate(id)
                .cloned()
                .ok_or_else(Error::storage)?;
            return Ok(Basis {
                origin: super::control::origin(parent),
                progress: parent.progress.clone(),
                tenant: a.tenant.clone(),
                runtime: a.runtime.clone(),
                expires: a.expires,
                leg,
                private: true,
                created: parent.created,
            });
        }
        let r = if let Action::Prepare(start) = action {
            start.as_ref()
        } else {
            self.sip
                .children
                .get(id)
                .ok_or_else(Error::storage)?
                .start
                .as_ref()
        };
        if r.record != id {
            return Err(Error::storage());
        }
        Basis::from_invitation(r)
    }
}
pub(crate) fn reserved(c: &Connection, invite: &str, pid: &str) -> Result<bool> {
    Ok(read(c, |d| {
        Some(
            d.invitations
                .contains_key(&(invite.to_owned(), pid.to_owned())),
        )
    })?
    .unwrap_or(false))
}
impl Index {
    pub(crate) fn has_invitation(&self, invite: &str, pid: &str) -> Result<bool> {
        let state = self.0.read().map_err(err)?;
        Ok(state
            .sip
            .invitations
            .contains_key(&(invite.to_owned(), pid.to_owned())))
    }
}
fn receive_update(
    d: &Data,
    child: Option<&Child>,
    media: &media::Index,
    replay: bool,
) -> Result<Option<Arc<media::Projection>>> {
    let Action::Receive(details) = &d.action else {
        return Ok(None);
    };
    let v = child.ok_or_else(Error::storage)?;
    let base = json(v.connected.as_deref().ok_or_else(Error::storage)?)?["stream_revision"]
        .as_u64()
        .ok_or_else(Error::storage)?;
    let change = json(details)?;
    media::sip_receive(
        media,
        &v.name,
        &v.runtime,
        base,
        change["before"].as_u64().ok_or_else(Error::storage)?,
        change["after"].as_u64().ok_or_else(Error::storage)?,
        replay,
    )
    .map(Some)
}
pub(crate) fn received(c: &Connection, record: &str, pid: &str) -> Result<Option<String>> {
    read(c, |d| {
        d.children
            .get(d.records.get(record)?)?
            .receives
            .get(pid)
            .cloned()
    })
}
pub(crate) fn snapshot_ids(
    c: &Connection,
    actor: &crate::Actor,
    cid: &str,
) -> Result<Vec<(i64, String)>> {
    actor.require("operation.get")?;
    Ok(read(c, |d| {
        d.snapshots
            .get(&(actor.identity_id.clone(), cid.to_owned()))
            .cloned()
    })?
    .unwrap_or_default())
}

#[cfg(test)]
mod tests;
