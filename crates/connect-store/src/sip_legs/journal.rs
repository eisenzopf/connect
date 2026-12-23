//! SIP decisions share encrypted telephone custody. They have no recipient
//! projection. A private command includes its receipt in the same fact and a
//! worker checkpoint stores only the delta against the prior ciphertext.
use super::*;
use crate::operations::{application::Originals, receipts::Saved};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_TELEPHONE},
    MovementTransaction,
};
use connect_protocol::{tasks::EffectState, Operation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    sync::RwLock,
};
use tokio_util::sync::CancellationToken;

const DOMAIN: &[u8] = b"connect/sip-leg/v1\0";

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Scope {
    pub cid: String,
    pub room: i64,
    pub tenant: i64,
    pub tenant_id: String,
    pub actor: String,
    pub principal: i64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Member {
    pub identity: String,
    pub participant: String,
    pub epoch: u64,
}
#[derive(Clone)]
pub(super) struct Intent {
    pub id: String,
    pub request: String,
    pub actor: String,
    pub credential: String,
    pub task: Option<String>,
}
#[derive(Clone)]
pub(super) struct Row {
    pub leg: SipLeg,
    pub scope: Scope,
    pub credential: String,
    pub task: Option<String>,
    pub peer: String,
    pub audience: Vec<Member>,
    pub end: Option<Intent>,
    pub installation_copy: Option<String>,
    /// Nothing is held for this leg. Either it was still queued when this state
    /// was copied, so this copy never sent it, or a person released it. What
    /// the original did with it is unknown.
    pub released: bool,
    /// When a server took the dial from the queue. The phone rang no earlier.
    pub dialled_at: Option<i64>,
    // Never reconstructed from a journal claim. Only this installation may dispatch.
    pub claimed_here: bool,
    pub order: i64,
    pub revision: i64,
    pub digest: [u8; 32],
}
impl Row {
    pub fn terminal(&self) -> bool {
        matches!(self.leg.state.as_str(), "ended" | "failed" | "cancelled")
    }
    /// What a release of this leg is decided on.
    pub fn copied(&self) -> connect_call_settlement::CopiedCall<'_> {
        connect_call_settlement::CopiedCall {
            accepted_by: self.installation_copy.as_deref(),
            uncertain: self.leg.state == "uncertain",
            released: self.released,
        }
    }
    /// The same for a leg that this copy accepted. A leg that this process
    /// worked on may still report its end, so only one that the start found in
    /// the journal belongs to an ended runtime.
    pub fn own(&self) -> connect_call_settlement::OwnLeg {
        connect_call_settlement::OwnLeg {
            ended_runtime: !self.claimed_here,
            uncertain: self.leg.state == "uncertain",
            sent_at: self.dialled_at.and_then(|at| u64::try_from(at).ok()),
            released: self.released,
        }
    }
    pub fn foreign(&self, copy: &str) -> bool {
        self.installation_copy.as_deref() != Some(copy)
    }
    pub fn custody(&self) -> Option<connect_protocol::transitions::CallCustody> {
        crate::copied_calls::shown(self.leg.state == "uncertain", self.holds_conversation())
    }
    fn holds_conversation(&self) -> bool {
        !self.terminal() && !self.released
    }
    pub fn ready(&self) -> bool {
        self.leg.state == "pending" || (self.leg.state == "active" && self.leg.end_requested)
    }
    /// The issuer and the other side of the Session may end or release a leg.
    pub fn may_end(&self, identity: &str) -> bool {
        identity == self.scope.actor || identity == self.peer
    }
    pub fn generation(&self) -> Option<&str> {
        match self.leg.state.as_str() {
            "starting" => Some("start"),
            "ending" => self.end.as_ref().map(|v| v.id.as_str()),
            _ => None,
        }
    }
    pub fn matches_job(&self, job: &SipLegJob) -> bool {
        let leg = &job.leg;
        if !self.claimed_here
            || leg.id != self.leg.id
            || leg.session_id != self.leg.session_id
            || leg.conversation_id != self.scope.cid
            || leg.destination != self.leg.destination
            || leg.created_at != self.leg.created_at
        {
            return false;
        }
        match job.action {
            SipLegAction::Start => {
                self.credential == job.credential_id
                    && self.scope.actor == job.actor_id
                    && job.end_intent_id.is_none()
                    && leg.state == "starting"
                    && leg.connection_id.is_none()
            }
            SipLegAction::End => self.end.as_ref().is_some_and(|intent| {
                Some(&intent.id) == job.end_intent_id.as_ref()
                    && intent.actor == job.actor_id
                    && intent.credential == job.credential_id
                    && leg.state == "ending"
                    && leg.connection_id == self.leg.connection_id
            }),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Command {
    pub op: Operation,
    pub credential: String,
    pub digest: String,
    pub resources: Vec<String>,
    pub participant: (String, u64),
    pub task: Option<crate::artifact_links::TaskLinkContext>,
    pub decision: Result<Mutation>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Mutation {
    Dial {
        audience: Vec<Member>,
        peer: String,
        /// The installation copy that accepted this dial. Absent means
        /// unknown, so not this copy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        installation_copy: Option<String>,
    },
    End {
        generation: String,
        cancel: bool,
    },
    /// A person ended the hold. The command carries what they stated.
    Release {
        decided_by: crate::copied_calls::Decider,
        /// The leg is this copy's own, from a runtime that ended. Otherwise
        /// another copy accepted it.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ended_runtime: bool,
    },
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Change {
    Command(Box<Command>),
    Claim,
    Refuse {
        reason: String,
    },
    Observe {
        state: String,
        connection: Option<String>,
        reason: Option<String>,
    },
    Interrupted,
    /// Another copy accepted the dial, so this one can only leave it unknown.
    RestoredCopy,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Decision {
    installation: String,
    pub scope: Scope,
    pub id: String,
    at: i64,
    version: i64,
    previous: Option<[u8; 32]>,
    pub change: Change,
}
impl Decision {
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let key = format!("sip_leg_{}", self.id);
        let mutation_id = match &self.change {
            Change::Command(command) => {
                let name = command.op.request_id().ok_or_else(Error::storage)?;
                if name.starts_with("telephone_progress_") {
                    return Err(Error::new(
                        "invalid-request",
                        "Reserved telephone mutation name",
                    ));
                }
                name.to_owned()
            }
            _ => format!("telephone_progress_sip_{}_{}", self.id, self.version),
        };
        Ok(Fact {
            tenant_k: self.scope.tenant,
            actor_k: self.scope.principal,
            conversation_k: Some(self.scope.room),
            session_k: None,
            subject_kind: SUBJECT_TELEPHONE,
            subject_k: session_address(self.scope.tenant, self.scope.principal, &key),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            revision: Some(self.version),
            phase: Phase::Immediate {
                mutation_id,
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries: Vec::new(),
        })
    }
}

#[derive(Default)]
pub(super) struct Rows {
    /// This installation copy, from the Store's authority manager.
    pub copy: String,
    /// An operator told this copy to take over from the original.
    pub takes_over: bool,
    pub legs: HashMap<String, Row>,
    pub connections: HashMap<String, String>,
    pub prepared: HashMap<String, String>,
    pub requests: HashMap<(String, String), Saved>,
    pub pending: BTreeSet<(i64, String)>,
    pub dispatched: HashMap<String, String>,
    // A sticky signal exists only for a live local Start claim. Recovery
    // never restores permission to originate or an observer of that grant.
    pub(super) originating: HashMap<String, super::dispatch::Admission>,
    effects: HashMap<(String, String), EffectState>,
    active: HashMap<String, usize>,
}
pub(crate) struct Index {
    rows: RwLock<Rows>,
    pub(super) work: tokio::sync::Notify,
}
impl Rows {
    pub fn decider(&self) -> crate::copied_calls::Decider {
        crate::copied_calls::Decider {
            copy: self.copy.clone(),
            taken_over: self.takes_over,
        }
    }
    fn plan(&self, d: &Decision) -> Result<Option<Row>> {
        let old = self.legs.get(&d.id);
        if d.previous != old.map(|r| r.digest)
            || d.version
                != old
                    .map_or(0, |r| r.revision)
                    .checked_add(1)
                    .ok_or_else(Error::storage)?
            || d.at <= 0
            || d.id.is_empty()
            || d.scope.actor.is_empty()
            || d.scope.cid.is_empty()
            || d.scope.room <= 0
            || d.scope.tenant <= 0
            || d.scope.principal <= 0
            || old.is_some_and(|row| {
                row.scope.room != d.scope.room
                    || row.scope.tenant != d.scope.tenant
                    || row.scope.cid != d.scope.cid
                    || row.scope.tenant_id != d.scope.tenant_id
            })
        {
            return Err(conflict());
        }
        if let Change::Command(cmd) = &d.change {
            let request = cmd.op.request_id().ok_or_else(Error::storage)?;
            if cmd.credential.is_empty()
                || cmd.participant.1 == 0
                || cmd.op.conversation_id() != Some(d.scope.cid.as_str())
                || !matches!(
                    cmd.op,
                    Operation::SipDial { .. }
                        | Operation::SipEnd { .. }
                        | Operation::SipRelease { .. }
                )
                || self
                    .requests
                    .contains_key(&(d.scope.actor.clone(), request.into()))
            {
                return Err(conflict());
            }
            return cmd.next(old, &d.scope, &d.id, d.at);
        }
        let mut row = old.cloned().ok_or_else(Error::storage)?;
        if d.scope != row.scope || row.terminal() {
            return Err(conflict());
        }
        let state = row.leg.state.as_str();
        match &d.change {
            Change::Claim if row.ready() => {
                row.leg.state = if state == "pending" {
                    row.dialled_at = Some(d.at);
                    "starting"
                } else {
                    "ending"
                }
                .into();
            }
            Change::Refuse { reason } if matches!(state, "pending" | "starting") => {
                row.leg.state = if state == "pending" {
                    "failed"
                } else {
                    "cancelled"
                }
                .into();
                row.leg.ended_reason = Some(reason.clone());
                row.leg.end_requested = false;
            }
            Change::Refuse { .. }
                if matches!(state, "active" | "ending") && row.leg.end_requested =>
            {
                row.leg.state = "active".into();
                row.leg.end_requested = false;
            }
            Change::Interrupted if matches!(state, "starting" | "active" | "ending") => {
                row.leg.state = if state == "active" {
                    "failed"
                } else {
                    "uncertain"
                }
                .into();
                row.leg.ended_reason = Some("server-restarted".into());
                row.leg.end_requested = false;
            }
            Change::RestoredCopy if state != "uncertain" => {
                row.released = state == "pending";
                row.leg.state = "uncertain".into();
                row.leg.end_requested = false;
            }
            Change::Observe {
                state: next,
                connection,
                reason,
            } => {
                if !matches!(
                    next.as_str(),
                    "ended" | "failed" | "cancelled" | "uncertain" | "active"
                ) || (next == "active" && (state != "starting" || connection.is_none()))
                    || (state == "uncertain" && !matches!(next.as_str(), "ended" | "failed"))
                    || state == "pending"
                    || (row.leg.connection_id.is_some() && row.leg.connection_id != *connection)
                    || connection.as_ref().is_some_and(|id| {
                        id.is_empty()
                            || id.len() > 256
                            || self.connections.get(id).is_some_and(|leg| leg != &d.id)
                    })
                {
                    return Err(conflict());
                }
                row.leg.state = next.clone();
                row.leg.connection_id = connection.clone();
                row.leg.ended_reason = reason.clone();
                row.leg.end_requested &= next == "active";
            }
            _ => return Err(conflict()),
        }
        row.leg.updated_at = d.at;
        Ok(Some(row))
    }
    fn publish(
        &mut self,
        d: Decision,
        next: Option<Row>,
        seq: i64,
        digest: [u8; 32],
        originals: &Originals,
    ) -> Result<(bool, Option<CancellationToken>)> {
        if let Change::Command(cmd) = d.change {
            let (key, saved) = cmd.register(&d.scope, d.at, next.as_ref(), originals)?;
            self.requests.insert(key, saved);
        }
        let Some(mut row) = next else {
            return Ok((false, None));
        };
        if let Some(old) = self.legs.get(&d.id) {
            self.pending.remove(&(old.order, d.id.clone()));
            if let Some(intent) = &old.end {
                if row.end.as_ref().is_none_or(|i| i.id != intent.id) && old.leg.end_requested {
                    self.effects
                        .insert((d.id.clone(), intent.request.clone()), EffectState::Failed);
                }
            }
            if old.holds_conversation() && !row.holds_conversation() {
                let count = self
                    .active
                    .get_mut(&row.scope.cid)
                    .ok_or_else(Error::storage)?;
                *count = count.checked_sub(1).ok_or_else(Error::storage)?;
            }
        } else {
            *self.active.entry(row.scope.cid.clone()).or_default() += 1;
            row.order = seq;
        }
        row.revision = d.version;
        row.digest = digest;
        if let Some(intent) = &row.end {
            let observed = match row.leg.state.as_str() {
                "ended" | "cancelled" => EffectState::Succeeded,
                "uncertain" => EffectState::Uncertain,
                _ if !row.leg.end_requested => EffectState::Failed,
                _ => EffectState::Dispatched,
            };
            self.effects
                .entry((d.id.clone(), intent.request.clone()))
                .and_modify(|prior| {
                    if *prior != EffectState::Failed {
                        *prior = observed;
                    }
                })
                .or_insert(observed);
        }
        if row.leg.state != "starting" {
            if let Some(prepared) = self.prepared.remove(&d.id) {
                if row.leg.connection_id.is_none() {
                    self.connections.remove(&prepared);
                }
            }
        }
        if let Some(connection) = &row.leg.connection_id {
            self.connections.insert(connection.clone(), d.id.clone());
        }
        if row
            .generation()
            .is_none_or(|generation| self.dispatched.get(&d.id).is_none_or(|v| v != generation))
        {
            self.dispatched.remove(&d.id);
        }
        let ready = row.ready();
        if ready {
            self.pending.insert((row.order, d.id.clone()));
        }
        let cancelled = if row.leg.end_requested || row.leg.state != "starting" {
            self.originating.remove(&d.id).map(|a| a.cancelled)
        } else {
            None
        };
        self.legs.insert(d.id, row);
        Ok((ready, cancelled))
    }
}

pub(super) struct Candidate {
    pub fact: Fact,
    decision: Decision,
    pub row: Option<Row>,
}
impl Index {
    pub(crate) fn new(copy: &str, takes_over: bool) -> Self {
        Self {
            rows: RwLock::new(Rows {
                copy: copy.into(),
                takes_over,
                ..Default::default()
            }),
            work: Default::default(),
        }
    }
    pub(super) fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, Rows>> {
        self.rows.read().map_err(err)
    }
    pub(super) fn write(&self) -> Result<std::sync::RwLockWriteGuard<'_, Rows>> {
        self.rows.write().map_err(err)
    }
    pub(super) fn row(&self, id: &str) -> Result<Row> {
        self.read()?
            .legs
            .get(id)
            .cloned()
            .ok_or_else(Error::forbidden)
    }
    pub(crate) fn unfinished_elsewhere(&self) -> Result<usize> {
        let rows = self.read()?;
        Ok(rows
            .legs
            .values()
            .filter(|row| !row.terminal() && row.foreign(&rows.copy))
            .count())
    }
    pub(crate) fn busy(&self, cid: &str) -> Result<bool> {
        Ok(self.read()?.active.get(cid).copied().unwrap_or(0) > 0)
    }
    pub(crate) fn effect(&self, leg: &SipLeg, wire: Option<&str>) -> Result<EffectState> {
        let rows = self.read()?;
        if let Some(request) = wire {
            if let Some(state) = rows.effects.get(&(leg.id.clone(), request.into())) {
                return Ok(state.clone());
            }
            return Ok(match leg.state.as_str() {
                "ended" | "cancelled" => EffectState::Succeeded,
                "failed" => EffectState::Failed,
                "uncertain" => EffectState::Uncertain,
                _ => EffectState::Dispatched,
            });
        }
        let current = rows.legs.get(&leg.id).map(|r| &r.leg).unwrap_or(leg);
        Ok(match current.state.as_str() {
            "uncertain" => EffectState::Uncertain,
            _ if current.connection_id.is_some() => EffectState::Succeeded,
            "ended" | "failed" | "cancelled" => EffectState::Failed,
            _ => EffectState::Dispatched,
        })
    }
    /// Consume only authenticated plaintext. The telephone owner opens each
    /// envelope once and dispatches by its private domain separator.
    pub(crate) fn recover(
        &self,
        entry: &Entry,
        plaintext: &[u8],
        installation: &str,
        originals: &Originals,
    ) -> Result<bool> {
        let Some(payload) = plaintext.strip_prefix(DOMAIN) else {
            return Ok(false);
        };
        let decision: Decision = serde_json::from_slice(payload).map_err(err)?;
        if decision.installation != installation
            || decision.fact(entry.fact.body.clone())? != entry.fact
        {
            return Err(Error::storage());
        }
        let mut rows = self.write()?;
        let row = rows.plan(&decision).map_err(err)?;
        rows.publish(
            decision,
            row,
            entry.seq,
            Sha256::digest(&entry.fact.body).into(),
            originals,
        )?;
        Ok(true)
    }
    pub(super) fn prepare(
        &self,
        store: &Store,
        scope: Scope,
        id: String,
        change: Change,
    ) -> Result<Candidate> {
        let owner = store.require_runtime_owner()?;
        let writer = owner.session_writer.get().ok_or_else(unavailable)?;
        if !std::ptr::eq(self, writer.telephone.sip.as_ref()) {
            return Err(unavailable());
        }
        let rows = self.read()?;
        let old = rows.legs.get(&id);
        let decision = Decision {
            installation: writer.telephone.installation.clone(),
            scope,
            id,
            at: crate::now(),
            version: old
                .map_or(0, |r| r.revision)
                .checked_add(1)
                .ok_or_else(Error::storage)?,
            previous: old.map(|r| r.digest),
            change,
        };
        let row = rows.plan(&decision)?;
        drop(rows);
        let mut bytes = DOMAIN.to_vec();
        serde_json::to_writer(&mut bytes, &decision).map_err(err)?;
        let fact = decision.fact(writer.sdp.seal_provider(bytes)?)?;
        Ok(Candidate {
            fact,
            decision,
            row,
        })
    }
    fn wake(&self, (ready, cancelled): (bool, Option<CancellationToken>)) {
        if let Some(token) = cancelled {
            token.cancel();
        }
        if ready {
            self.work.notify_one();
        }
    }
    pub(super) fn stage(
        self: Arc<Self>,
        store: &Store,
        candidate: Candidate,
        originals: Arc<Originals>,
        until: i64,
    ) -> Result<()> {
        let Candidate {
            fact,
            decision,
            row,
        } = candidate;
        let digest = Sha256::digest(&fact.body).into();
        store.stage_application(fact, until, move |seq| {
            let ready = self
                .write()?
                .publish(decision, row, seq, digest, &originals)?;
            self.wake(ready);
            Ok(())
        })
    }
    pub(super) fn commit(
        &self,
        store: &Store,
        db: &mut Connection,
        current: &Row,
        change: Change,
        until: i64,
    ) -> Result<()> {
        let Candidate {
            fact,
            decision,
            mut row,
        } = self.prepare(store, current.scope.clone(), current.leg.id.clone(), change)?;
        if decision.previous != Some(current.digest) {
            return Err(conflict());
        }
        if matches!(decision.change, Change::Claim) {
            row.as_mut().ok_or_else(Error::storage)?.claimed_here = true;
        }
        let owner = store.require_runtime_owner()?;
        let writer = owner.session_writer.get().ok_or_else(unavailable)?;
        let durable = writer.durable.upgrade().ok_or_else(unavailable)?;
        let tx = db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(err)?;
        let tx = MovementTransaction::new(tx);
        durable.append_application(&tx, &fact).map_err(err)?;
        let mut rows = self.write()?;
        if rows.legs.get(&decision.id).map(|r| r.digest) != decision.previous {
            return Err(conflict());
        }
        if !owner.current() || until <= crate::now() {
            return Err(Error::forbidden());
        }
        let seq = tx.commit().map_err(err)?;
        let ready = rows.publish(
            decision,
            row,
            seq,
            Sha256::digest(&fact.body).into(),
            &writer.originals,
        )?;
        drop(rows);
        self.wake(ready);
        Ok(())
    }
}
