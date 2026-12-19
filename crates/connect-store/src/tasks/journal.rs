//! Private task originals are separate from core command names and provider
//! attempts. The same receipt on restart never reauthorizes a delegated step.
use super::storage;
use crate::{Actor, Store};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_WORK},
    Durable,
};
use connect_protocol::{
    tasks::{TaskEvent, TaskEventData, TaskOutcome, TaskRecord, TaskState, TaskStepClaim},
    Error, Result,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

type Key = (String, String);
#[derive(Default)]
pub(crate) struct Work(RwLock<State>);
#[derive(Default)]
struct State {
    originals: HashMap<Key, Arc<Decision>>,
    tasks: HashMap<String, (TaskRecord, String, u64)>,
    initiating: std::collections::HashSet<String>,
    active: std::collections::BTreeSet<(i64, String)>,
    claims: HashMap<Key, TaskStepClaim>,
    leases: std::collections::BTreeSet<(i64, String, String)>,
    by_task: HashMap<String, std::collections::HashSet<String>>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Notice {
    id: String,
    anchor: i64,
    at: i64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    tenant: i64,
    principal: i64,
    conversation: i64,
    owner: String,
    task: String,
    id: String,
    digest: String,
    at: i64,
    outcome: TaskOutcome,
    notice: Option<Notice>,
    birth: Option<(String, u64)>,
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
fn conflict() -> Error {
    Error::new(
        "request-conflict",
        "Logical task request already has different inputs",
    )
}
#[cfg(test)]
pub(crate) fn expire_for_test(c: &Connection, id: &str, at: i64) {
    installed(c)
        .unwrap()
        .0
        .write()
        .unwrap()
        .tasks
        .get_mut(id)
        .unwrap()
        .0
        .expires_at = at;
}
pub(crate) fn installed(c: &Connection) -> Option<Arc<Work>> {
    let owner = crate::authority_facts::active_owner(c)?;
    Some(owner.session_writer.get()?.work.clone())
}
impl Decision {
    fn deadline(&self, actor_expires: i64, task_expires: i64) -> Result<i64> {
        let active = actor_expires.min(task_expires);
        match &self.outcome {
            TaskOutcome::Claim(Some(claim)) => {
                let admitted = self.notice.as_ref().ok_or_else(Error::storage)?.at;
                // A release shortens the old lease to the admission time. A
                // delayed new claim must never be mistaken for a release.
                if claim.expires_at <= admitted {
                    Ok(actor_expires)
                } else {
                    Ok(active.min(claim.expires_at))
                }
            }
            TaskOutcome::Record(record)
                if matches!(record.state, TaskState::Expired | TaskState::Cancelled) =>
            {
                Ok(actor_expires)
            }
            _ => Ok(active),
        }
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        if self
            .notice
            .as_ref()
            .is_none_or(|n| n.anchor < 0 || n.at <= 0 || n.id.is_empty())
        {
            return Err(Error::storage());
        }
        let rev = match &self.outcome {
            TaskOutcome::Record(record) if record.id == self.task => i64::try_from(record.revision)
                .map_err(err)?
                .checked_add(1)
                .ok_or_else(Error::storage)?,
            TaskOutcome::Claim(_) | TaskOutcome::ReplyAccepted { .. } => 1,
            _ => return Err(Error::storage()),
        };
        let name = Sha256::digest(
            serde_json::to_vec(&("task-request/v1", &self.owner, &self.id)).map_err(err)?,
        );
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.principal,
            conversation_k: Some(self.conversation),
            session_k: None,
            subject_kind: SUBJECT_WORK,
            subject_k: session_address(self.tenant, self.conversation, &self.task),
            revision: Some(rev),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!("task_{}", hex::encode(name)),
                digest: Sha256::digest(self.digest.as_bytes()).into(),
            },
            body,
            deliveries: Vec::new(),
        })
    }
    fn sign(&self, writer: &Durable) -> Result<[u8; 32]> {
        let mut value = serde_json::to_value(("task-receipt/v1", self)).map_err(err)?;
        value.sort_all_objects();
        Ok(writer.ids().close_witness(
            &writer.installation_id(),
            &serde_json::to_vec(&value).map_err(err)?,
        ))
    }
}
impl Work {
    /// Seed the lease owner before ordered journal replay. A prior revision
    /// remains an exact CAS predecessor after release, expiry and restart.
    pub(crate) fn activate(c: &Connection) -> Result<Self> {
        let mut state = State::default();
        let mut query = c
            .prepare(
                "SELECT c.task_id,c.step_id,c.worker_id,c.revision,c.expires_at,
                t.expires_at,t.state IN ('ready','running','waiting')
            FROM task_claims c LEFT JOIN tasks t ON t.id=c.task_id",
            )
            .map_err(err)?;
        let mut rows = query.query([]).map_err(err)?;
        while let Some(row) = rows.next().map_err(err)? {
            let claim = TaskStepClaim {
                task_id: row.get(0).map_err(err)?,
                step_id: row.get(1).map_err(err)?,
                worker_id: row.get(2).map_err(err)?,
                revision: row.get(3).map_err(err)?,
                expires_at: row.get(4).map_err(err)?,
            };
            let expires: i64 = row.get(5).map_err(err)?;
            let active: bool = row.get(6).map_err(err)?;
            if claim.expires_at > expires {
                return Err(Error::storage());
            }
            let key = (claim.task_id.clone(), claim.step_id.clone());
            if active {
                state
                    .by_task
                    .entry(key.0.clone())
                    .or_default()
                    .insert(key.1.clone());
                state
                    .leases
                    .insert((claim.expires_at, key.0.clone(), key.1.clone()));
            }
            if state.claims.insert(key, claim).is_some() {
                return Err(Error::storage());
            }
        }
        Ok(Self(RwLock::new(state)))
    }
    fn install(&self, v: Decision, effects: &super::EffectIndex) -> Result<()> {
        let key = (v.owner.clone(), v.id.clone());
        let mut state = self.0.write().map_err(err)?;
        if state.originals.contains_key(&key) {
            return Err(conflict());
        }
        if let Some(n) = &v.notice {
            let data = match &v.outcome {
                TaskOutcome::Record(r) => {
                    if let Some((credential, epoch)) = &v.birth {
                        if state.tasks.contains_key(&r.id)
                            || r.revision != 0
                            || r.owner_id != v.owner
                            || r.state != TaskState::Ready
                            || *epoch == 0
                            || credential.is_empty()
                        {
                            return Err(Error::storage());
                        }
                        if let Some(id) = &r.initiating_event_id {
                            state.initiating.insert(id.clone());
                        }
                        state.active.insert((r.expires_at, r.id.clone()));
                        state.tasks.insert(
                            r.id.clone(),
                            (r.as_ref().clone(), credential.clone(), *epoch),
                        );
                    } else if state.tasks.contains_key(&r.id) {
                        state.advance(r)?;
                    }

                    if r.state.is_terminal() {
                        if let Some(steps) = state.by_task.remove(&r.id) {
                            for step in steps {
                                let key = (r.id.clone(), step);
                                if let Some(expiry) =
                                    state.claims.get(&key).map(|claim| claim.expires_at)
                                {
                                    state.leases.remove(&(expiry, key.0, key.1));
                                }
                            }
                        }
                    }
                    TaskEventData::State {
                        state: r.state,
                        revision: r.revision,
                        reason: r.reason.clone(),
                    }
                }
                TaskOutcome::Claim(Some(claim)) if claim.task_id == v.task => {
                    let key = (v.task.clone(), claim.step_id.clone());
                    if let Some(old) = state.claims.get(&key) {
                        if old.revision.checked_add(1) != Some(claim.revision) {
                            return Err(conflict());
                        }
                        let old = (old.expires_at, key.0.clone(), key.1.clone());
                        state.leases.remove(&old);
                    } else if claim.revision != 0 {
                        return Err(conflict());
                    }
                    state.claims.insert(key.clone(), claim.clone());
                    state
                        .by_task
                        .entry(key.0.clone())
                        .or_default()
                        .insert(key.1.clone());
                    state.leases.insert((claim.expires_at, key.0, key.1));
                    TaskEventData::Claim(claim.clone())
                }
                _ => return Err(Error::storage()),
            };
            effects.add_task_event(
                n.anchor,
                TaskEvent {
                    sequence: 0,
                    id: n.id.clone(),
                    task_id: v.task.clone(),
                    actor_id: v.owner.clone(),
                    created_at: n.at,
                    data,
                },
            )?;
        } else if matches!(v.outcome, TaskOutcome::Claim(_)) {
            return Err(Error::storage());
        }
        state.originals.insert(key, Arc::new(v));
        Ok(())
    }
    pub(crate) fn fold(
        &self,
        writer: &Durable,
        entry: Entry,
        effects: &super::EffectIndex,
    ) -> Result<()> {
        let v = decode(&entry)?;
        if v.decision.sign(writer)? != v.witness {
            return Err(Error::storage());
        }
        self.install(v.decision, effects)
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
    pub fn check_work_entry(entry: &Entry) -> Result<()> {
        decode(entry).map(|_| ())
    }
}
pub(super) fn prior(
    c: &Connection,
    actor: &Actor,
    id: &str,
    digest: Option<&str>,
) -> Result<Option<(String, TaskOutcome)>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let state = index.0.read().map_err(err)?;
    let Some(value) = state
        .originals
        .get(&(actor.identity_id.clone(), id.to_owned()))
    else {
        return Ok(None);
    };
    if digest.is_some_and(|d| d != value.digest) {
        return Err(conflict());
    }
    Ok(Some((value.task.clone(), value.outcome.clone())))
}
/// Resolve the current principal and room from the mounted directories.
pub(crate) fn address(
    c: &Connection,
    identity: &str,
    cid: &str,
) -> Result<(i64, i64, i64)> {
    let room = crate::membership::journal::room(c, cid)?;
    let (tenant, principal) = crate::identity::directory::keys(c, identity, &room.tenant)?;
    Ok((tenant, principal, room.key))
}

pub(super) fn stage(
    c: &Connection,
    actor: &Actor,
    id: &str,
    digest: &str,
    task: &str,
    outcome: &TaskOutcome,
    store: &Store,
    occurred: Option<i64>,
) -> Result<bool> {
    let Some(index) = installed(c) else {
        return Ok(false);
    };
    let record = match outcome {
        TaskOutcome::Record(r) => r.as_ref().clone(),
        TaskOutcome::Claim(_) | TaskOutcome::ReplyAccepted { .. } => storage::load(c, task)?.record,
        _ => return Err(Error::storage()),
    };
    let (tenant, principal, conversation) =
        address(c, &actor.identity_id, &record.conversation_id)?;
    let writer = crate::transitions::native_streams::witness::writer(store)?;
    let effects = super::effect_journal::installed(c).ok_or_else(Error::storage)?;
    let notice = if let Some(at) = occurred {
        let anchor = effects.anchor()?;
        Some(Notice {
            id: uuid::Uuid::new_v4().to_string(),
            at,
            anchor,
        })
    } else {
        None
    };
    let birth = if matches!(outcome,TaskOutcome::Record(r) if r.revision==0) {
        let m = crate::audience::member(c, &actor.identity_id, &record.conversation_id, true)?;
        Some((actor.credential_id.clone(), m.membership_epoch))
    } else {
        None
    };
    let decision = Decision {
        tenant,
        principal,
        conversation,
        notice,
        birth,
        owner: actor.identity_id.clone(),
        task: task.into(),
        id: id.into(),
        digest: digest.into(),
        at: crate::now(),
        outcome: outcome.clone(),
    };
    let deadline = decision.deadline(actor.expires_at, record.expires_at)?;
    let envelope = Envelope {
        witness: decision.sign(&writer)?,
        decision,
    };
    let fact = envelope
        .decision
        .fact(serde_json::to_vec(&envelope).map_err(err)?)?;
    store.stage_application(fact, deadline, move |_| {
        index.install(envelope.decision, &effects)
    })?;
    Ok(true)
}
impl Work {
    pub(super) fn claim(&self, task: &str, step: &str) -> Result<Option<TaskStepClaim>> {
        let state = self.0.read().map_err(err)?;
        Ok(state.claims.get(&(task.into(), step.into())).cloned())
    }
    pub(super) fn running(&self, at: i64) -> Result<u32> {
        let state = self.0.read().map_err(err)?;
        let Some(after) = at.checked_add(1) else {
            return Ok(0);
        };
        let first = (after, String::new(), String::new());
        let count = state
            .leases
            .range(first..)
            .take(connect_protocol::tasks::MAX_RUNNING_TASKS as usize)
            .count();
        Ok(count as u32)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn historical_inbox() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE task_events(sequence INTEGER PRIMARY KEY, id TEXT,
             task_id TEXT, actor_id TEXT, created_at INTEGER, data_json TEXT)",
        ).unwrap();
        let state = storage::json(&TaskEventData::State {
            state: TaskState::Ready,
            revision: 0,
            reason: None,
        }).unwrap();
        c.execute(
            "INSERT INTO task_events VALUES(3,'first','t','owner',1,?1),
             (4,'next','t','owner',2,?1),(7,'other','other','actor',3,?1)",
            [state],
        ).unwrap();
        c
    }

    fn claim_at(n: u64) -> Decision {
        Decision {
            tenant: 1,
            principal: 1,
            conversation: 2,
            owner: "owner".into(),
            task: "t".into(),
            birth: None,
            id: format!("request-{n}"),
            digest: "a".repeat(64),
            at: 10 + n as i64,
            notice: Some(Notice {
                id: format!("ev-{n}"),
                anchor: 3,
                at: 10 + n as i64,
            }),
            outcome: TaskOutcome::Claim(Some(TaskStepClaim {
                task_id: "t".into(),
                step_id: "s".into(),
                worker_id: "w".into(),
                revision: n,
                expires_at: 42 + n as i64,
            })),
        }
    }
    #[test]
    fn claim_cutoff_uses_admission_time_even_if_the_writer_was_delayed() {
        let mut value = claim_at(0);
        value.at = 55;
        assert_eq!(value.deadline(100, 60).unwrap(), 42);
        assert_eq!(value.deadline(100, 39).unwrap(), 39);
        assert_eq!(value.deadline(37, 60).unwrap(), 37);
        let TaskOutcome::Claim(Some(row)) = &mut value.outcome else {
            panic!("claim")
        };
        row.expires_at = 10;
        assert_eq!(value.deadline(100, 60).unwrap(), 100);
    }
    #[test]
    fn unseeded_claim_revision_is_rejected_before_publishing() {
        let index = Work::default();
        let inbox = crate::tasks::EffectIndex::default();
        assert!(index.install(claim_at(1), &inbox).is_err());
        assert_eq!(index.running(10).unwrap(), 0);
        assert!(index.claim("t", "s").unwrap().is_none());
    }
    #[test]
    fn repeated_or_skipped_claim_cannot_add_a_lease_or_shift_the_inbox() {
        let index = Work::default();
        let inbox = crate::tasks::EffectIndex::default();
        index.install(claim_at(0), &inbox).unwrap();
        assert!(index.install(claim_at(0), &inbox).is_err());
        assert!(index.install(claim_at(2), &inbox).is_err());
        index.install(claim_at(1), &inbox).unwrap();
        let state = index.0.read().unwrap();
        assert_eq!(
            state
                .leases
                .iter()
                .map(|(at, _, _)| *at)
                .collect::<Vec<_>>(),
            vec![43]
        );
        drop(state);
        let c = historical_inbox();
        inbox.bootstrap_events(&c).unwrap();
        c.execute_batch("DROP TABLE task_events").unwrap();
        assert_eq!(inbox.anchor().unwrap(), 7);
        let (high, events) = inbox.page("t", 3, 2).unwrap();
        assert_eq!(high, 9);
        assert_eq!(
            events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            vec![4, 5]
        );
        let (_, tail) = inbox.page("t", 5, 10).unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].sequence, 6);
        assert_eq!(tail[0].id, "next");
        assert_eq!(inbox.page("other", 6, 1).unwrap().1[0].sequence, 9);
        let mut later = claim_at(2);
        later.notice.as_mut().unwrap().anchor = inbox.anchor().unwrap();
        index.install(later, &inbox).unwrap();
        assert_eq!(inbox.page("t", 6, 1).unwrap().1[0].sequence, 10);
    }
    #[test]
    fn task_mismatch_cannot_claim_another_step() {
        let mut d = claim_at(0);
        d.task = "other".into();
        let index = Work::default();
        let inbox = crate::tasks::EffectIndex::default();
        assert!(index.install(d, &inbox).is_err());
        assert!(index.0.read().unwrap().claims.is_empty());
        let c = historical_inbox();
        c.execute_batch("DELETE FROM task_events").unwrap();
        inbox.bootstrap_events(&c).unwrap();
        assert!(inbox.page("t", 0, 5).unwrap().1.is_empty());
    }
}
impl State {
    fn advance(&mut self, next: &TaskRecord) -> Result<()> {
        let (old, _, _) = self.tasks.get_mut(&next.id).ok_or_else(Error::storage)?;
        if old.revision.checked_add(1) != Some(next.revision)
            || old.state.is_terminal()
            || old.owner_id != next.owner_id
            || old.created_at != next.created_at
            || old.expires_at != next.expires_at
            || old.scope != next.scope
            || old.conversation_id != next.conversation_id
            || old.initiating_event_id != next.initiating_event_id
        {
            return Err(Error::storage());
        }
        if old.state != next.state {
            old.state.transition(next.state)?;
        }
        if next.state.is_terminal() {
            self.active.remove(&(old.expires_at, next.id.clone()));
        }
        *old = next.clone();
        Ok(())
    }
}
pub(crate) fn advance(work: &Work, next: &TaskRecord) -> Result<()> {
    let mut state = work.0.write().map_err(err)?;
    state.advance(next)
}
pub(crate) fn managed(c: &Connection, id: &str) -> Result<bool> {
    let Some(index) = installed(c) else {
        return Ok(false);
    };
    let state = index.0.read().map_err(err)?;
    Ok(state.tasks.contains_key(id))
}
pub(crate) fn task(c: &Connection, id: &str) -> Result<Option<(TaskRecord, String, u64)>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    let state = index.0.read().map_err(err)?;
    Ok(state.tasks.get(id).cloned())
}
pub(crate) fn protects(c: &Connection, event: &str) -> Result<bool> {
    let Some(index) = installed(c) else {
        return Ok(false);
    };
    if index.0.read().map_err(err)?.initiating.contains(event) {
        return Ok(true);
    }
    crate::messages::journal::protects_reply(c, event)
}
pub(super) fn counts(c: &Connection, at: i64) -> Result<(u32, u32)> {
    let Some(index) = installed(c) else {
        return Ok((0, 0));
    };
    let state = index.0.read().map_err(err)?;
    let active = state
        .active
        .range((at.saturating_add(1), String::new())..)
        .take(connect_protocol::tasks::MAX_ACTIVE_TASKS as usize)
        .count();
    Ok((state.tasks.len().try_into().map_err(err)?, active as u32))
}
pub(super) fn outstanding(c: &Connection) -> Result<u64> {
    let Some(index) = installed(c) else {
        return Ok(0);
    };
    let state = index.0.read().map_err(err)?;
    Ok(state.active.len() as u64)
}
impl Work {
    /// Add this index's live-task charge to a budget count restored on a
    /// connection where it is not installed (the ordered durable writer).
    /// The same one slot per live task that [`outstanding`] adds when it is.
    pub(crate) fn adjust_usage(&self, usage: u64) -> Result<u64> {
        let live = self.0.read().map_err(err)?.active.len() as u64;
        usage.checked_add(live).ok_or_else(Error::storage)
    }
}
pub(crate) fn origin_count(c: &Connection) -> Result<u64> {
    let Some(index) = installed(c) else {
        return Ok(0);
    };
    let initiating = index.0.read().map_err(err)?.initiating.len() as u64;
    Ok(initiating.saturating_add(crate::messages::journal::protected_replies(c)?))
}
pub(super) fn epoch(c: &Connection, id: &str) -> Result<Option<u64>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    let state = index.0.read().map_err(err)?;
    Ok(state.tasks.get(id).map(|(_, _, epoch)| *epoch))
}
