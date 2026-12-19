//! A dispatch and its original outcome, links and ordered observations are a
//! private decision. Subsequent progress cannot issue another dispatch.
mod index;
mod read;
pub(in crate::tasks) mod session;
use super::{
    rows::{self, StoredEffect},
    Execution,
};
use crate::{
    tasks::journal::{advance, Work},
    Actor, Store,
};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_TASK_EFFECT},
    Durable,
};
use connect_protocol::{
    tasks::{EffectState, TaskRecord, TaskState},
    Error, Operation, Outcome, Result,
};
pub(crate) use read::{operation, owned, register};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::{Arc, RwLock};
fn err<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Default)]
pub(crate) struct EffectIndex(RwLock<index::State>);
pub(crate) fn installed(c: &Connection) -> Option<Arc<EffectIndex>> {
    let owner = crate::authority_facts::active_owner(c)?;
    let index = owner.session_writer.get()?.effects.clone();
    crate::authority_facts::used_process_state();
    Some(index)
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    id: String,
    state: EffectState,
    error: Option<Error>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    tenant: i64,
    actor: i64,
    conversation: i64,
    identity: String,
    task: String,
    effect: String,
    intent: String,
    revision: i64,
    at: i64,
    anchor: i64,
    events: Vec<Step>,
    lifecycle: Vec<TaskRecord>,
    original: Option<StoredEffect>,
    jobs: Vec<String>,
    paired: Option<(i64, i64, [u8; 32])>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    decision: Decision,
    witness: [u8; 32],
}

impl Decision {
    fn sign(&self, writer: &Durable) -> Result<[u8; 32]> {
        let mut value = serde_json::to_value(("delegated-effect/v1", self)).map_err(err)?;
        value.sort_all_objects();
        Ok(writer.ids().close_witness(
            &writer.installation_id(),
            &serde_json::to_vec(&value).map_err(err)?,
        ))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let (subject_k, occurred_ms) = match self.paired {
            Some((subject, at, _)) if self.revision == 1 => (subject, at),
            Some(_) => return Err(Error::storage()),
            None => (
                session_address(self.tenant, self.conversation, &self.task),
                self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            ),
        };
        let name = if let Some(saved) = &self.original {
            serde_json::to_vec(&(
                "task-effect/v1",
                &self.task,
                &saved.effect.step_id,
                &saved.effect.request_id,
            ))
        } else {
            serde_json::to_vec(&(
                "task-observation/v1",
                &self.task,
                &self.effect,
                self.revision,
            ))
        }
        .map_err(err)?;
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.conversation),
            session_k: None,
            subject_kind: SUBJECT_TASK_EFFECT,
            subject_k,
            revision: Some(self.revision),
            occurred_ms,
            phase: Phase::Immediate {
                mutation_id: format!("task_effect_{}", hex::encode(Sha256::digest(name))),
                digest: Sha256::digest(self.intent.as_bytes()).into(),
            },
            body,
            deliveries: Vec::new(),
        })
    }
    fn validate(&self) -> Result<()> {
        use EffectState::*;
        if self.at <= 0
            || self.anchor < 0
            || self.revision < 1
            || self.task.is_empty()
            || self.identity.is_empty()
            || self.events.is_empty()
            || self.events.len() > 3
            || self.events.iter().any(|s| s.id.is_empty())
            || self.jobs.windows(2).any(|p| p[0] >= p[1])
            || self.jobs.iter().any(String::is_empty)
        {
            return Err(Error::storage());
        }
        if self.lifecycle.len() > 2
            || self.lifecycle.iter().any(|r| {
                r.id != self.task
                    || r.owner_id != self.identity
                    || r.revision == 0
                    || r.updated_at != self.at
                    || r.reason.is_some()
                    || !matches!(r.state, TaskState::Running | TaskState::Waiting)
            })
            || self.lifecycle.windows(2).any(|pair| {
                pair[0].state != TaskState::Running
                    || pair[1].state != TaskState::Waiting
                    || pair[0].revision.checked_add(1) != Some(pair[1].revision)
            })
        {
            return Err(Error::storage());
        }
        if self
            .events
            .iter()
            .enumerate()
            .any(|(i, e)| self.events[..i].iter().any(|prior| prior.id == e.id))
        {
            return Err(Error::storage());
        }
        if self.revision > 1 {
            return if self.lifecycle.is_empty()
                && self.original.is_none()
                && self.paired.is_none()
                && self.jobs.is_empty()
                && self.events.len() == 1
                && matches!(self.events[0].state, Uncertain | Failed | Succeeded)
                && (self.events[0].state == Failed) == self.events[0].error.is_some()
            {
                Ok(())
            } else {
                Err(Error::storage())
            };
        }
        let saved = self.original.as_ref().ok_or_else(Error::storage)?;
        rows::verify(saved)?;
        let v = &saved.effect;
        if (self.lifecycle.iter().any(|r| r.state == TaskState::Waiting)
            && (!saved.wait_for_reply || v.outcome.is_none()))
            || saved.intent != self.intent
            || v.id != self.effect
            || v.task_id != self.task
            || self.events.len() < 2
            || self.events[0].state != Prepared
            || self.events[0].error.is_some()
            || self.events[1].state != Dispatched
            || self.events[1].error != v.error
            || v.state != Dispatched
            || (v.error.is_some() == v.outcome.is_some())
            || (v.error.is_some()
                && self
                    .events
                    .last()
                    .is_none_or(|s| s.state != Failed || s.error != v.error))
            || (!self.jobs.is_empty()
                && !matches!(v.outcome.as_deref(), Some(Outcome::Accepted { .. })))
        {
            return Err(Error::storage());
        }
        if let Some(last) = self.events.get(2) {
            Dispatched.transition(last.state)?;
            if (last.state == Failed) != last.error.is_some() {
                return Err(Error::storage());
            }
        }
        match &saved.operation {
            Operation::ArtifactLinkAppend { .. } => return Err(Error::storage()),
            Operation::ArtifactAppend { data, .. }
                if !data
                    .strip_prefix("sha256:")
                    .is_some_and(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit())) =>
            {
                return Err(Error::storage())
            }
            _ => (),
        }
        Ok(())
    }
}
fn parent_matches(saved: &StoredEffect, kind: i64, name: &str, body: &[u8]) -> Result<bool> {
    let wire = saved
        .wire_request_id
        .as_deref()
        .ok_or_else(Error::storage)?;
    Ok(match &saved.operation {
        // A task replying to another task has a distinct send original.
        // The private reply body retains its exact issuing wire request.
        Operation::Send { .. } if kind == 21 && name.starts_with("task_reply_") => {
            let signed: serde_json::Value = serde_json::from_slice(body).map_err(err)?;
            saved.reply_to.is_some()
                && signed["change"]["reply"]["request"] == wire
                && matches!(saved.effect.outcome.as_deref(),Some(Outcome::Accepted{message_id,..})
                    if signed["change"]["message"].as_str()==Some(message_id.as_str()))
        }
        Operation::SipDial { .. }
        | Operation::SipEnd { .. }
        | Operation::CallStart { .. }
        | Operation::CallEnd { .. } => {
            kind == connect_durable::session_journal::SUBJECT_TELEPHONE && name == wire
        }
        operation if session::is_session(operation) => {
            let parent: session::Parent = serde_json::from_slice(body).map_err(err)?;
            kind == 7 && name == wire && parent.matches(saved)
        }
        Operation::AvailabilitySet { .. } => {
            kind == connect_durable::session_journal::SUBJECT_ROUTING && name == wire
        }
        Operation::Send { .. } => kind == 21 && name == wire,
        Operation::ArtifactAppend { .. } => kind == 24 && name == wire,
        Operation::ArtifactBegin { .. }
        | Operation::ArtifactDelete { .. }
        | Operation::ArtifactFinish { .. } => kind == 23 && name == wire,
        _ => false,
    })
}
pub(crate) fn nested(entry: &Entry) -> Result<bool> {
    let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    Ok(env.decision.paired.is_some())
}
fn decode(entry: &Entry) -> Result<Envelope> {
    let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    env.decision.validate()?;
    if env.decision.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(env)
}
impl Store {
    /// The Session catalog uses this while scanning the next immutable
    /// sequence. The Store fold checks the witness and the exact parent body.
    pub fn is_task_session_receipt(entry: &Entry) -> bool {
        entry.fact.subject_kind == SUBJECT_TASK_EFFECT
            && decode(entry).is_ok_and(|e| {
                e.decision.paired.is_some()
                    && e.decision
                        .original
                        .as_ref()
                        .is_some_and(|v| session::is_session(&v.operation))
            })
    }

    pub fn check_task_effect_entry(entry: &Entry) -> Result<()> {
        decode(entry).map(|_| ())
    }
}
impl EffectIndex {
    pub(crate) fn fold(
        &self,
        c: &Connection,
        writer: &Durable,
        entry: Entry,
        work: &Work,
    ) -> Result<()> {
        let env = decode(&entry)?;
        if env.witness != env.decision.sign(writer)? {
            return Err(Error::storage());
        }
        if env.decision.paired.is_none()
            && env
                .decision
                .original
                .as_ref()
                .is_some_and(|v| session::is_session(&v.operation) && v.effect.outcome.is_some())
        {
            return Err(Error::storage());
        }
        if let Some((key, at, hash)) = env.decision.paired {
            let original = env.decision.original.as_ref().ok_or_else(Error::storage)?;
            let (kind,name,body):(i64,String,Vec<u8>)=c.prepare_cached("SELECT subject_kind,
                COALESCE(mutation_id,(SELECT mutation_id FROM durable_journal_facts WHERE seq=f.original_seq)),body FROM durable_journal_facts f
                WHERE seq=?1 AND tenant_k=?2 AND actor_k=?3 AND conversation_k=?4
                AND subject_k=?5 AND occurred_ms=?6 AND format_version=1 AND terminal=1
                AND ((session_k IS NULL AND original_seq=seq AND kind=1 AND subject_kind<>7)
                  OR (session_k=subject_k AND subject_kind=7 AND ((original_seq=seq AND kind=1) OR kind=5)))").map_err(err)?
                .query_row(params![entry.seq.checked_sub(1).ok_or_else(Error::storage)?,env.decision.tenant,env.decision.actor,
                    env.decision.conversation,key,at],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(err)?;
            if !parent_matches(original, kind, &name, &body)?
                || Sha256::digest(&body).as_slice() != hash
            {
                return Err(Error::storage());
            }
        }
        let mut state = self.0.write().map_err(err)?;
        state.check(&env.decision)?;
        // Startup has exclusive custody of both projections.
        for record in &env.decision.lifecycle {
            advance(work, record)?;
        }
        state.install(env.decision);
        Ok(())
    }
}

pub(crate) struct PendingEffect {
    index: Arc<EffectIndex>,
    work: Arc<Work>,
    decision: Decision,
    pub(crate) deadline: i64,
}
impl PendingEffect {
    pub(crate) fn charge(&self) -> usize {
        self.decision.events.len() + self.decision.lifecycle.len()
    }
    pub(crate) fn fact(&mut self, writer: &Durable, first: Option<&Fact>) -> Result<Fact> {
        if let Some(p) = first {
            let saved = self.decision.original.as_ref().ok_or_else(Error::storage)?;
            let mutation_id = match &p.phase {
                Phase::Immediate { mutation_id, .. } => mutation_id.as_str(),
                Phase::Settlement { terminal: true, .. }
                    if p.subject_kind == 7
                        && matches!(saved.operation, Operation::SessionEnd { .. }) =>
                {
                    saved
                        .wire_request_id
                        .as_deref()
                        .ok_or_else(Error::storage)?
                }
                _ => return Err(Error::storage()),
            };
            if !parent_matches(saved, p.subject_kind, mutation_id, &p.body)? {
                return Err(Error::storage());
            }
        }
        self.decision.paired =
            first.map(|p| (p.subject_k, p.occurred_ms, Sha256::digest(&p.body).into()));
        self.decision.validate()?;
        let witness = self.decision.sign(writer)?;
        #[derive(Serialize)]
        struct Signed<'a> {
            decision: &'a Decision,
            witness: [u8; 32],
        }
        let body = serde_json::to_vec(&Signed {
            decision: &self.decision,
            witness,
        })
        .map_err(err)?;
        self.decision.fact(body)
    }
    /// Publish under the same barrier as COMMIT. A provider cannot observe
    /// a newly committed job without its corresponding grant.
    pub(crate) fn commit(self, commit: impl FnOnce() -> Result<i64>) -> Result<i64> {
        let mut state = self.index.0.write().map_err(err)?;
        state.check(&self.decision)?;
        let seq = commit()?;
        let lifecycle = self.decision.lifecycle.clone();
        state.install(self.decision);
        drop(state);
        for record in &lifecycle {
            advance(&self.work, record)?;
        }
        Ok(seq)
    }
}
pub(super) fn stage(
    execution: Execution<'_>,
    saved: &StoredEffect,
    first: bool,
    lifecycle: Vec<TaskRecord>,
) -> Result<()> {
    stage_at(
        execution.c,
        execution.actor,
        execution.task,
        execution.timestamp,
        execution.store,
        saved,
        first,
        lifecycle,
    )
}
#[allow(clippy::too_many_arguments)]
pub(super) fn stage_at(
    c: &Connection,
    actor: &Actor,
    task: &TaskRecord,
    at: i64,
    store: &Store,
    saved: &StoredEffect,
    first: bool,
    lifecycle: Vec<TaskRecord>,
) -> Result<()> {
    let Some(index) = installed(c) else {
        return Ok(());
    };
    let (tenant, principal, conversation) =
        crate::tasks::journal::address(c, &actor.identity_id, &task.conversation_id)?;
    let anchor = index.anchor()?;
    let revision = if first {
        1
    } else {
        index.next(&saved.effect.id)?
    };
    let event = |state, error| Step {
        id: uuid::Uuid::new_v4().to_string(),
        state,
        error,
    };
    let mut events = Vec::new();
    let mut jobs = Vec::new();
    let original = if first {
        let mut original = saved.clone();
        original.effect.state = EffectState::Dispatched;
        original.effect.error = saved
            .result
            .as_ref()
            .ok_or_else(Error::storage)?
            .as_ref()
            .err()
            .cloned();
        events.push(event(EffectState::Prepared, None));
        events.push(event(
            EffectState::Dispatched,
            original.effect.error.clone(),
        ));
        jobs = std::mem::take(&mut original.job_ids);
        Some(original)
    } else {
        None
    };
    if saved.effect.state != EffectState::Dispatched {
        events.push(event(saved.effect.state, saved.effect.error.clone()));
    }
    let decision = Decision {
        tenant,
        actor: principal,
        identity: actor.identity_id.clone(),
        conversation,
        at,
        revision,
        task: task.id.clone(),
        effect: saved.effect.id.clone(),
        intent: saved.intent.clone(),
        anchor,
        events,
        original,
        jobs,
        lifecycle,
        paired: None,
    };
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
    let work = owner
        .session_writer
        .get()
        .ok_or_else(Error::storage)?
        .work
        .clone();
    let mut slot = store.uploads.effect.lock().map_err(err)?;
    if slot.is_some() {
        return Err(Error::storage());
    }
    *slot = Some(PendingEffect {
        index,
        work,
        decision,
        deadline: actor.expires_at,
    });
    Ok(())
}
