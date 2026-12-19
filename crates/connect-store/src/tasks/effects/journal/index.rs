use super::*;
use connect_protocol::tasks::{TaskEvent, TaskEventData};
use std::collections::{BTreeMap, HashMap, HashSet};

type Key = (String, String, String);
pub(super) struct Current {
    pub(super) saved: StoredEffect,
    pub(super) jobs: Vec<String>,
    tenant: i64,
    actor: i64,
    conversation: i64,
    identity: String,
    pub(super) revision: i64,
}
#[derive(Default)]
pub(super) struct State {
    pub(super) by_id: HashMap<String, Current>,
    pub(super) requests: HashMap<Key, String>,
    pub(super) dispatched: HashSet<(String, String)>,
    pub(super) by_resource: HashMap<(String, String), Vec<String>>,
    pub(super) by_wire: HashMap<String, String>,
    pub(super) inbox: HashMap<String, BTreeMap<i64, TaskEvent>>,
    // Fixed at activation after merging the historical inbox with replay.
    pub(super) ordinary_high: Option<i64>,
    pub(super) anchors: Vec<i64>,
}
fn key(s: &StoredEffect) -> Key {
    (
        s.effect.task_id.clone(),
        s.effect.step_id.clone(),
        s.effect.request_id.clone(),
    )
}
pub(super) fn resource(s: &StoredEffect) -> Option<(&'static str, &str)> {
    Some(match s.effect.outcome.as_deref()? {
        Outcome::Accepted { message_id, .. } => ("message", message_id.as_str()),
        Outcome::Session(v) => ("session", v.id.as_str()),
        Outcome::Call(v) => (
            if matches!(s.operation, Operation::CallEnd { .. }) {
                "call_end"
            } else {
                "call"
            },
            v.id.as_str(),
        ),
        Outcome::SipLeg(v) => (
            if matches!(s.operation, Operation::SipEnd { .. }) {
                "sip_end"
            } else {
                "sip_leg"
            },
            v.id.as_str(),
        ),
        _ => return None,
    })
}
impl State {
    pub(super) fn check(&self, d: &Decision) -> Result<()> {
        if self.anchors.last().is_some_and(|a| *a > d.anchor)
            || d.anchor
                .checked_add((self.anchors.len() + d.events.len() + d.lifecycle.len()) as i64)
                .is_none()
        {
            return Err(Error::storage());
        }
        if let Some(saved) = &d.original {
            let wire = saved.wire_request_id.as_ref().ok_or_else(Error::storage)?;
            if self.by_id.contains_key(&d.effect)
                || self.requests.contains_key(&key(saved))
                || self.by_wire.contains_key(wire)
                || resource(saved).is_some_and(|(k, id)| {
                    matches!(k, "message" | "call" | "sip_leg")
                        && self.by_resource.contains_key(&(k.into(), id.into()))
                })
                || d.jobs.iter().any(|id| {
                    self.by_resource
                        .contains_key(&("provider_job".into(), id.clone()))
                })
            {
                return Err(Error::storage());
            }
        } else {
            let old = self.by_id.get(&d.effect).ok_or_else(Error::storage)?;
            if old.revision.checked_add(1) != Some(d.revision)
                || old.saved.intent != d.intent
                || old.saved.effect.task_id != d.task
                || old.tenant != d.tenant
                || old.actor != d.actor
                || old.conversation != d.conversation
                || old.identity != d.identity
            {
                return Err(Error::storage());
            }
            old.saved.effect.state.transition(d.events[0].state)?;
        }
        Ok(())
    }
    pub(super) fn install(&mut self, d: Decision) {
        if let Some(mut saved) = d.original {
            saved.result = Some(match saved.effect.outcome.as_deref() {
                Some(outcome) => Ok(outcome.clone()),
                None => Err(saved.effect.error.clone().expect("validated rejection")),
            });
            let wire = saved
                .wire_request_id
                .as_ref()
                .expect("verified wire name")
                .clone();
            self.by_wire.insert(wire, d.effect.clone());
            self.dispatched
                .insert((d.task.clone(), saved.effect.step_id.clone()));
            self.requests.insert(key(&saved), d.effect.clone());
            if let Some((kind, id)) = resource(&saved) {
                self.by_resource
                    .entry((kind.to_owned(), id.to_owned()))
                    .or_default()
                    .push(d.effect.clone());
            }
            for job in &d.jobs {
                self.by_resource
                    .entry(("provider_job".into(), job.clone()))
                    .or_default()
                    .push(d.effect.clone());
            }
            self.by_id.insert(
                d.effect.clone(),
                Current {
                    saved,
                    jobs: d.jobs,
                    revision: d.revision,
                    tenant: d.tenant,
                    actor: d.actor,
                    conversation: d.conversation,
                    identity: d.identity.clone(),
                },
            );
        }
        let current = self.by_id.get_mut(&d.effect).expect("checked predecessor");
        current.revision = d.revision;
        let inbox = self.inbox.entry(d.task.clone()).or_default();
        if let Some(r) = d
            .lifecycle
            .first()
            .filter(|r| r.state == TaskState::Running)
        {
            lifecycle(&mut self.anchors, inbox, d.anchor, &d.effect, r);
        }
        for step in d.events {
            current.saved.effect.state = step.state;
            current.saved.effect.error = step.error;
            let effect = &current.saved.effect;
            let projection = connect_protocol::tasks::TaskEffect {
                id: effect.id.clone(),
                step_id: effect.step_id.clone(),
                request_id: effect.request_id.clone(),
                task_id: d.task.clone(),
                state: step.state,
                error: effect.error.clone(),
                outcome: None,
            };
            self.anchors.push(d.anchor);
            let rank = d.anchor + self.anchors.len() as i64;
            inbox.insert(
                rank,
                TaskEvent {
                    id: step.id,
                    sequence: rank as u64,
                    actor_id: d.identity.clone(),
                    task_id: d.task.clone(),
                    created_at: d.at,
                    data: TaskEventData::Effect(projection),
                },
            );
        }
        if let Some(r) = d.lifecycle.last().filter(|r| r.state == TaskState::Waiting) {
            lifecycle(&mut self.anchors, inbox, d.anchor, &d.effect, r);
        }
    }
}
fn lifecycle(
    anchors: &mut Vec<i64>,
    inbox: &mut BTreeMap<i64, TaskEvent>,
    anchor: i64,
    effect: &str,
    record: &TaskRecord,
) {
    anchors.push(anchor);
    let rank = anchor + anchors.len() as i64;
    let id = format!(
        "evt_{}",
        hex::encode(Sha256::digest(format!(
            "task-state/v1/{effect}/{}",
            record.revision
        )))
    );
    inbox.insert(
        rank,
        TaskEvent {
            id,
            task_id: record.id.clone(),
            actor_id: record.owner_id.clone(),
            sequence: rank as u64,
            created_at: record.updated_at,
            data: TaskEventData::State {
                state: record.state,
                revision: record.revision,
                reason: record.reason.clone(),
            },
        },
    );
}
impl EffectIndex {
    // Lifecycle decisions, leases and effects have one private task cursor.
    pub(crate) fn add_task_event(&self, anchor: i64, mut event: TaskEvent) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        if anchor < 0 || state.anchors.last().is_some_and(|old| *old > anchor) {
            return Err(Error::storage());
        }
        let seq = anchor
            .checked_add(state.anchors.len() as i64 + 1)
            .ok_or_else(Error::storage)?;
        state.anchors.push(anchor);
        event.sequence = seq as u64;
        state
            .inbox
            .entry(event.task_id.clone())
            .or_default()
            .insert(seq, event);
        Ok(())
    }
}
