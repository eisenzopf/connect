//! Immutable recipient event names are known before the append. A question
//! authorizes only the original recipient epoch, never a history-share reader.
use super::*;
use connect_protocol::tasks::{
    TaskEvent, TaskEventData, TaskOutcome, TaskRecord, TaskReply, TaskState,
};

pub(crate) fn event_name(
    cid: &str,
    message: &str,
    participant: &str,
    epoch: u64,
) -> Result<String> {
    let name = serde_json::to_vec(&("message-recipient/v1", cid, message, participant, epoch))
        .map_err(storage)?;
    Ok(format!("evt_{}", hex::encode(Sha256::digest(name))))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reply {
    tenant: i64,
    principal: i64,
    conversation: i64,
    owner: String,
    actor: String,
    task: String,
    request: String,
    digest: String,
    at: i64,
    message: Option<String>,
    reply: TaskReply,
    record: Option<TaskRecord>,
    anchor: i64,
    managed: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    reply: Reply,
    witness: [u8; 32],
}

#[derive(Default)]
pub(super) struct Replies {
    addressed: HashMap<String, (String, Address)>,
    originals: HashMap<(String, String), Arc<Reply>>,
    latest: HashMap<String, Arc<Reply>>,
    records: HashMap<String, Arc<Reply>>,
    pending: HashMap<String, u32>,
    ordinary_sources: std::collections::HashSet<String>,
    answered: std::collections::HashSet<(String, String)>,
}

impl Reply {
    pub(crate) fn create(
        c: &Connection,
        actor: &Actor,
        request: &str,
        digest: &str,
        record: &TaskRecord,
        message: Option<String>,
        reply: TaskReply,
        at: i64,
    ) -> Result<Self> {
        let (tenant,principal,conversation,anchor)=c.query_row(
            "SELECT i.durable_tenant_k,i.durable_principal_k,v.conversation_k,(SELECT COALESCE(MAX(sequence),0) FROM task_events)
             FROM identities i JOIN conversations v ON v.tenant_id=i.tenant_id WHERE i.id=?1 AND v.id=?2 AND i.revoked=0",
             params![actor.identity_id,record.conversation_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(storage)?;
        let updated = if reply.task_id.is_some() {
            let mut next = record.clone();
            if next.state == TaskState::Waiting {
                next = crate::tasks::advance_reply(next, TaskState::Ready, None, at)?;
            } else {
                next.revision = next.revision.checked_add(1).ok_or_else(Error::storage)?;
                next.updated_at = at;
            }
            Some(next)
        } else {
            None
        };
        Ok(Self {
            tenant,
            principal,
            conversation,
            owner: record.owner_id.clone(),
            actor: actor.identity_id.clone(),
            task: record.id.clone(),
            request: request.into(),
            digest: digest.into(),
            at,
            message,
            reply,
            record: updated,
            anchor,
            managed: crate::tasks::journal::managed(c, &record.id)?,
        })
    }
    pub(crate) fn outcome(&self) -> Result<TaskOutcome> {
        match &self.message {
            Some(message) => Ok(TaskOutcome::ReplyAccepted {
                request_id: self.request.clone(),
                message_id: message.clone(),
                reply: self.reply.clone(),
            }),
            None => Ok(TaskOutcome::Record(Box::new(
                self.record.clone().ok_or_else(Error::storage)?,
            ))),
        }
    }
    fn hash(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(serde_json::to_vec(&("task-reply/v1", self)).map_err(storage)?).into())
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let record = self.record.as_ref().ok_or_else(Error::storage)?;
        if self.message.is_some() || self.actor != self.owner || self.task != record.id {
            return Err(Error::storage());
        }
        let name = Sha256::digest(
            serde_json::to_vec(&("task-request/v1", &self.actor, &self.request))
                .map_err(storage)?,
        );
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.principal,
            conversation_k: Some(self.conversation),
            session_k: None,
            subject_kind: 36,
            subject_k: session_address(self.tenant, self.conversation, &self.task),
            revision: Some(i64::try_from(record.revision).map_err(storage)?),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!("task_{}", hex::encode(name)),
                digest: self.hash()?,
            },
            body,
            deliveries: Vec::new(),
        })
    }
}
fn decode(entry: &Entry) -> Result<Signed> {
    let v: Signed = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
    if v.reply.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(v)
}
impl Store {
    pub fn check_communication_entry(entry: &Entry) -> Result<()> {
        match entry.fact.subject_kind {
            35 => providers::check_entry(entry),
            36 => decode(entry).map(|_| ()),
            _ => Err(Error::storage()),
        }
    }
}
impl Replies {
    pub(super) fn address(&mut self, v: &Change) -> Result<()> {
        let m = v.message.as_deref().ok_or_else(Error::storage)?;
        for a in &v.recipients {
            let event = event_name(v.cid()?, m, &a.participant, a.epoch)?;
            if self
                .addressed
                .insert(event, (m.into(), a.clone()))
                .is_some()
            {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
    pub(super) fn validate(&self, v: &Reply, source: Option<&Change>) -> Result<()> {
        let r = &v.reply;
        if v.at <= 0
            || v.anchor < 0
            || v.task.is_empty()
            || r.event_id.is_empty()
            || v.digest.is_empty()
            || self
                .originals
                .contains_key(&(v.actor.clone(), v.request.clone()))
            || v.record.is_some() != r.task_id.is_some()
            || v.record.as_ref().is_some_and(|task| {
                task.id != v.task
                    || task.owner_id != v.owner
                    || task.updated_at != v.at
                    || task.state.is_terminal()
                    || task.conversation_id != r.conversation_id
                    || r.task_id.as_ref() != Some(&task.id)
                    || task.revision == 0
            })
        {
            return Err(Error::storage());
        }
        let prior = self.latest.get(&r.event_id).map(|v| &v.reply);
        if let Some(send) = source {
            let owner = send
                .recipients
                .iter()
                .find(|r| r.identity == v.owner)
                .ok_or_else(Error::storage)?;
            let m = send.message.as_deref().ok_or_else(Error::storage)?;
            if prior.is_some()
                || r.consumed
                || r.assigned_by.is_some()
                || v.actor == v.owner
                || send.actor.identity != v.actor
                || send.actor.principal != v.principal
                || v.conversation != send.conversation
                || send.tenant != v.tenant
                || send.cid()? != r.conversation_id
                || send.message != v.message
                || r.reply_to.is_none()
                || r.reply_to != send.message()?.in_reply_to_msg
                || r.event_id != event_name(send.cid()?, m, &owner.participant, owner.epoch)?
            {
                return Err(Error::storage());
            }
        } else {
            if v.message.is_some()
                || v.actor != v.owner
                || r.task_id.is_none()
                || prior.is_some_and(|p| {
                    p.consumed
                        || p.conversation_id != r.conversation_id
                        || (p.reply_to.is_some() && p.reply_to != r.reply_to)
                        || (r.consumed
                            && (p.task_id != r.task_id || p.assigned_by != r.assigned_by))
                        || (!r.consumed && p.task_id.is_some())
                })
                || (!r.consumed && r.assigned_by.as_ref() != Some(&v.owner))
            {
                return Err(Error::storage());
            }
            if let Some((_, a)) = self.addressed.get(&r.event_id) {
                if a.identity != v.actor
                    || a.principal != v.principal
                    || (r.consumed && prior.is_none())
                {
                    return Err(Error::storage());
                }
            }
        }
        Ok(())
    }
    pub(super) fn install(
        &mut self,
        value: Reply,
        effects: &crate::tasks::EffectIndex,
        work: &crate::tasks::journal::Work,
    ) -> Result<()> {
        let v = Arc::new(value);
        if let Some(task) = &v.record {
            if v.managed {
                crate::tasks::journal::advance(work, task)?;
            } else {
                self.records.insert(v.task.clone(), v.clone());
            }
            let count = self.pending.entry(v.task.clone()).or_default();
            if v.reply.consumed {
                *count = count.checked_sub(1).ok_or_else(Error::storage)?;
            } else {
                *count = count.checked_add(1).ok_or_else(Error::storage)?;
            }
            if let Some(question) = &v.reply.reply_to {
                self.answered.insert((v.task.clone(), question.clone()));
            }
            for (kind, data) in [
                (
                    "state",
                    TaskEventData::State {
                        state: task.state,
                        revision: task.revision,
                        reason: task.reason.clone(),
                    },
                ),
                ("reply", TaskEventData::Reply(v.reply.clone())),
            ] {
                let id = format!(
                    "evt_{}",
                    hex::encode(Sha256::digest(
                        serde_json::to_vec(&(kind, &v.actor, &v.request)).map_err(storage)?
                    ))
                );
                effects.add_task_event(
                    v.anchor,
                    TaskEvent {
                        id,
                        task_id: v.task.clone(),
                        actor_id: v.actor.clone(),
                        created_at: v.at,
                        sequence: 0,
                        data,
                    },
                )?;
            }
        }
        // An assignment/consume can reference an ordinary journal
        // event without a row in the pre-cutover task_replies table.
        if v.message.is_none() && !self.addressed.contains_key(&v.reply.event_id) {
            self.ordinary_sources.insert(v.reply.event_id.clone());
        }
        self.latest.insert(v.reply.event_id.clone(), v.clone());
        self.originals
            .insert((v.actor.clone(), v.request.clone()), v);
        Ok(())
    }
    pub(super) fn fold(
        &mut self,
        writer: &Durable,
        entry: &Entry,
        effects: &crate::tasks::EffectIndex,
        work: &crate::tasks::journal::Work,
    ) -> Result<()> {
        let v = decode(entry)?;
        if v.witness
            != writer
                .ids()
                .close_witness(&writer.installation_id(), &v.reply.hash()?)
        {
            return Err(Error::storage());
        }
        self.validate(&v.reply, None)?;
        self.install(v.reply, effects, work)
    }
    pub(super) fn restore_pending(&mut self, c: &Connection) -> Result<()> {
        let mut q=c.prepare("SELECT task_id,COUNT(*) FROM main.task_replies WHERE consumed=0 AND task_id IS NOT NULL GROUP BY task_id").map_err(storage)?;
        let mut rows = q.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            self.pending
                .insert(row.get(0).map_err(storage)?, row.get(1).map_err(storage)?);
        }
        Ok(())
    }
}
pub(crate) fn assign_reply(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    v: Reply,
) -> Result<TaskOutcome> {
    let index = index(c).ok_or_else(Error::storage)?;
    index
        .0
        .read()
        .map_err(storage)?
        .replies
        .validate(&v, None)?;
    let answer = v.outcome()?;
    let writer = crate::transitions::native_streams::witness::writer(store)?;
    let effects = crate::tasks::effect_journal::installed(c).ok_or_else(Error::storage)?;
    let owner = store.require_runtime_owner()?;
    let signed = Signed {
        witness: writer
            .ids()
            .close_witness(&writer.installation_id(), &v.hash()?),
        reply: v,
    };
    let fact = signed
        .reply
        .fact(serde_json::to_vec(&signed).map_err(storage)?)?;
    store.stage_application(fact, actor.expires_at, move |_| {
        index.0.write().map_err(storage)?.replies.install(
            signed.reply,
            &effects,
            &owner.session_writer.get().ok_or_else(Error::storage)?.work,
        )
    })?;
    Ok(answer)
}
pub(crate) fn reply_receipt(
    c: &Connection,
    actor: &Actor,
    id: &str,
    intent: &str,
) -> Result<Option<(String, TaskOutcome)>> {
    let Some(i) = index(c) else { return Ok(None) };
    let state = i.0.read().map_err(storage)?;
    let Some(v) = state
        .replies
        .originals
        .get(&(actor.identity_id.clone(), id.into()))
    else {
        return Ok(None);
    };
    if v.digest != intent {
        return Err(Error::new(
            "request-conflict",
            "Different task reply inputs",
        ));
    }
    Ok(Some((v.task.clone(), v.outcome()?)))
}
pub(crate) fn reply_record(c: &Connection, record: &mut TaskRecord) -> Result<()> {
    if let Some(i) = index(c) {
        let state = i.0.read().map_err(storage)?;
        if let Some(r) = state
            .replies
            .records
            .get(&record.id)
            .and_then(|v| v.record.as_ref())
        {
            if record.revision < r.revision {
                *record = r.clone();
            }
        }
    }
    Ok(())
}
pub(crate) fn received_answer(c: &Connection, task: &str, question: &str) -> Result<bool> {
    let Some(i) = index(c) else { return Ok(false) };
    let found =
        i.0.read()
            .map_err(storage)?
            .replies
            .answered
            .contains(&(task.into(), question.into()));
    Ok(found)
}
pub(crate) fn reply_count(c: &Connection, task: &str) -> Result<u32> {
    if let Some(i) = index(c) {
        return Ok(i
            .0
            .read()
            .map_err(storage)?
            .replies
            .pending
            .get(task)
            .copied()
            .unwrap_or(0));
    }
    c.query_row(
        "SELECT COUNT(*) FROM task_replies WHERE task_id=?1 AND consumed=0",
        [task],
        |r| r.get(0),
    )
    .map_err(storage)
}
pub(crate) fn protects_reply(c: &Connection, event: &str) -> Result<bool> {
    let Some(i) = index(c) else { return Ok(false) };
    let state = i.0.read().map_err(storage)?;
    Ok(state.replies.ordinary_sources.contains(event))
}
pub(crate) fn protected_replies(c: &Connection) -> Result<u64> {
    let Some(i) = index(c) else { return Ok(0) };
    let state = i.0.read().map_err(storage)?;
    Ok(state.replies.ordinary_sources.len() as u64)
}
pub(crate) fn reply_lookup(c: &Connection, event: &str) -> Result<Option<TaskReply>> {
    let Some(i) = index(c) else { return Ok(None) };
    let state = i.0.read().map_err(storage)?;
    Ok(state.replies.latest.get(event).map(|v| v.reply.clone()))
}
pub(crate) fn reply_event(
    c: &Connection,
    actor: &Actor,
    event: &str,
) -> Result<Option<(String, String, String)>> {
    let Some(i) = index(c) else { return Ok(None) };
    let (id, cid, sender, a) = {
        let state = i.0.read().map_err(storage)?;
        let Some((id, a)) = state.replies.addressed.get(event) else {
            return Ok(None);
        };
        let (_, v) = state.messages.get(id).ok_or_else(Error::storage)?;
        (
            id.clone(),
            v.cid()?.to_owned(),
            v.actor.identity.clone(),
            a.clone(),
        )
    };
    let m = audience::member(c, &actor.identity_id, &cid, true)?;
    if !a.matches(&m) || !actor.permits_recipient(&sender) {
        return Err(Error::forbidden());
    }
    Ok(Some((id, cid, sender)))
}
pub(crate) fn reply_source(
    c: &Connection,
    actor: &Actor,
    event: &str,
) -> Result<Option<(TaskReply, String)>> {
    let Some((_, conversation_id, sender)) = reply_event(c, actor, event)? else {
        return Ok(None);
    };
    let reply = reply_lookup(c, event)?.unwrap_or_else(|| TaskReply {
        event_id: event.into(),
        conversation_id,
        task_id: None,
        reply_to: None,
        assigned_by: None,
        consumed: false,
    });
    Ok(Some((reply, sender)))
}
pub(crate) fn original_identities(
    c: &Connection,
    cid: &str,
    message: &str,
) -> Result<Option<Vec<String>>> {
    let Some(i) = index(c) else { return Ok(None) };
    let state = i.0.read().map_err(storage)?;
    let Some((_, v)) = state.messages.get(message) else {
        return Ok(None);
    };
    if v.cid()? != cid {
        return Err(Error::forbidden());
    }
    Ok(Some(
        v.recipients.iter().map(|a| a.identity.clone()).collect(),
    ))
}
pub(crate) fn delivered(
    c: &Connection,
    cid: &str,
    message: &str,
    recipient: &str,
) -> Result<Option<String>> {
    let Some(i) = index(c) else { return Ok(None) };
    let v = {
        let state = i.0.read().map_err(storage)?;
        let Some((_, v)) = state.messages.get(message) else {
            return Ok(None);
        };
        v.clone()
    };
    let member = audience::member(c, recipient, cid, true)?;
    if v.cid()? != cid || !v.recipients.iter().any(|a| a.matches(&member)) {
        return Err(Error::forbidden());
    }
    let sender = audience::member(c, &v.actor.identity, cid, true)?;
    if !v.actor.matches(&sender) {
        return Err(Error::forbidden());
    }
    Ok(Some(v.actor.identity.clone()))
}
pub(crate) fn reply_list(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    after: i64,
    limit: usize,
) -> Result<Vec<(i64, String)>> {
    use std::ops::Bound::{Excluded, Unbounded};
    let Some(i) = index(c) else { return Ok(vec![]) };
    let m = audience::member(c, &actor.identity_id, cid, true)?;
    let state = i.0.read().map_err(storage)?;
    let mut result = vec![];
    if let Some(rows) = state.history.get(cid) {
        for (&rank, v) in rows.range((Excluded(after), Unbounded)) {
            if actor.identity_id == v.actor.identity
                || !actor.permits_recipient(&v.actor.identity)
                || !v.recipients.iter().any(|a| a.matches(&m))
            {
                continue;
            }
            result.push((
                rank,
                event_name(
                    cid,
                    v.message.as_deref().ok_or_else(Error::storage)?,
                    &m.participant_id,
                    m.membership_epoch,
                )?,
            ));
            if result.len() == limit {
                break;
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::super::tests::{address, send};
    use super::*;
    #[test]
    fn same_identity_at_a_new_epoch_does_not_own_the_old_reply_event() {
        let mut state = Replies::default();
        state.address(&send()).unwrap();
        let old = event_name("room", "m", "participant_2", 1).unwrap();
        let new = event_name("room", "m", "participant_2", 2).unwrap();
        assert_ne!(old, new);
        assert_eq!(state.addressed[&old].1.identity, "id_2");
        assert!(!state.addressed.contains_key(&new));
    }
    #[test]
    fn terminal_question_retains_an_unassigned_reply_without_waking_any_task() {
        let mut state = Replies::default();
        let mut source = send();
        let Operation::Send { message, .. } = &mut source.operation else {
            unreachable!()
        };
        message.in_reply_to_msg = Some("question".to_owned());
        let mut v = Reply {
            tenant: 1,
            principal: 1,
            conversation: 1,
            owner: address(2).identity,
            actor: address(1).identity,
            task: "terminal".into(),
            request: "reply".into(),
            digest: "digest".into(),
            at: 100,
            message: Some("m".into()),
            reply: TaskReply {
                event_id: event_name("room", "m", "participant_2", 1).unwrap(),
                conversation_id: "room".into(),
                task_id: None,
                reply_to: Some("question".into()),
                assigned_by: None,
                consumed: false,
            },
            record: None,
            anchor: 0,
            managed: true,
        };
        state.validate(&v, Some(&source)).unwrap();
        v.reply.task_id = Some("different".to_owned());
        assert!(state.validate(&v, Some(&source)).is_err());
        v.reply.task_id = None;
        state
            .install(
                v,
                &crate::tasks::EffectIndex::default(),
                &crate::tasks::journal::Work::default(),
            )
            .unwrap();
        assert_eq!(state.originals.len(), 1);
        assert!(state.pending.is_empty() && state.answered.is_empty());
    }
}
