//! Hot reads use exact Rust originals. Cold recovery authenticates the
//! headers, replays their compare-and-advance rules, then verifies every live
//! object before allowing incoming commands or orphan collection.
use super::*;
use crate::{
    artifact_links::TaskLinkContext,
    operations::{
        application::{ControlReceipt, Original, Originals},
        receipts::Saved,
    },
};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Delivery, Entry, Fact, Phase, SUBJECT_ARTIFACT, SUBJECT_ARTIFACT_RANGE},
    IdCodec,
};
use connect_protocol::{
    events::{EventSource, JournalData, JournalEvent},
    membership::{ContentKind, MemberView},
    messages::{MessageAudience, MessageRecipient},
    Operation, Outcome,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Mutex,
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Recipient {
    pub identity: String,
    pub participant: String,
    pub epoch: u64,
    pub key: i64,
}
impl Recipient {
    pub(super) fn matches(&self, m: &MemberView) -> bool {
        m.active
            && self.identity == m.identity_id
            && self.participant == m.participant_id
            && self.epoch == m.membership_epoch
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Piece {
    pub name: String,
    pub offset: u64,
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Action {
    Begin {
        metadata: Artifact,
        audience: Vec<Recipient>,
        to: MessageAudience,
        requested: Option<i64>,
    },
    Range(Piece),
    Publish,
    Delete,
    Unchanged,
    Rejected {
        error: Error,
        operation: Box<Operation>,
        resources: Vec<String>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Decision {
    pub owner: Recipient,
    pub tenant: i64,
    pub tenant_name: String,
    pub conversation: i64,
    pub cid: String,
    pub id: String,
    pub request: String,
    pub digest: [u8; 32],
    pub context: Option<TaskLinkContext>,
    pub revision: u64,
    pub at: i64,
    pub scope: String,
    pub action: Action,
    pub addressed: Vec<Recipient>,
}
#[derive(Clone)]
pub(super) struct Answer {
    pub seq: i64,
    pub decision: Arc<Decision>,
    pub result: Result<Artifact>,
    resources: Arc<[String]>,
}
pub(super) struct Upload {
    // Keep the signed metadata and receipt addressable after expiry.
    // The terminal access fence belongs to the exact armed revision.
    pub retired: bool,
    pub metadata: Artifact,
    pub audience: Vec<Recipient>,
    pub revision: u64,
    pub pieces: Vec<Piece>,
    pub tenant: i64,
    pub conversation: i64,
    resources: Arc<[String]>,
}
#[derive(Default)]
pub(super) struct State {
    pub uploads: HashMap<String, Upload>,
    pub receipts: HashMap<(String, String), Arc<Answer>>,
    pub names: HashMap<String, String>,
    pub payload_expiry: BTreeMap<(i64, String), (u64, u64)>,
    pub reserved: u64,
    pub expiring: BTreeMap<(i64, String), (u64, u64)>,
    pub memory: HashMap<String, Arc<[u8]>>,
}
#[derive(Default)]
pub(crate) struct Registry {
    pub(super) state: Mutex<State>,
}

pub(crate) fn registry(c: &Connection) -> Result<Arc<Registry>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    owner
        .session_writer
        .get()
        .map(|s| s.artifacts.clone())
        .ok_or_else(Error::storage)
}
impl Store {
    pub(crate) fn artifact_registry(&self) -> Result<Arc<Registry>> {
        self.require_runtime_owner()?
            .session_writer
            .get()
            .map(|w| w.artifacts.clone())
            .ok_or_else(Error::storage)
    }
    pub fn replay_artifact_entry(entry: &Entry) -> Result<()> {
        decode(entry, None).map(|_| ())
    }
}
impl Decision {
    pub(super) fn kind(&self) -> i64 {
        if self.scope == "artifact_append" {
            SUBJECT_ARTIFACT_RANGE
        } else {
            SUBJECT_ARTIFACT
        }
    }
    pub(super) fn fact(&self, ids: Option<&IdCodec>) -> Result<Fact> {
        let mut body = serde_json::to_vec(self).map_err(io)?;
        if let Some(ids) = ids {
            let tag = auth(ids, &body);
            body.extend_from_slice(&tag);
        }
        let mut deliveries = self
            .addressed
            .iter()
            .map(|r| {
                Ok(Delivery {
                    recipient_k: r.key,
                    membership_epoch: Some(r.epoch.try_into().map_err(io)?),
                    projection: 1,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        deliveries.sort_by_key(|d| d.recipient_k);
        Ok(Fact {
            tenant_k: self.tenant,
            conversation_k: Some(self.conversation),
            session_k: None,
            subject_kind: self.kind(),
            subject_k: session_address(self.tenant, self.conversation, &self.id),
            revision: Some(self.revision.try_into().map_err(io)?),
            actor_k: self.owner.key,
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: self.request.clone(),
                digest: self.digest,
            },
            body,
            deliveries,
        })
    }
}
fn auth(ids: &IdCodec, bytes: &[u8]) -> [u8; 32] {
    ids.signal_witness(&[b"connect/artifact-receipt/v1\0".as_slice(), bytes].concat())
}
fn unpack(body: &[u8], ids: Option<&IdCodec>) -> Result<Decision> {
    let (payload, tag) = body.split_at(body.len().checked_sub(32).ok_or_else(Error::storage)?);
    if ids.is_some_and(|key| auth(key, payload).as_slice() != tag) {
        return Err(Error::storage());
    }
    serde_json::from_slice(payload).map_err(io)
}
fn decode(e: &Entry, ids: Option<&IdCodec>) -> Result<Decision> {
    let d = unpack(&e.fact.body, ids)?;
    let mut expected = d.fact(None)?;
    expected.body = e.fact.body.clone();
    let mut actual = e.fact.clone();
    actual.deliveries.sort_by_key(|v| v.recipient_k);
    if expected != actual
        || d.tenant <= 0
        || d.owner.key <= 0
        || d.conversation <= 0
        || d.revision == 0
        || d.at <= 0
        || !valid_blob_name(&format!("{}.blob", d.id))
    {
        return Err(Error::storage());
    }
    Ok(d)
}
impl State {
    pub(super) fn expire(&mut self, at: i64) -> Result<()> {
        while let Some(((deadline, id), (size, armed))) = self.expiring.first_key_value() {
            if *deadline > at {
                break;
            }
            let u = self.uploads.get_mut(id).ok_or_else(Error::storage)?;
            super::rules::expiry(&u.metadata, u.revision, *armed, id, *deadline, at)?;
            u.retired = true;
            self.reserved = self
                .reserved
                .checked_sub(*size)
                .ok_or_else(Error::storage)?;
            self.expiring.pop_first();
        }
        Ok(())
    }

    pub(super) fn apply(&mut self, d: Arc<Decision>, seq: i64) -> Result<()> {
        let key = (d.owner.identity.clone(), d.request.clone());
        if self.receipts.contains_key(&key) {
            return Err(Error::storage());
        }
        super::rules::committed(
            &d,
            seq,
            self.uploads.get(&d.id).map(|u| (&u.metadata, u.revision)),
        )?;
        let private = d.addressed.is_empty();
        let result = match &d.action {
            Action::Rejected {
                error, operation, ..
            } if private
                && operation.required_scope() == d.scope
                && operation.request_id() == Some(d.request.as_str())
                && operation.conversation_id() == Some(d.cid.as_str()) =>
            {
                Err(error.clone())
            }
            Action::Begin {
                metadata: a,
                audience,
                ..
            } if private && d.scope == "artifact_begin" => {
                if d.revision != 1
                    || a.id != d.id
                    || a.owner_id != d.owner.identity
                    || a.conversation_id != d.cid
                    || a.received != 0
                    || a.state != "uploading"
                    || a.size == 0
                    || a.sha256.len() != 64
                    || !audience.contains(&d.owner)
                    || self.uploads.contains_key(&a.id)
                {
                    return Err(Error::storage());
                }
                self.expire(d.at)?;
                self.reserved = self
                    .reserved
                    .checked_add(a.size)
                    .ok_or_else(Error::storage)?;
                if let Some(expiry) = a.expires_at {
                    self.expiring
                        .insert((expiry, a.id.clone()), (a.size, d.revision));
                }
                self.uploads.insert(
                    a.id.clone(),
                    Upload {
                        retired: false,
                        metadata: a.clone(),
                        audience: audience.clone(),
                        resources: audience.iter().map(|r| r.identity.clone()).collect(),
                        revision: 1,
                        pieces: vec![],
                        tenant: d.tenant,
                        conversation: d.conversation,
                    },
                );
                Ok(a.clone())
            }
            action => {
                let u = self.uploads.get_mut(&d.id).ok_or_else(Error::storage)?;
                let a = &mut u.metadata;
                if a.owner_id != d.owner.identity
                    || a.conversation_id != d.cid
                    || d.tenant != u.tenant
                    || d.conversation != u.conversation
                    || !u.audience.contains(&d.owner)
                    || d.revision != u.revision + u64::from(!matches!(action, Action::Unchanged))
                {
                    return Err(Error::storage());
                }
                match action {
                    Action::Range(p)
                        if private && d.scope == "artifact_append" && a.state == "uploading" =>
                    {
                        if !valid_blob_name(&p.name)
                            || p.offset != a.received
                            || p.size == 0
                            || p.sha256.len() != 64
                            || p.size > a.size - a.received
                            || self.names.insert(p.name.clone(), d.id.clone()).is_some()
                        {
                            return Err(Error::storage());
                        }
                        a.received += p.size;
                        u.pieces.push(p.clone());
                    }
                    Action::Publish
                        if !private
                            && d.scope == "artifact_finish"
                            && a.state == "uploading"
                            && a.received == a.size =>
                    {
                        a.state = "ready".into();
                        for p in &u.pieces {
                            self.names.remove(&p.name);
                        }
                        if self
                            .names
                            .insert(final_blob_name(&d.id)?, d.id.clone())
                            .is_some()
                        {
                            return Err(Error::storage());
                        }
                    }
                    Action::Delete if d.scope == "artifact_delete" && a.state != "deleted" => {
                        if let Some(t) = a.expires_at {
                            self.payload_expiry.remove(&(t, d.id.clone()));
                        }
                        a.state = "deleted".into();
                        a.received = 0;
                        for p in &u.pieces {
                            self.names.remove(&p.name);
                        }
                        self.names.remove(&final_blob_name(&d.id)?);
                        if a.expires_at
                            .is_none_or(|t| self.expiring.remove(&(t, d.id.clone())).is_some())
                        {
                            self.reserved = self.reserved.saturating_sub(a.size);
                        }
                    }
                    Action::Unchanged
                        if private
                            && ((d.scope == "artifact_delete" && a.state == "deleted")
                                || (d.scope == "artifact_finish" && a.state == "ready")) =>
                    {
                        ()
                    }
                    _ => return Err(Error::storage()),
                }
                if matches!(action, Action::Range(_) | Action::Publish) {
                    if u.retired || a.expires_at.is_some_and(|t| d.at >= t) {
                        return Err(Error::storage());
                    }
                    if let Some(expiry) = a.expires_at {
                        let key = (expiry, d.id.clone());
                        let (_, armed) = self.expiring.get_mut(&key).ok_or_else(Error::storage)?;
                        *armed = d.revision;
                        if let Some((_, pending)) = self.payload_expiry.get_mut(&key) {
                            *pending = d.revision;
                        }
                    }
                }
                u.revision = d.revision;
                Ok(a.clone())
            }
        };
        let resources: Arc<[String]> = match &d.action {
            Action::Rejected { resources, .. } => Arc::from(resources.as_slice()),
            _ => self
                .uploads
                .get(&d.id)
                .ok_or_else(Error::storage)?
                .resources
                .clone(),
        };
        self.receipts.insert(
            key,
            Arc::new(Answer {
                seq,
                decision: d,
                result,
                resources,
            }),
        );
        Ok(())
    }
}

impl Registry {
    pub(crate) fn activate(
        store: &Store,
        ids: &IdCodec,
        c: &Connection,
        originals: &Originals,
    ) -> Result<Arc<Self>> {
        let state = recover(c, Some(ids), store.limits.operation_receipts, now())?;
        if !store.is_ephemeral() {
            for blob in blobs(&state, now())? {
                super::verification::verify_blob(store, &blob)?;
            }
        }
        for answer in state.receipts.values() {
            answer.register(originals)?;
        }
        Ok(Arc::new(Self {
            state: Mutex::new(state),
        }))
    }
    pub(crate) fn metadata(&self, cid: &str, id: &str) -> Result<(Artifact, u64)> {
        let state = self.state.lock().map_err(io)?;
        let current = state
            .uploads
            .get(id)
            .filter(|v| v.metadata.conversation_id == cid)
            .ok_or_else(Error::forbidden)?;
        let mut metadata = current.metadata.clone();
        if current.retired && metadata.state != "deleted" {
            metadata.state = "unavailable".into();
        }
        Ok((metadata, current.revision))
    }
    pub(crate) fn audience(&self, cid: &str, id: &str) -> Result<Vec<(String, String, u64)>> {
        let state = self.state.lock().map_err(io)?;
        let Some(current) = state
            .uploads
            .get(id)
            .filter(|v| v.metadata.conversation_id == cid)
        else {
            return Ok(vec![]);
        };
        Ok(current
            .audience
            .iter()
            .map(|r| (r.identity.clone(), r.participant.clone(), r.epoch))
            .collect())
    }
    pub(super) fn answer(&self, actor: &str, id: &str) -> Result<Option<Arc<Answer>>> {
        Ok(self
            .state
            .lock()
            .map_err(io)?
            .receipts
            .get(&(actor.into(), id.into()))
            .cloned())
    }
    pub(crate) fn live(&self, name: &str) -> Result<bool> {
        let state = self.state.lock().map_err(io)?;
        Ok(state
            .names
            .get(name)
            .and_then(|id| state.uploads.get(id))
            .is_some_and(|u| !u.retired && !expired(&u.metadata)))
    }
    pub(crate) fn available(&self, id: &str) -> Result<bool> {
        let state = self.state.lock().map_err(io)?;
        Ok(state.uploads.get(id).is_some_and(|u| {
            !u.retired
                && u.metadata.state == "ready"
                && !expired(&u.metadata)
                && !u.pieces.is_empty()
                && u.pieces.iter().all(|p| state.memory.contains_key(&p.name))
        }))
    }
    pub(super) fn memory_window(
        &self,
        id: &str,
        revision: u64,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>> {
        let state = self.state.lock().map_err(io)?;
        let u = state
            .uploads
            .get(id)
            .filter(|u| {
                !u.retired
                    && u.revision == revision
                    && u.metadata.state == "ready"
                    && !expired(&u.metadata)
            })
            .ok_or_else(Error::forbidden)?;
        let mut bytes = Vec::with_capacity(length);
        let first = u.pieces.partition_point(|p| p.offset + p.size <= offset);
        for piece in &u.pieces[first..] {
            let data = state.memory.get(&piece.name).ok_or_else(Error::storage)?;
            let start = offset.saturating_sub(piece.offset) as usize;
            let end = (start + length - bytes.len()).min(data.len());
            bytes.extend_from_slice(data.get(start..end).ok_or_else(Error::storage)?);
            if bytes.len() == length {
                return Ok(bytes);
            }
        }
        Err(Error::storage())
    }
}

/// Rebuilds the attachment state from the journal and retires what has expired by `at`.
/// A running installation passes the clock. A backup's inventory passes the backup's own capture
/// time, so that an attachment which expired after the backup was taken still belongs to it.
fn recover(c: &Connection, ids: Option<&IdCodec>, limit: u64, at: i64) -> Result<State> {
    let mut state = State::default();
    if !c.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_journal_facts')",[],|r|r.get::<_,bool>(0)).map_err(io)? {return Ok(state);}
    let mut query=c.prepare("SELECT seq,tenant_k,conversation_k,session_k,subject_kind,subject_k,revision,kind,
        format_version,occurred_ms,actor_k,mutation_id,digest,original_seq,attempt_seq,terminal,body,0,
        (SELECT json_group_array(json_array(recipient_k,membership_epoch,projection))
         FROM durable_journal_deliveries d WHERE d.seq=f.seq)
        FROM durable_journal_facts f WHERE subject_kind IN (23,24) ORDER BY seq").map_err(io)?;
    let mut rows = query.query([]).map_err(io)?;
    while let Some(row) = rows.next().map_err(io)? {
        if state.receipts.len() as u64 >= limit {
            return Err(Error::new(
                "capacity-exceeded",
                "Artifact receipt capacity reached",
            ));
        }
        let mut e = crate::session_signal::private_journal_entry(row)?;
        let raw: String = row.get(18).map_err(io)?;
        let recipients: Vec<(i64, Option<i64>, i64)> = serde_json::from_str(&raw).map_err(io)?;
        e.fact.deliveries = recipients
            .into_iter()
            .map(|(recipient_k, membership_epoch, projection)| Delivery {
                recipient_k,
                membership_epoch,
                projection,
            })
            .collect();
        let decision = decode(&e, ids)?;
        if decision.context.is_some() {
            let present:bool=c.prepare_cached("SELECT EXISTS(SELECT 1 FROM durable_journal_facts
                WHERE seq=?1 AND subject_kind=32 AND tenant_k=?2 AND actor_k=?3 AND conversation_k=?4
                AND subject_k=?5 AND occurred_ms=?6 AND kind=1 AND terminal=1 AND revision=1)").map_err(io)?
                .query_row(rusqlite::params![e.seq.checked_add(1).ok_or_else(Error::storage)?,decision.tenant,
                    decision.owner.key,decision.conversation,e.fact.subject_k,e.fact.occurred_ms],|row|row.get(0)).map_err(io)?;
            if !present {
                return Err(Error::storage());
            }
        }
        state.apply(Arc::new(decision), e.seq)?;
    }
    state.expire(at)?;
    Ok(state)
}

fn blobs(state: &State, at: i64) -> Result<Vec<crate::SnapshotBlob>> {
    let mut result = vec![];
    for u in state.uploads.values() {
        let a = &u.metadata;
        if u.retired || a.expires_at.is_some_and(|t| t <= at) {
            continue;
        }
        match a.state.as_str() {
            "ready" => result.push(crate::SnapshotBlob {
                name: final_blob_name(&a.id)?,
                size: a.size,
                sha256: a.sha256.clone(),
            }),
            "uploading" => result.extend(u.pieces.iter().map(|p| crate::SnapshotBlob {
                name: p.name.clone(),
                size: p.size,
                sha256: p.sha256.clone(),
            })),
            "deleted" => (),
            _ => return Err(Error::storage()),
        }
    }
    result.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(result)
}
pub(crate) fn inventory(c: &Connection, at: i64) -> Result<Vec<crate::SnapshotBlob>> {
    blobs(&recover(c, None, u64::MAX, at)?, at)
}

impl ControlReceipt for Answer {
    fn materialize(&self) -> Result<Saved> {
        let d = &self.decision;
        let request_id = d.request.clone();
        let conversation_id = d.cid.clone();
        let artifact_id = d.id.clone();
        let operation = match &d.action {
            Action::Begin {
                metadata: a,
                to,
                requested,
                ..
            } => Operation::ArtifactBegin {
                request_id,
                conversation_id,
                name: a.name.clone(),
                media_type: a.media_type.clone(),
                size: a.size,
                sha256: a.sha256.clone(),
                to: to.clone(),
                expires_at: *requested,
            },
            Action::Range(p) => Operation::ArtifactAppend {
                request_id,
                conversation_id,
                artifact_id,
                offset: p.offset,
                data: format!("sha256:{}", p.sha256),
            },
            Action::Rejected { operation, .. } => operation.as_ref().clone(),
            _ if d.scope == "artifact_finish" => Operation::ArtifactFinish {
                request_id,
                conversation_id,
                artifact_id,
            },
            _ if d.scope == "artifact_delete" => Operation::ArtifactDelete {
                request_id,
                conversation_id,
                artifact_id,
            },
            _ => return Err(Error::storage()),
        };
        Ok(Saved {
            digest: hex::encode(d.digest),
            operation,
            resources: self.resources.to_vec(),
            result: self.result.clone().map(Outcome::Artifact),
            task_id: None,
            grant_id: None,
            conversation_id: Some(d.cid.clone()),
            participant: Some((d.owner.participant.clone(), d.owner.epoch)),
            authority: "member".into(),
        })
    }
}
impl Answer {
    pub(super) fn register(self: &Arc<Self>, index: &Originals) -> Result<()> {
        let d = &self.decision;
        if d.context.is_some() {
            return Ok(());
        }
        index.install(Original {
            tenant: d.tenant_name.clone(),
            owner: d.owner.identity.clone(),
            id: d.request.clone(),
            command: d.scope.clone(),
            digest: hex::encode(d.digest),
            conversation: Some(d.cid.clone()),
            at: d.at,
            receipt: Some(self.clone()),
            result: None,
        })
    }
    pub(super) fn authorized(
        &self,
        c: &Connection,
        actor: &Actor,
        context: Option<&TaskLinkContext>,
    ) -> Result<()> {
        let d = &self.decision;
        actor.require(&d.scope)?;
        if self.resources.iter().any(|id| !actor.permits_recipient(id))
            || d.context.as_ref() != context
            || actor.identity_id != d.owner.identity
            || !d.owner.matches(&crate::audience::member(
                c,
                &actor.identity_id,
                &d.cid,
                true,
            )?)
        {
            return Err(Error::forbidden());
        }
        if let Ok(a) = &self.result {
            crate::audience::require_original(c, actor, &d.cid, ContentKind::Artifact, &a.id)?;
        }
        Ok(())
    }
}
pub(crate) fn journal_answer(
    c: &Connection,
    actor: &Actor,
    operation_id: &str,
) -> Result<Option<Outcome>> {
    let Some(reg) = crate::authority_facts::active_owner(c)
        .and_then(|o| o.session_writer.get().map(|w| w.artifacts.clone()))
    else {
        return Ok(None);
    };
    let Some(answer) = reg.answer(&actor.identity_id, operation_id)? else {
        return Ok(None);
    };
    answer.authorized(c, actor, None)?;
    answer.result.clone().map(Outcome::Artifact).map(Some)
}
pub(crate) fn journal_event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
    body: &[u8],
    projection: i64,
    observed_ms: i64,
) -> Result<Option<JournalEvent>> {
    if !actor.permits("artifact_get") {
        return Ok(None);
    }
    addressed_event(c, actor, member, seq, body, projection, observed_ms)
}
/// The same entry as a source of a task's recall. A file's metadata is
/// conversation context under history or context-view authority; its bytes
/// separately need `artifact_get`, which this does not ask and does not give.
/// Every other check of the event is made unchanged.
pub(crate) fn recall_reference(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
    body: &[u8],
    observed_ms: i64,
) -> Result<Option<JournalEvent>> {
    if !actor.permits("history") && !actor.permits("context_view") {
        return Ok(None);
    }
    addressed_event(c, actor, member, seq, body, 1, observed_ms)
}
fn addressed_event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
    body: &[u8],
    projection: i64,
    observed_ms: i64,
) -> Result<Option<JournalEvent>> {
    if projection != 1 || actor.identity_id != member.identity_id {
        return Ok(None);
    }
    let d = unpack(body, None)?;
    let kind = match d.action {
        Action::Publish => "artifact_ready",
        Action::Delete => "artifact_deleted",
        _ => return Err(Error::storage()),
    };
    if d.cid != member.conversation_id
        || !d.addressed.iter().any(|r| r.matches(member))
        || !actor.permits_recipient(&d.owner.identity)
        || !crate::audience::visible(c, actor, &d.cid, ContentKind::Artifact, &d.id)?
    {
        return Ok(None);
    }
    let reg = registry(c)?;
    let answer = reg
        .answer(&d.owner.identity, &d.request)?
        .ok_or_else(Error::storage)?;
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
    let writer = owner
        .session_writer
        .get()
        .and_then(|w| w.durable.upgrade())
        .ok_or_else(Error::storage)?;
    if answer.seq != seq
        || observed_ms != d.at * 1000
        || answer.decision.fact(Some(writer.ids()))?.body != body
    {
        return Err(Error::storage());
    }
    let event_id = format!(
        "evt_{}",
        hex::encode(Sha256::digest(
            serde_json::to_vec(&(
                "artifact",
                seq,
                &member.participant_id,
                member.membership_epoch
            ))
            .map_err(io)?
        ))
    );
    Ok(Some(JournalEvent {
        event_id: event_id.clone(),
        cursor: String::new(),
        conversation_id: d.cid,
        session_id: None,
        connection_id: None,
        participant_id: None,
        operation_id: (actor.identity_id == d.owner.identity && d.context.is_none())
            .then_some(d.request),
        kind: kind.into(),
        revision: d.revision,
        source: EventSource {
            kind: "connect-journal".into(),
            correlation_id: event_id,
        },
        observed_at: d.at,
        audience: vec![MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data: JournalData::Artifact(answer.result.clone().map_err(io)?),
    }))
}
