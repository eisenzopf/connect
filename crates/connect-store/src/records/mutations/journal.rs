//! A public redaction or deletion owns one immutable authority witness,
//! receipt, and original addressed availability hint. No record bytes are
//! copied into the journal. Revocation applies to every historical read.
use super::*;
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Delivery, Entry, Fact, Phase, SUBJECT_RECORD},
    Durable,
};
use connect_protocol::{
    events::{EventSource, JournalData, JournalEvent, RecordAvailability},
    membership::{ContentKind, MemberView},
};
use sha2::Sha256;
use std::{collections::HashMap, sync::RwLock};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TargetEpoch {
    identity: String,
    principal: i64,
    participant: String,
    epoch: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::records) struct Decision {
    tenant: i64,
    principal: i64,
    conversation: i64,
    pub(in crate::records) scope: RecordScope,
    uuid: String,
    pub(super) owner: String,
    pub(in crate::records) public: bool,
    managed: bool,
    object: Option<objects::Object>,
    pub(super) authority: ReplayAuthority,
    pub(in crate::records) kind: RecordMutationKind,
    pub(in crate::records) expected: RecordHandle,
    pub(in crate::records) receipt: RecordMutationFact,
    revision: u64,
    recipients: Vec<TargetEpoch>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    decision: Decision,
    seal: [u8; 32],
}
#[derive(Default)]
struct State {
    issued: HashMap<(String, String), Arc<Decision>>,
    latest: HashMap<String, Arc<Decision>>,
    addressed: HashMap<i64, Arc<Decision>>,
    counts: HashMap<String, usize>,
}
pub(crate) struct Records {
    state: RwLock<State>,
    pub(crate) policy: crate::records::retention::policy::Journal,
    pub(crate) vault: Arc<objects::Vault>,
}
pub(crate) fn inventory(e: &Entry) -> Result<Option<(String, Option<objects::Object>)>> {
    if e.fact.is_record_policy() {
        crate::records::retention::policy::check(e)?;
        return Ok(None);
    }
    let d = decode(e)?.decision;
    Ok(d.managed.then_some((d.uuid, d.object)))
}
fn err<T>(_: T) -> Error {
    Error::storage()
}
fn installed(c: &Connection) -> Option<Arc<Records>> {
    Some(
        crate::authority_facts::active_owner(c)?
            .session_writer
            .get()?
            .records
            .clone(),
    )
}
impl Decision {
    fn tag(&self, writer: &Durable) -> Result<[u8; 32]> {
        let input = serde_json::to_vec(&("public-record/v1", self)).map_err(err)?;
        Ok(writer
            .ids()
            .close_witness(&writer.installation_id(), &input))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let name = Sha256::digest(
            serde_json::to_vec(&(&self.uuid, &self.receipt.operation_id)).map_err(err)?,
        );
        let mut deliveries: Vec<_> = self
            .recipients
            .iter()
            .map(|m| Delivery {
                recipient_k: m.principal,
                membership_epoch: Some(m.epoch as i64),
                projection: 1,
            })
            .collect();
        deliveries.sort_by_key(|d| d.recipient_k);
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.principal,
            conversation_k: Some(self.conversation),
            session_k: None,
            subject_kind: SUBJECT_RECORD,
            subject_k: session_address(self.tenant, self.conversation, &self.uuid),
            revision: Some(self.receipt.result.revision as i64),
            occurred_ms: self.receipt.at.timestamp_millis(),
            body,
            deliveries,
            phase: Phase::Immediate {
                mutation_id: format!("record_{}", hex::encode(name)),
                digest: Sha256::digest(self.receipt.fingerprint.as_bytes()).into(),
            },
        })
    }
    fn validate(&self) -> Result<()> {
        self.scope.validate()?;
        if (self.managed && (self.object.is_some() != (self.kind == RecordMutationKind::Redact)))
            || (!self.managed && self.object.is_some())
            || self.authority.correlation.is_empty()
            || self.expected.location != location(&self.uuid)
            || self.expected.revision == 0
            || self.expected.revision >= MAX_REVISION
            || self.receipt.result.location != self.expected.location
            || self.receipt.result.revision != self.expected.revision + 1
            || !valid_id(&self.receipt.operation_id)
            || self.receipt.fingerprint.is_empty()
            || self.owner.is_empty()
            || self.recipients.iter().any(|r| r.epoch == 0)
        {
            return Err(Error::storage());
        }
        Ok(())
    }
}
fn decode(e: &Entry) -> Result<Envelope> {
    let v: Envelope = serde_json::from_slice(&e.fact.body).map_err(err)?;
    v.decision.validate()?;
    if v.decision.fact(e.fact.body.clone())? != e.fact {
        return Err(Error::storage());
    }
    Ok(v)
}
impl Records {
    pub(crate) fn new(store: &Store) -> Self {
        Self {
            state: RwLock::default(),
            policy: crate::records::retention::policy::Journal::new(store.is_ephemeral()),
            vault: Arc::new(objects::Vault::new(store)),
        }
    }
    pub(crate) fn fold(&self, entry: &Entry, writer: &Durable) -> Result<()> {
        if entry.fact.is_record_policy() {
            return self.policy.fold(entry, writer);
        }
        let v = decode(entry)?;
        if v.decision.tag(writer)? != v.seal {
            return Err(Error::storage());
        }
        self.install(entry.seq, v.decision, None)
    }
    fn install(&self, seq: i64, d: Decision, staged: Option<objects::Staged>) -> Result<()> {
        let mut s = self.state.write().map_err(err)?;
        let key = (d.uuid.clone(), d.receipt.operation_id.clone());
        if s.issued.contains_key(&key)
            || s.addressed.contains_key(&seq)
            || s.latest.get(&d.uuid).is_some_and(|prior| {
                prior.kind == RecordMutationKind::Delete
                    || prior.scope != d.scope
                    || prior.receipt.result.revision > d.expected.revision
                    || (prior.receipt.result.revision == d.expected.revision
                        && prior.receipt.result != d.expected)
            })
        {
            return Err(Error::storage());
        }
        if d.managed {
            self.vault.replace(
                &d.scope,
                &d.uuid,
                &d.expected,
                &d.receipt.result,
                d.object.clone(),
                staged,
            )?;
        }
        let value = Arc::new(d);
        *s.counts.entry(value.uuid.clone()).or_default() += 1;
        s.issued.insert(key, value.clone());
        s.latest.insert(value.uuid.clone(), value.clone());
        s.addressed.insert(seq, value);
        Ok(())
    }
}
pub(crate) fn count(c: &Connection, id: &str) -> Result<usize> {
    let Some(records) = installed(c) else {
        return Ok(0);
    };
    let s = records.state.read().map_err(err)?;
    Ok(s.counts.get(id).copied().unwrap_or(0))
}
pub(crate) fn tombstone(
    c: &Connection,
    scope: &RecordScope,
    id: &str,
) -> Result<Option<RecordMutationFact>> {
    let Some(records) = installed(c) else {
        return Ok(None);
    };
    let s = records.state.read().map_err(err)?;
    Ok(s.latest
        .get(id)
        .filter(|v| v.scope == *scope && v.kind == RecordMutationKind::Delete)
        .map(|v| v.receipt.clone()))
}
pub(in crate::records) fn original(
    c: &Connection,
    id: &str,
    operation: &str,
) -> Result<Option<Arc<Decision>>> {
    let Some(records) = installed(c) else {
        return Ok(None);
    };
    let s = records.state.read().map_err(err)?;
    Ok(s.issued.get(&(id.into(), operation.into())).cloned())
}
pub(crate) fn issued(c: &Connection, id: &str, operation: &str) -> Result<bool> {
    Ok(original(c, id, operation)?.is_some())
}
impl Store {
    pub fn check_record_entry(entry: &Entry) -> Result<()> {
        if entry.fact.is_record_policy() {
            return crate::records::retention::policy::check(entry);
        }
        decode(entry).map(|_| ())
    }
}

#[allow(clippy::too_many_arguments)]
pub(in crate::records) fn private(
    store: &Store,
    c: &Connection,
    scope: &RecordScope,
    id: &str,
    expected: RecordHandle,
    kind: RecordMutationKind,
    receipt: RecordMutationFact,
    next: Option<RecordBytes>,
    notify: bool,
) -> Result<()> {
    let authority = ReplayAuthority {
        administrative: true,
        correlation: receipt.operation_id.clone(),
        ..Default::default()
    };
    stage(
        store, c, scope, None, id, expected, kind, authority, receipt, next, notify,
    )
}
#[allow(clippy::too_many_arguments)]
pub(super) fn stage(
    store: &Store,
    c: &Connection,
    scope: &RecordScope,
    actor: Option<&Actor>,
    id: &str,
    expected: RecordHandle,
    kind: RecordMutationKind,
    authority: ReplayAuthority,
    receipt: RecordMutationFact,
    next: Option<RecordBytes>,
    notify: bool,
) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    let binding = owner.session_writer.get().ok_or_else(Error::storage)?;
    let records = binding.records.clone();
    let writer = binding.durable.upgrade().ok_or_else(Error::storage)?;
    let current = objects::current(c, id)?;
    let managed = current.is_some();
    let issuer = actor
        .map(|a| a.identity_id.clone())
        .or_else(|| current.map(|d| d.owner))
        .ok_or_else(Error::storage)?;
    let (tenant, principal, conversation) = objects::principal(c, scope, &issuer)?;
    let staged = next
        .map(|bytes| objects::stage_bytes(store, bytes))
        .transpose()?;
    let object = staged.as_ref().map(|s| s.object.clone());
    let members = if notify {
        crate::audience::source_members(
            c,
            &scope.conversation_id,
            ContentKind::Session,
            &scope.session_id,
        )?
    } else {
        vec![]
    };
    let mut q=c.prepare_cached("SELECT i.id,i.durable_principal_k,p.participant_id,p.membership_epoch FROM json_each(?1) a
        JOIN identities i ON i.id=a.value JOIN participants p ON p.identity_id=i.id AND p.tenant_id=i.tenant_id
        WHERE p.conversation_id=?2 AND p.active=1 AND i.revoked=0 ORDER BY i.durable_principal_k").map_err(err)?;
    let recipients = q
        .query_map(
            params![
                serde_json::to_string(&members).map_err(err)?,
                scope.conversation_id
            ],
            |r| {
                Ok(TargetEpoch {
                    identity: r.get(0)?,
                    principal: r.get(1)?,
                    participant: r.get(2)?,
                    epoch: r.get(3)?,
                })
            },
        )
        .map_err(err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(err)?;
    if recipients.len() != members.len() {
        return Err(Error::forbidden());
    }
    let revision = session_revision(c, &scope.session_id)?.unwrap_or(1);
    let decision = Decision {
        tenant,
        principal,
        conversation,
        scope: scope.clone(),
        uuid: id.into(),
        owner: issuer,
        public: actor.is_some(),
        managed,
        object,
        authority,
        kind,
        expected,
        receipt,
        revision,
        recipients,
    };
    decision.validate()?;
    let env = Envelope {
        seal: decision.tag(&writer)?,
        decision,
    };
    let fact = env.decision.fact(serde_json::to_vec(&env).map_err(err)?)?;
    store
        .authority_writer_boundary
        .record_notice(&scope.session_id, false)?;
    store.stage_application(fact, actor.map_or(i64::MAX, |a| a.expires_at), move |seq| {
        records.install(seq, env.decision, staged)
    })
}

pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
) -> Result<Option<JournalEvent>> {
    let records = installed(c).ok_or_else(Error::storage)?;
    let d = records
        .state
        .read()
        .map_err(err)?
        .addressed
        .get(&seq)
        .cloned()
        .ok_or_else(Error::storage)?;
    if member.conversation_id != d.scope.conversation_id
        || actor.identity_id != member.identity_id
        || !member.active
        || !d.recipients.iter().any(|m| {
            m.identity == actor.identity_id
                && m.epoch == member.membership_epoch
                && m.participant == member.participant_id
        })
    {
        return Ok(None);
    }
    let session_id = d.scope.session_id.clone();
    let (kind, value) = match d.kind {
        RecordMutationKind::Redact => (
            "record_ready",
            RecordAvailability::Ready {
                uuid: d.uuid.clone(),
                revision: d.receipt.result.revision,
                session_id: session_id.clone(),
            },
        ),
        RecordMutationKind::Delete => (
            "record_unavailable",
            RecordAvailability::Unavailable {
                session_id: session_id.clone(),
            },
        ),
    };
    if read::availability(c, actor, &member.conversation_id, &session_id)?.as_ref() != Some(&value)
    {
        return Ok(None);
    }
    let input = serde_json::to_vec(&(
        "record-notice/v1",
        &d.authority.correlation,
        seq,
        &member.participant_id,
        member.membership_epoch,
    ))
    .map_err(err)?;
    Ok(Some(JournalEvent {
        event_id: format!("evt_{}", hex::encode(Sha256::digest(input))),
        cursor: String::new(),
        source: EventSource {
            kind: "connect-record-mutation".into(),
            correlation_id: d.authority.correlation.clone(),
        },
        conversation_id: member.conversation_id.clone(),
        session_id: Some(session_id),
        connection_id: None,
        participant_id: None,
        operation_id: None,
        kind: kind.into(),
        revision: d.revision,
        observed_at: d.receipt.at.timestamp(),
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data: JournalData::Record(value),
    }))
}
