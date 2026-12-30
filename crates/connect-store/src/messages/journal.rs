//! Installation-scoped original commands, audience ceilings and receipt ranks.
//! Only the Store transaction can publish a new entry. Readers use the same
//! reducer on a cold open. No notification constitutes authority or evidence.
use super::*;
use crate::operations::receipts::Saved;
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{
        application_recovery, Delivery, Entry, Fact, Phase, SUBJECT_MESSAGE, SUBJECT_RECEIPT_STATE,
    },
    Durable, MovementTransaction,
};
use connect_protocol::{receipts::*, Operation, Outcome};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, RwLock},
};

mod command;
pub(crate) mod contact;
pub(crate) mod native;
pub(crate) mod providers;
mod task;
pub(crate) use task::{
    assign_reply, delivered, event_name, original_identities, protected_replies, protects_reply,
    received_answer, reply_count, reply_event, reply_list, reply_lookup, reply_receipt,
    reply_record, reply_source, Reply,
};
mod prefix;
pub(crate) use prefix::{read_message, reader_epochs};
mod read;
mod recall;
pub(crate) use recall::recall_page;
mod reports;
pub(crate) mod rule;
pub(crate) use reports::{older_page, receipt_sender, report_allowed};
#[cfg(test)]
mod tests;
pub(crate) use read::{
    event, history, history_bounds, inbox_event, inbox_positions, legacy_rank, preference,
    receipt_page, since_rank, HIDDEN_RECEIPT_SCAN,
};

type Appearance = (String, u64);
fn storage<T>(_: T) -> Error {
    Error::storage()
}
fn conflict() -> Error {
    Error::new("conflict", "Message or request identity is already in use")
}
fn appearance(m: &MemberView) -> Appearance {
    (m.participant_id.clone(), m.membership_epoch)
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Address {
    principal: i64,
    identity: String,
    participant: String,
    epoch: u64,
}
impl Address {
    fn matches(&self, m: &MemberView) -> bool {
        self.identity == m.identity_id
            && self.participant == m.participant_id
            && self.epoch == m.membership_epoch
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Transcript {
    root: String,
    session: String,
    candidate: String,
    delivery: String,
    audience: Vec<Address>,
}
impl Transcript {
    /// Exactly the original people, whatever their current appearances are.
    fn same_people(&self, people: &[MemberView]) -> bool {
        people.len() == self.audience.len()
            && self
                .audience
                .iter()
                .all(|a| people.iter().any(|m| m.identity_id == a.identity))
    }
}
/// A provider leg's report about one Session. The recipients are that
/// Session's original audience and can never widen on replay. It is not a
/// command, so it has no receipt and starts no provider job.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    session: String,
}
pub(crate) const OBSERVATION_LABELS: [&str; 3] =
    ["voice_transcript", "voice_outcome", "voice_context_status"];
impl Observation {
    /// A correction names its Session in full, which is longer than a journal
    /// request ID may be. The digest still binds the exact message.
    fn request(id: &str) -> String {
        format!("session_voice_{}", hex::encode(Sha256::digest(id)))
    }
    fn valid(&self, v: &Change, message: &MessageDraft) -> Result<bool> {
        let Some(id) = v.message.as_deref() else {
            return Ok(false);
        };
        let corrected = message.label.strip_suffix("_correction");
        let prefix = if corrected.is_some() {
            format!("voice-correction:{}:", self.session)
        } else {
            format!("voice:{}:", self.session)
        };
        Ok(!self.session.is_empty()
            && OBSERVATION_LABELS.contains(&corrected.unwrap_or(&message.label))
            && id.starts_with(&prefix)
            && v.id()? == Self::request(id)
            && matches!(&message.to, MessageAudience::Participants(_))
            && message.msg_id.as_deref() == Some(id)
            && !message.body.is_empty()
            && message.attachments.is_empty()
            && message.in_reply_to_msg.is_none()
            && v.native_record.is_none()
            && v.transcript.is_none()
            && v.jobs.is_empty()
            && v.task.is_none()
            && v.reply.is_none()
            && v.incoming.is_none()
            && v.settlement.is_none())
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_record: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transcript: Option<Transcript>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    observation: Option<Observation>,
    tenant: i64,
    tenant_name: String,
    conversation: i64,
    actor: Address,
    operation: Operation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task: Option<crate::artifact_links::TaskLinkContext>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reply: Option<Reply>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    jobs: Vec<providers::Intent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    settlement: Option<providers::Progress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    incoming: Option<providers::Incoming>,
    recipients: Vec<Address>,
    // A generated name belongs to the receipt even if absent in the input.
    message: Option<String>,
    /// Older and provider-originated messages have their own immutable
    /// audience. No provider delivery outcome is copied onto a native lane.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external: Option<reports::External>,
    legacy_anchor: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ordinary_anchor: Option<i64>,
    at: i64,
    receipt: Option<DeliveryState>,
    publish: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    change: Change,
    seal: [u8; 32],
}

#[derive(Default)]
struct State {
    high: i64,
    replies: task::Replies,
    routes: providers::Routes,
    positions: recall::Positions,
    // Private transcripts by each original recipient's appearance. Only a
    // person's own view and a consultation of the same people read these.
    private_positions: recall::Positions,
    deliveries: u64,
    originals: HashMap<(String, String), Arc<Change>>,
    public: BTreeMap<i64, Arc<Change>>,
    // Per-recipient journal positions only. Bodies and audience epochs stay
    // on the one signed change, both on live publication and at recovery.
    addressed: HashMap<String, Vec<i64>>,
    messages: HashMap<String, (i64, Arc<Change>)>,
    // At installation the retired message writer has no further authority.
    // Imported bodies remain separate from locally signed commands.
    historical: HashMap<String, prefix::Imported>,
    unaddressed: std::collections::HashSet<String>,
    historical_high: i64,
    historical_rooms: HashMap<String, BTreeMap<i64, String>>,
    history: HashMap<String, BTreeMap<i64, Arc<Change>>>,
    last_activity: HashMap<String, i64>,
    context: HashMap<String, i64>,
    anchors: Vec<i64>,
    preferences: HashMap<Appearance, (bool, bool)>,
    ranks: HashMap<(String, Appearance), RecipientReceipt>,
    delivered: HashMap<(String, Appearance), i64>,
}
#[derive(Default)]
pub(crate) struct Index(RwLock<State>);

pub(crate) fn last_activity(c: &Connection, cid: &str) -> Result<Option<i64>> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    Ok(state.last_activity.get(cid).copied())
}
pub(crate) fn index(c: &Connection) -> Option<Arc<Index>> {
    let owner = crate::authority_facts::active_owner(c)?;
    let result = owner.session_writer.get()?.messages.clone();
    crate::authority_facts::used_process_state();
    Some(result)
}
fn canonical(operation: &Operation) -> Result<[u8; 32]> {
    let mut value =
        crate::artifact_links::canonical_intent(serde_json::to_value(operation).map_err(storage)?);
    value
        .as_object_mut()
        .ok_or_else(Error::storage)?
        .remove("request_id");
    Ok(Sha256::digest(crate::provisioning::canonical_json(&value)?.as_bytes()).into())
}
impl crate::operations::application::ControlReceipt for Change {
    fn materialize(&self) -> Result<Saved> {
        self.saved()
    }
    fn causal_event(&self) -> Result<Option<String>> {
        let Some(message) = self.message.as_deref() else {
            return Ok(None);
        };
        if !self.publish || !self.recipients.contains(&self.actor) {
            return Ok(None);
        }
        event_name(
            self.cid()?,
            message,
            &self.actor.participant,
            self.actor.epoch,
        )
        .map(Some)
    }
}
impl Change {
    fn cid(&self) -> Result<&str> {
        self.operation.conversation_id().ok_or_else(Error::storage)
    }
    fn id(&self) -> Result<&str> {
        self.operation.request_id().ok_or_else(Error::storage)
    }
    /// The public journal category of a message fact.
    fn event_kind(&self) -> &str {
        match &self.operation {
            _ if self.transcript.is_some() => "voice_transcript",
            Operation::Send { message, .. } if self.observation.is_some() => &message.label,
            _ => "message",
        }
    }
    fn kind(&self) -> i64 {
        if matches!(self.operation, Operation::Send { .. }) {
            SUBJECT_MESSAGE
        } else {
            SUBJECT_RECEIPT_STATE
        }
    }
    fn key(&self) -> Result<(String, String)> {
        Ok((self.actor.identity.clone(), self.id()?.into()))
    }
    fn message(&self) -> Result<Message> {
        let Operation::Send { message: d, .. } = &self.operation else {
            return Err(Error::storage());
        };
        Ok(Message {
            id: self.message.clone().ok_or_else(Error::storage)?,
            conversation_id: self.cid()?.into(),
            sender: self.actor.identity.clone(),
            sender_participant_id: Some(self.actor.participant.clone()),
            body: d.body.clone(),
            content_type: d.content_type.clone(),
            body_encoding: d.body_encoding.clone(),
            attachments: d.attachments.clone(),
            label: d.label.clone(),
            in_reply_to_msg: d.in_reply_to_msg.clone(),
            accepted_at: Some(self.at),
            audience: self
                .recipients
                .iter()
                .map(|r| MessageRecipient {
                    participant_id: r.participant.clone(),
                    membership_epoch: r.epoch,
                })
                .collect(),
        })
    }
    fn acknowledgement(&self) -> Result<RecipientReceipt> {
        let Operation::MessageReceipt { message_id, .. } = &self.operation else {
            return Err(Error::storage());
        };
        Ok(RecipientReceipt {
            conversation_id: self.cid()?.into(),
            message_id: message_id.clone(),
            participant_id: self.actor.participant.clone(),
            membership_epoch: self.actor.epoch,
            channel: "native".into(),
            delivery_id: self.actor.participant.clone(),
            state: self.receipt.ok_or_else(Error::storage)?,
            provenance: "client_reported".into(),
            observed_at: self.at,
        })
    }
    fn outcome(&self) -> Result<Outcome> {
        let cid = self.cid()?.to_owned();
        let participant_id = self.actor.participant.clone();
        let membership_epoch = self.actor.epoch;
        Ok(match &self.operation {
            Operation::Send { .. } => Outcome::Accepted {
                // A task's send keeps its receipt inside the task facade. Its
                // wire name is not a core operation the caller may query.
                receipt: match self.task {
                    Some(_) => None,
                    None => Some(connect_protocol::transitions::MutationReceipt::committed(
                        self.id()?.to_owned(),
                        cid.clone(),
                    )),
                },
                message_id: self.message.clone().ok_or_else(Error::storage)?,
                request_id: self.id()?.into(),
                conversation_id: cid,
            },
            Operation::MessageReceipt { message_id, .. } => {
                Outcome::ReceiptAcknowledged(ReceiptAcknowledgement {
                    conversation_id: cid,
                    participant_id,
                    membership_epoch,
                    message_id: message_id.clone(),
                    recorded: self.receipt,
                })
            }
            Operation::ReceiptPreferencesSet { delivery, read, .. } => {
                Outcome::ReceiptPreferences(ReceiptPreferences {
                    conversation_id: cid,
                    participant_id,
                    membership_epoch,
                    delivery: *delivery,
                    read: *read,
                })
            }
            _ => return Err(Error::storage()),
        })
    }
    fn saved(&self) -> Result<Saved> {
        Ok(Saved {
            digest: hex::encode(canonical(&self.operation)?),
            operation: self.operation.clone(),
            resources: self.recipients.iter().map(|m| m.identity.clone()).collect(),
            result: self.outcome(),
            task_id: self.task.as_ref().map(|v| v.task_id.clone()),
            grant_id: self.task.as_ref().and_then(|v| v.grant_id.clone()),
            conversation_id: Some(self.cid()?.into()),
            participant: Some((self.actor.participant.clone(), self.actor.epoch)),
            authority: "member".into(),
        })
    }
    fn seal(&self, writer: &Durable) -> Result<[u8; 32]> {
        let bytes = serde_json::to_vec(&("addressed-message/v1", self)).map_err(storage)?;
        Ok(writer
            .ids()
            .close_witness(&writer.installation_id(), &bytes))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let mut deliveries: Vec<_> = self
            .recipients
            .iter()
            .filter(|_| self.publish)
            .map(|r| Delivery {
                recipient_k: r.principal,
                membership_epoch: Some(r.epoch as i64),
                projection: 1,
            })
            .collect();
        deliveries.sort_by_key(|d| d.recipient_k);
        Ok(Fact {
            tenant_k: self.tenant,
            conversation_k: Some(self.conversation),
            session_k: None,
            subject_kind: self.kind(),
            subject_k: session_address(
                self.tenant,
                self.actor.principal,
                self.native_record.as_deref().unwrap_or(self.id()?),
            ),
            revision: Some(1),
            actor_k: self.actor.principal,
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: self.id()?.into(),
                digest: canonical(&self.operation)?,
            },
            body,
            deliveries,
        })
    }
}
impl Store {
    /// Check a row selected independently by a server fixture against the
    /// bound writer. Rebuild its exact digest, headers and delivery set without
    /// replaying anything into the live indexes or exposing installation keys.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn verify_sdk_original_for_test(&self, seq: i64, body: &[u8]) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let writer = owner
            .session_writer
            .get()
            .and_then(|binding| binding.durable.upgrade())
            .ok_or_else(Error::storage)?;
        let connection = self.connection()?;
        let after = seq.checked_sub(1).ok_or_else(Error::storage)?;
        let entry = application_recovery(&connection, after)
            .map_err(storage)?
            .into_iter()
            .next()
            .filter(|entry| entry.seq == seq && entry.fact.body.as_slice() == body)
            .ok_or_else(Error::storage)?;
        match entry.fact.subject_kind {
            SUBJECT_MESSAGE => {
                Self::check_message_entry(&entry)?;
                let env: Envelope = serde_json::from_slice(body).map_err(storage)?;
                if env.change.seal(&writer)? != env.seal {
                    return Err(Error::storage());
                }
            }
            connect_durable::session_journal::SUBJECT_PROVISIONING => {
                crate::provisioning::journal::grants(&entry, &writer)?;
            }
            _ => return Err(Error::storage()),
        }
        Ok(())
    }

    pub fn check_message_entry(entry: &Entry) -> Result<()> {
        let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
        if env.change.fact(entry.fact.body.clone())? != entry.fact {
            return Err(Error::storage());
        }
        Ok(())
    }
}
#[cfg(test)]
impl Index {
    /// Stored originals, and every person an original was addressed to or from.
    pub(crate) fn stored_for_test(&self) -> (u64, u64) {
        let state = self.0.read().unwrap();
        let people = state.messages.values().map(|(_, change)| {
            std::iter::once(&change.actor)
                .chain(&change.recipients)
                .map(|a| (a.participant.clone(), a.epoch))
                .collect::<std::collections::BTreeSet<_>>()
                .len() as u64
        });
        (state.messages.len() as u64, people.sum())
    }
}
impl Index {
    pub(crate) fn recover(
        c: &Connection,
        writer: &Durable,
        work: &crate::tasks::journal::Work,
        originals: &crate::operations::application::Originals,
        records: &crate::records::mutations::journal::Records,
        effects: &crate::tasks::EffectIndex,
        grants: &crate::tasks::grants::journal::Index,
        voice: &crate::transitions::provider_sessions::journal::Index,
    ) -> Result<Arc<Self>> {
        let mut state = State::default();
        let mut sms = voice.take_sms_links()?;
        state.restore_history(c)?;
        state.routes.restore_history(c)?;
        state.bootstrap_reports(c)?;
        state.replies.restore_pending(c)?;
        // An invoking task publishes its effect before the receiving task's
        // reply events. Retain this order even across recovery page boundaries.
        let mut reply: Option<(i64, Change)> = None;
        let mut enrollment = crate::enrollment::journal::Replay::default();
        let mut required_effect = None;
        let mut cursor = 0;
        loop {
            let page = application_recovery(c, cursor).map_err(storage)?;
            if page.is_empty() {
                break;
            }
            for entry in page {
                cursor = entry.seq;
                if let Some(expected) = required_effect.take() {
                    if cursor != expected
                        || entry.fact.subject_kind != 32
                        || !crate::tasks::effect_journal::nested(&entry)?
                    {
                        return Err(Error::storage());
                    }
                }
                if let Some((prior, change)) = reply.take() {
                    let nested = entry.fact.subject_kind == 32
                        && prior.checked_add(1) == Some(cursor)
                        && crate::tasks::effect_journal::nested(&entry)?;
                    if nested {
                        effects.fold(c, writer, entry.clone(), work)?;
                    }
                    state.install_extras(&change, effects, work)?;
                    state.apply(prior, change, originals)?;
                    if nested {
                        continue;
                    }
                }
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_CREDENTIAL_GRANT
                {
                    crate::identity::grants::recover(&originals, writer, &entry)?;
                    continue;
                }
                if entry.fact.subject_kind == 35 {
                    state.routes.fold(writer, &entry)?;
                    continue;
                }
                if entry.fact.subject_kind == 36 {
                    state.replies.fold(writer, &entry, effects, work)?;
                    continue;
                }
                if entry.fact.subject_kind == 32 {
                    effects.fold(c, writer, entry, work)?;
                    continue;
                }
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_RECORD_OBJECT
                {
                    records.vault.fold(&entry, writer)?;
                    continue;
                }
                if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_RECORD {
                    records.fold(&entry, writer)?;
                    continue;
                }
                if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_PROVISIONING
                {
                    if !enrollment.fold(writer, &entry, originals)? {
                        crate::provisioning::journal::fold(writer, &entry, originals)?;
                    }
                    continue;
                }
                if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_TASK_GRANT {
                    grants.fold(writer, &entry)?;
                    continue;
                }
                if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_WORK {
                    work.fold(writer, entry, effects)?;
                    continue;
                }
                if !matches!(
                    entry.fact.subject_kind,
                    SUBJECT_MESSAGE | SUBJECT_RECEIPT_STATE
                ) {
                    return Err(Error::storage());
                }
                let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
                if env.change.seal(writer)? != env.seal
                    || env.change.fact(entry.fact.body.clone())? != entry.fact
                {
                    return Err(Error::storage());
                }
                if let Some(source) = &env.change.external {
                    source.verify(c)?;
                }
                let report = state.check(&env.change)?;
                rule::restore(&entry, &env.change, report)?;
                let incoming_sms = env.change.incoming.as_ref().is_some_and(|r| r.sms_contact);
                if let Some((digest, id, tenant)) = sms.remove(&cursor) {
                    if !incoming_sms
                        || tenant != env.change.tenant
                        || digest != <[u8; 32]>::from(Sha256::digest(&entry.fact.body))
                    {
                        return Err(Error::storage());
                    }
                    contact::validate(&env.change, &voice.sms_hold(&id)?)?;
                } else if incoming_sms {
                    return Err(Error::storage());
                }
                if env.change.task.is_some() {
                    required_effect = Some(cursor.checked_add(1).ok_or_else(Error::storage)?);
                }
                if env.change.reply.is_some() {
                    reply = Some((cursor, env.change));
                    continue;
                }
                state.install_extras(&env.change, effects, work)?;
                state.apply(cursor, env.change, originals)?;
            }
        }
        enrollment.finish()?;
        if required_effect.is_some() || !sms.is_empty() {
            return Err(Error::storage());
        }
        if let Some((last, change)) = reply {
            state.install_extras(&change, effects, work)?;
            state.apply(last, change, originals)?;
        }
        state.routes.recover_stops(&originals.routing)?;
        Ok(Arc::new(Self(RwLock::new(state))))
    }

    /// Fold the immutable bodies to restore the installation's byte budget.
    /// Each later commit debits that budget directly.
    pub(crate) fn body_bytes(&self) -> Result<u64> {
        let state = self.0.read().map_err(storage)?;
        state
            .messages
            .values()
            .try_fold(0u64, |sum, (_, change)| {
                sum.checked_add(change.body_bytes())
            })
            .ok_or_else(Error::storage)
    }
}
impl Change {
    /// Bytes this fact adds to message storage.
    fn body_bytes(&self) -> u64 {
        match &self.operation {
            Operation::Send { message, .. } => message.body.len() as u64,
            _ => 0,
        }
    }
}
impl State {
    fn flags(&self, key: &Appearance) -> (bool, bool) {
        self.preferences.get(key).copied().unwrap_or((true, false))
    }
    // Recovery must reproduce both the private answer and the public effect.
    fn check(&self, v: &Change) -> Result<Option<rule::Report>> {
        let report = self.check_candidate(v)?;
        if report
            .as_ref()
            .is_some_and(|r| r.result() != (v.receipt, v.publish))
        {
            return Err(Error::forbidden());
        }
        Ok(report)
    }
    fn check_candidate(&self, v: &Change) -> Result<Option<rule::Report>> {
        if self.originals.contains_key(&v.key()?) {
            return Err(conflict());
        }
        if v.actor.epoch == 0
            || v.actor.principal <= 0
            || v.at <= 0
            || v.recipients
                .iter()
                .any(|d| d.epoch == 0 || d.principal <= 0)
        {
            return Err(Error::storage());
        }
        if v.ordinary_anchor.is_some_and(|n| n < 0) {
            return Err(Error::storage());
        }
        if let Some(record) = &v.native_record {
            if !record.starts_with("opr_")
                || v.id()? != format!("native_data_{record}")
                || !matches!(&v.operation,Operation::Send { message,.. } if matches!(&message.to, MessageAudience::Participants(_))
                    && message.msg_id.is_some() && message.attachments.is_empty() && message.in_reply_to_msg.is_none())
                || v.transcript.is_some()
                || v.incoming.is_some()
                || v.task.is_some()
                || v.reply.is_some()
                || v.settlement.is_some()
                || !v.jobs.is_empty()
            {
                return Err(Error::storage());
            }
        }
        if !matches!(v.operation, Operation::Send { .. })
            && (v.transcript.is_some()
                || v.observation.is_some()
                || v.ordinary_anchor.is_some()
                || v.task.is_some()
                || v.reply.is_some()
                || v.incoming.is_some()
                || !v.jobs.is_empty()
                || v.settlement.is_some())
        {
            return Err(Error::storage());
        }
        match &v.operation {
            Operation::Send { message, .. } => {
                if let Some(o) = &v.observation {
                    if !o.valid(v, message)? {
                        return Err(Error::storage());
                    }
                }
                if let Some(t) = &v.transcript {
                    if t.root.is_empty()
                        || t.session.is_empty()
                        || t.candidate.is_empty()
                        || t.delivery.is_empty()
                        || t.audience.len() != 2
                        || t.audience != v.recipients
                        || !matches!(&message.to,MessageAudience::Participants(ids) if ids.len()==2)
                        || message.label != "voice_transcript"
                        || message.body.is_empty()
                        || message.content_type != "text/plain"
                        || !message.attachments.is_empty()
                        || message.in_reply_to_msg.is_some()
                        || !v.jobs.is_empty()
                        || v.task.is_some()
                        || v.reply.is_some()
                        || v.incoming.is_some()
                        || v.settlement.is_some()
                        || !v.id()?.starts_with("private_voice_")
                        || !v
                            .message
                            .as_deref()
                            .is_some_and(|id| id.starts_with("pmsg_"))
                    {
                        return Err(Error::storage());
                    }
                }
                self.routes.validate(v)?;
                if let MessageAudience::Participants(ids) = &message.to {
                    let mut expected = ids.clone();
                    expected.push(v.actor.participant.clone());
                    expected.sort_unstable();
                    expected.dedup();
                    if expected
                        .iter()
                        .ne(v.recipients.iter().map(|r| &r.participant))
                    {
                        return Err(Error::storage());
                    }
                }
                if let Some(reply) = &v.reply {
                    self.replies.validate(reply, Some(v))?;
                }
                let id = v.message.as_ref().ok_or_else(Error::storage)?;
                if self.historical.contains_key(id)
                    || self.unaddressed.contains(id)
                    || self.messages.contains_key(id)
                    || message.msg_id.as_ref().is_some_and(|s| s != id)
                    || v.legacy_anchor < self.anchors.last().copied().unwrap_or(0)
                {
                    return Err(conflict());
                }
                if v.external.is_some()
                    || v.receipt.is_some()
                    || !v.publish
                    || !v.recipients.iter().any(|r| {
                        r.identity == v.actor.identity
                            && r.epoch == v.actor.epoch
                            && r.principal == v.actor.principal
                            && r.participant == v.actor.participant
                    })
                    || !v
                        .recipients
                        .windows(2)
                        .all(|p| p[0].participant < p[1].participant)
                {
                    return Err(Error::storage());
                }
            }
            Operation::MessageReceipt {
                message_id, state, ..
            } => {
                return self.report(v, message_id, *state).map(Some);
            }
            Operation::ReceiptPreferencesSet { .. }
                if !v.publish
                    && v.receipt.is_none()
                    && v.recipients.is_empty()
                    && v.external.is_none()
                    && v.message.is_none()
                    && v.legacy_anchor == 0 =>
            {
                ()
            }
            _ => return Err(Error::storage()),
        }
        Ok(None)
    }
    fn install_extras(
        &mut self,
        v: &Change,
        effects: &crate::tasks::EffectIndex,
        work: &crate::tasks::journal::Work,
    ) -> Result<()> {
        if let Some(reply) = &v.reply {
            self.replies.install(reply.clone(), effects, work)?;
        }
        Ok(())
    }
    fn apply(
        &mut self,
        seq: i64,
        change: Change,
        originals: &crate::operations::application::Originals,
    ) -> Result<()> {
        if seq <= self.high {
            return Err(Error::storage());
        }
        let v = Arc::new(change);
        let key = (v.actor.participant.clone(), v.actor.epoch);
        let cid = v.cid()?.to_owned();
        match &v.operation {
            Operation::Send { .. } => {
                self.anchors.push(v.legacy_anchor);
                let rank = v
                    .legacy_anchor
                    .checked_add(self.anchors.len() as i64)
                    .ok_or_else(Error::storage)?;
                self.routes.install(seq, &v)?;
                self.replies.address(&v)?;
                if v.transcript.is_some() {
                    self.private_positions.install(&cid, &v, seq);
                } else {
                    self.positions.install(&cid, &v, seq);
                }
                let position = seq
                    .checked_add(v.ordinary_anchor.unwrap_or(0))
                    .ok_or_else(Error::storage)?;
                self.context
                    .insert(v.message.clone().ok_or_else(Error::storage)?, position);
                let last = self.last_activity.entry(cid.clone()).or_default();
                *last = (*last).max(v.at);
                self.history.entry(cid).or_default().insert(rank, v.clone());
                self.messages.insert(
                    v.message.clone().ok_or_else(Error::storage)?,
                    (rank, v.clone()),
                );
            }
            Operation::ReceiptPreferencesSet { delivery, read, .. } => {
                self.preferences.insert(key, (*delivery, *read));
            }
            Operation::MessageReceipt { message_id, .. } if v.publish => {
                self.delivered
                    .entry((message_id.clone(), key.clone()))
                    .or_insert(v.at);
                self.ranks
                    .insert((message_id.clone(), key), v.acknowledgement()?);
            }
            _ => (),
        }
        if v.publish {
            self.deliveries += v.recipients.len() as u64;
            for recipient in &v.recipients {
                self.addressed
                    .entry(recipient.identity.clone())
                    .or_default()
                    .push(seq);
            }
            self.public.insert(seq, v.clone());
        }
        if v.native_record.is_none()
            && v.transcript.is_none()
            && v.observation.is_none()
            && v.task.is_none()
            && v.reply.is_none()
            && v.settlement.is_none()
            && v.incoming.is_none()
        {
            originals.install(crate::operations::application::Original {
                tenant: v.tenant_name.clone(),
                owner: v.actor.identity.clone(),
                id: v.id()?.into(),
                // A receipt identifies its command. Its permission can be
                // shared by several commands, including reads and preferences.
                command: v.operation.name().into(),
                digest: hex::encode(canonical(&v.operation)?),
                conversation: Some(v.cid()?.into()),
                at: v.at,
                receipt: Some(v.clone()),
                result: None,
            })?;
        }
        self.high = seq;
        if v.native_record.is_none() {
            self.originals.insert(v.key()?, v);
        }
        Ok(())
    }
}
/// Source authority is bound to the signed command and its addressed epochs.
/// A user-chosen `voice_*` label does not turn an ordinary Send into a
/// provider observation. This path never materializes the message body.
pub(crate) fn message_source(
    c: &Connection,
    cid: &str,
    id: &str,
    kind: ContentKind,
    member: Option<&MemberView>,
) -> Result<Option<(String, bool)>> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    let Some((_, v)) = state.messages.get(id) else {
        return Ok(state
            .historical
            .get(id)
            .filter(|item| kind == ContentKind::Message && item.value.conversation_id == cid)
            .map(|item| {
                (
                    item.value.sender.clone(),
                    member.is_some_and(|m| item.matches(m)),
                )
            }));
    };
    if v.cid()? != cid {
        return Ok(None);
    }
    let Operation::Send { message, .. } = &v.operation else {
        return Err(Error::storage());
    };
    let transcript = matches!(
        message.label.as_str(),
        "voice_transcript" | "voice_transcript_correction"
    );
    let matches = match kind {
        ContentKind::Message => true,
        ContentKind::Transcript => v.observation.is_some() && transcript,
        ContentKind::Observation => v.observation.is_some() && !transcript,
        _ => false,
    };
    Ok(matches.then(|| {
        (
            v.actor.identity.clone(),
            member.is_some_and(|m| v.recipients.iter().any(|a| a.matches(m))),
        )
    }))
}
/// A private transcript stays with the people it was recorded for. `people`
/// is the pair of the consultation that would read it. An explicit history
/// grant to anyone else cannot give a provider a broader export scope. The
/// caller proves that each of these people may still read the message.
pub(crate) fn exportable(
    c: &Connection,
    cid: &str,
    id: &str,
    people: Option<&[MemberView]>,
) -> Result<bool> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    let Some((_, v)) = state.messages.get(id) else {
        return Ok(false);
    };
    Ok(v.cid()? == cid
        && v.transcript
            .as_ref()
            .is_none_or(|t| people.is_some_and(|people| t.same_people(people))))
}

/// Whether this message is one line of a private consultation.
pub(crate) fn private_transcript(c: &Connection, id: &str) -> Result<bool> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    Ok(state
        .messages
        .get(id)
        .is_some_and(|(_, v)| v.transcript.is_some()))
}

pub(crate) fn lookup(c: &Connection, cid: &str, id: &str) -> Result<Option<(i64, Message)>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let s = index.0.read().map_err(storage)?;
    let Some((rank, v)) = s.messages.get(id) else {
        return Ok(None);
    };
    if v.cid()? != cid {
        return Err(Error::forbidden());
    }
    Ok(Some((*rank, v.message()?)))
}
pub(crate) fn saved(c: &Connection, owner: &str, id: &str) -> Result<Option<Saved>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let s = index.0.read().map_err(storage)?;
    s.originals
        .get(&(owner.into(), id.into()))
        .filter(|v| v.transcript.is_none() && v.observation.is_none())
        .map(|v| v.saved())
        .transpose()
}
