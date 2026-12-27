//! A signed native command belongs to the installation, never to the SQL
//! connection that happened to admit it. Replay uses the same reducer as the
//! live writer. Only a newly committed dispatch produces a physical lease.
use super::*;
use crate::runtime_membership::topology::attempts::commands;
use crate::{InstallationOwnership, OperationStateChange};
use connect_durable::{
    session_journal::{Delivery, Entry, Fact, Phase, SUBJECT_NATIVE_COMMAND},
    MovementTransaction,
};
use connect_protocol::transitions::{EffectState, IdempotencyMode, OperationEffect};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, RwLock, Weak},
};
mod bridge;
mod event;
pub(crate) use event::event;
mod decision;
pub(crate) use bridge::{install, register};
pub(super) use decision::Decision;
pub(crate) mod epochs;
mod handoff;
pub(crate) mod imported;
pub(super) use handoff::confirms_handoff_leg;
pub(crate) use handoff::consultation_leg;
mod media;
pub(crate) mod parent;
mod progress;
pub(crate) mod writes;
pub(super) use parent::resources;
#[cfg(test)]
mod tests;
pub(super) use media::Media;
type Seal = Hmac<Sha256>;
fn err<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Admission {
    pub tenant: String,
    pub issuer: String,
    pub operation: String,
    pub command: String,
    pub session: String,
    pub conversation: String,
    pub connection: String,
    pub participant: String,
    pub epoch: u64,
    pub generation: u64,
    pub expected: Option<u64>,
    pub digest: String,
    pub intent: String,
    pub credential: String,
    pub key: String,
    pub device: String,
    pub runtime: String,
    pub source_expires: i64,
    pub expires: i64,
    pub resources: Vec<String>,
    pub source: Source,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub(super) enum Source {
    Offer {
        preparation: String,
        endpoint: String,
        core: String,
    },
    Refused {
        preparation: String,
        problem: Value,
    },
    Stream {
        parent: String,
        core: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data: Option<Box<Data>>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Data {
    pub message: String,
    pub revision: u64,
    pub members: Vec<connect_protocol::membership::MemberView>,
    pub history_digest: [u8; 32],
}

impl Admission {
    pub(super) fn data(&self) -> Option<&Data> {
        match &self.source {
            Source::Stream { data, .. } => data.as_deref(),
            _ => None,
        }
    }
    fn validate_data(&self) -> Result<()> {
        let Some(data) = self.data() else {
            return if matches!(self.command.as_str(), "message.send" | "dtmf.send") {
                Err(conflict())
            } else {
                Ok(())
            };
        };
        let wire: connect_protocol::native_streams::Intent =
            serde_json::from_str(&self.intent).map_err(err)?;
        wire.validate()?;
        let message = connect_protocol::native_data::message(&wire.payload)?;
        let exact = digest(&serde_json::to_value(&wire).map_err(err)?)?.0;
        if self.command != "message.send"
            || wire.command != connect_protocol::native_streams::Command::Data
            || wire.operation_id != self.operation
            || wire.conversation_id != self.conversation
            || wire.session_id != self.session
            || wire.connection_id != self.connection
            || wire.expected_revision != self.expected
            || self.expected.is_some_and(|v| v != data.revision)
            || self.digest != exact
            || data.message != message.message_id
            || data.members.is_empty()
            || data.members.len() > 256
            || data.members.iter().any(|m| {
                !m.active || m.membership_epoch == 0 || m.conversation_id != self.conversation
            })
            || data
                .members
                .windows(2)
                .any(|w| w[0].participant_id >= w[1].participant_id)
            || message.recipients.is_some_and(|mut p| {
                p.sort_unstable();
                p.iter().ne(data.members.iter().map(|m| &m.participant_id))
            })
        {
            return Err(conflict());
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Dispatch {
    pub attempt: String,
    pub effect: String,
    pub runtime: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub(super) enum Change {
    Admit {
        admission: Box<Admission>,
        dispatch: Option<Dispatch>,
        problem: Option<Value>,
    },
    Begin(Dispatch),
    Finish {
        state: OperationState,
        effect: Option<String>,
        problem: Option<Value>,
        result: Option<Value>,
    },
    Retire {
        effect: String,
    },
    Cancel(Decision),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Mutation {
    record: String,
    tenant: i64,
    actor: i64,
    room: i64,
    epoch: u64,
    ordinal: u64,
    previous: Option<[u8; 32]>,
    at: i64,
    name: String,
    change: Change,
    media: Option<Media>,
    audience: Vec<Delivery>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    data: Mutation,
    seal: [u8; 32],
}

#[derive(Clone)]
pub(super) struct Command {
    pub base: Arc<Admission>,
    purpose: media::Purpose,
    pub record: OperationRecord,
    pub dispatch: Option<Dispatch>,
    pub retired: bool,
    n: u64,
    scope: (i64, i64, i64),
    pub audience: Vec<Delivery>,
    seal: [u8; 32],
    first: i64,
    decision: Option<rows::Saved>,
}

pub(crate) struct Index {
    signer: Seal,
    entries: RwLock<State>,
    rotations: RwLock<epochs::Rotations>,
    progress: Arc<progress::Releases>,
}
#[derive(Default)]
struct State {
    writes: writes::Book,
    records: HashMap<String, Arc<Command>>,
    names: HashMap<(String, String, String), String>,
    decisions: HashMap<String, (String, rows::Saved)>,
    preparations: HashMap<String, String>,
    active: HashMap<String, String>,
    media: HashMap<String, Arc<Media>>,
    // Successful preparations retain their name even after slot release.
    // Count the latest state per connection, never the number of events.
    inactive: usize,
    prior: imported::Slots,
    media_sequence: HashMap<String, i64>,
}

impl Mutation {
    fn sign(&self, seal: &Seal) -> Result<[u8; 32]> {
        let mut mac = seal.clone();
        mac.update(&serde_json::to_vec(&("native_command/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }
    fn event(&self) -> String {
        format!(
            "native_command_{}_{}",
            hex::encode(Sha256::digest(self.record.as_bytes())),
            self.ordinal
        )
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        if self.ordinal == 0
            || self.ordinal >= 9_007_199_254_740_991
            || self.tenant <= 0
            || self.actor <= 0
            || self.room <= 0
            || self.epoch == 0
            || self.at <= 0
            || self.name
                != match &self.change {
                    Change::Admit { admission, .. } => admission.operation.clone(),
                    Change::Cancel(d) => d.operation.clone(),
                    _ => self.event(),
                }
        {
            return Err(Error::storage());
        }
        let mut deliveries = vec![Delivery {
            recipient_k: self.actor,
            membership_epoch: Some(self.epoch.try_into().map_err(err)?),
            projection: 1,
        }];
        if let Some(media) = &self.media {
            if !media.audience.is_empty() {
                deliveries = media.audience.clone();
                if !deliveries.iter().any(|d| {
                    d.recipient_k == self.actor
                        && d.membership_epoch == i64::try_from(self.epoch).ok()
                }) {
                    return Err(Error::storage());
                }
            }
        }
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.room),
            session_k: None,
            subject_kind: SUBJECT_NATIVE_COMMAND,
            subject_k: connect_durable::movement_ledger::session_address(
                self.tenant,
                self.actor,
                &self.record,
            ),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            revision: Some(self.ordinal as i64),
            phase: Phase::Immediate {
                mutation_id: self.name.clone(),
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries,
        })
    }
}

fn decode(entry: &Entry) -> Result<Signed> {
    let signed: Signed = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if signed.data.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(signed)
}
impl Store {
    pub fn check_native_command(entry: &Entry) -> Result<()> {
        decode(entry).map(|_| ())
    }
}

impl Command {
    pub(super) fn requires_handoff(&self) -> bool {
        matches!(self.purpose, media::Purpose::Handoff)
    }

    // Protect the first cancellation, the once-only begin and either
    // uncertainty plus settlement or a ready fanout followed by retirement.
    fn held(&self) -> (u64, u64) {
        let fanout = self.audience.len().max(1) as u64;
        if self.retired {
            return (0, 0);
        }
        if self.record.state.terminal() {
            return if self.record.state == OperationState::Completed
                && matches!(self.base.source, Source::Offer { .. })
            {
                (fanout, 0)
            } else {
                (0, 0)
            };
        }
        let cancel = u64::from(!self.record.cancel_requested);
        let start = u64::from(self.record.state == OperationState::Accepted);
        let final_delivery = if self.record.state == OperationState::Unknown {
            fanout
        } else {
            fanout * 2
        };
        (start + cancel + final_delivery, cancel)
    }
    fn dispatch(&mut self, step: &Dispatch, at: i64) -> Result<()> {
        if self.dispatch.is_some()
            || self.record.state != OperationState::Accepted
            || step.runtime != self.base.runtime
            || step.effect.is_empty()
            || step.attempt.is_empty()
            || self.base.expires <= at
            || self.record.cancel_requested
        {
            return Err(conflict());
        }
        let provider = match &self.base.source {
            Source::Offer { .. } => "native-media",
            Source::Stream { .. } => "native-stream",
            Source::Refused { .. } => return Err(conflict()),
        };
        self.record.effects.push(OperationEffect {
            id: step.effect.clone(),
            provider: provider.into(),
            correlation_key: self.record.record_id.clone(),
            idempotency: IdempotencyMode::None,
            state: EffectState::Submitting,
            attempt: 1,
            submission_generation: 1,
            compensates_effect_id: None,
        });
        self.dispatch = Some(step.clone());
        self.record.state = OperationState::Preparing;
        Ok(())
    }
    fn saved(&self, events: bool) -> rows::Saved {
        let mut record = self.record.clone();
        if !events {
            record.causal_event_ids.clear();
            record.events_omitted = 0;
        }
        let dispatched = self.dispatch.is_some();
        let live = self
            .dispatch
            .as_ref()
            .filter(|_| record.state == OperationState::Preparing);
        rows::Saved {
            tenant: self.base.tenant.clone(),
            owner: self.base.issuer.clone(),
            digest: self.base.digest.clone(),
            intent: Some(self.base.intent.clone()),
            ledger: true,
            control: false,
            initial_telephone: false,
            native: !matches!(self.base.source, Source::Stream { .. }),
            native_stream: matches!(self.base.source, Source::Stream { .. }),
            received_dtmf: false,
            native_consultation: false,
            native_provider: false,
            native_return: false,
            native_handoff: false,
            unsupported_handoff_model: false,
            native_replacement: false,
            telephone_commit_attempt: false,
            native_decision: false,
            tombstoned: false,
            generation: u64::from(dispatched) + u64::from(dispatched && live.is_none()),
            worker: live.map(|d| d.attempt.clone()),
            runtime: live.map(|d| d.runtime.clone()),
            lease_until: live.map(|_| self.base.expires),
            cleanup: false,
            record,
        }
    }
}
impl State {
    fn advance(&self, signed: &Signed) -> Result<Command> {
        let d = &signed.data;
        let scope = (d.tenant, d.actor, d.room);
        let before = self.records.get(&d.record);
        if before.map(|p| p.seal) != d.previous || before.map_or(1, |p| p.n + 1) != d.ordinal {
            return Err(conflict());
        }
        let mut next = match (&d.change, before) {
            (
                Change::Admit {
                    admission: a,
                    dispatch,
                    problem,
                },
                None,
            ) => {
                if self.names.contains_key(&(
                    a.tenant.clone(),
                    a.issuer.clone(),
                    a.operation.clone(),
                )) || d.epoch != a.epoch
                    || a.epoch == 0
                    || a.expires <= d.at
                    || a.expires > a.source_expires
                    || a.digest.len() != 64
                    || a.runtime.is_empty()
                    || a.key.is_empty()
                    || a.credential.is_empty()
                    || a.participant.is_empty()
                    || a.owner_missing()
                    || a.resources.len() > 256
                    || d.media.is_some()
                {
                    return Err(conflict());
                }
                let failed = match &a.source {
                    Source::Offer {
                        preparation,
                        endpoint,
                        core,
                    } => {
                        if a.command != "connection.offer"
                            || preparation.is_empty()
                            || endpoint.is_empty()
                            || core.is_empty()
                            || a.generation == 0
                            || self.preparations.contains_key(preparation)
                            || dispatch.is_some()
                            || problem.is_some()
                        {
                            return Err(conflict());
                        }
                        None
                    }
                    Source::Refused {
                        problem,
                        preparation,
                    } => {
                        if a.command != "connection.offer"
                            || preparation.is_empty()
                            || dispatch.is_some()
                            || self.preparations.contains_key(preparation)
                        {
                            return Err(conflict());
                        }
                        Some(problem.clone())
                    }
                    Source::Stream { parent, core, .. } => {
                        a.validate_data()?;
                        if a.data()
                            .is_some_and(|d| self.writes.by_message.contains_key(&d.message))
                        {
                            return Err(conflict());
                        }
                        if a.generation == 0
                            || parent.is_empty()
                            || core.is_empty()
                            || self.active.contains_key(parent)
                            || (dispatch.is_some() != (a.command == "stream.reconcile"))
                        {
                            return Err(conflict());
                        }
                        problem.clone()
                    }
                };
                let subscription_record_id = if a.command == "stream.reconcile" {
                    Some(
                        serde_json::from_str::<Value>(&a.intent).map_err(err)?["payload"]
                            ["subscription_record_id"]
                            .as_str()
                            .ok_or_else(Error::storage)?
                            .to_owned(),
                    )
                } else {
                    None
                };
                let record = OperationRecord {
                    operation_id: a.operation.clone(),
                    record_id: d.record.clone(),
                    command_type: a.command.clone(),
                    conversation_id: Some(a.conversation.clone()),
                    session_id: Some(a.session.clone()),
                    connection_id: (!matches!(a.source, Source::Refused { .. }))
                        .then(|| a.connection.clone()),
                    expected_revision: a.expected,
                    subscription_record_id,
                    state: if failed.is_some() {
                        OperationState::Failed
                    } else {
                        OperationState::Accepted
                    },
                    revision: 0,
                    expires_at: Some(a.expires),
                    created_at: d.at,
                    updated_at: d.at,
                    cancel_requested: false,
                    result: None,
                    problem: failed,
                    effects: Vec::new(),
                    causal_event_ids: Vec::new(),
                    custody: None,
                    events_omitted: 0,
                };
                let mut cmd = Command {
                    base: Arc::new((**a).clone()),
                    purpose: media::Purpose::from_admission(a)?,
                    record,
                    dispatch: None,
                    retired: false,
                    n: 0,
                    scope,
                    audience: d.audience.clone(),
                    seal: signed.seal,
                    first: 0,
                    decision: None,
                };
                if let Some(step) = dispatch {
                    cmd.dispatch(step, d.at)?;
                    cmd.record.revision = 1;
                }
                cmd
            }
            (Change::Admit { .. }, Some(_)) | (_, None) => return Err(conflict()),
            (change, Some(prev)) => {
                let mut cmd = (**prev).clone();
                if !d.audience.is_empty()
                    || cmd.scope != scope
                    || cmd.base.epoch != d.epoch
                    || (cmd.retired && !matches!(change, Change::Cancel(_)))
                {
                    return Err(conflict());
                }
                cmd.decision = None;
                match change {
                    Change::Begin(attempt) => cmd.dispatch(attempt, d.at)?,
                    Change::Cancel(decision) => {
                        if self.decisions.contains_key(&decision.id)
                            || self.records.contains_key(&decision.id)
                            || self.names.contains_key(&(
                                cmd.base.tenant.clone(),
                                cmd.base.issuer.clone(),
                                decision.operation.clone(),
                            ))
                        {
                            return Err(conflict());
                        }
                        cmd.decision = Some(decision.apply(&mut cmd, d)?);
                    }
                    Change::Finish {
                        state,
                        effect,
                        result,
                        problem,
                    } => {
                        if cmd.record.state.terminal()
                            || *state == cmd.record.state
                            || (*state == OperationState::Completed) != result.is_some()
                            || (result.is_some() && problem.is_some())
                        {
                            return Err(conflict());
                        }
                        match (cmd.record.effects.first_mut(), effect) {
                            (None, None)
                                if matches!(
                                    state,
                                    OperationState::Failed | OperationState::Cancelled
                                ) => {}
                            (Some(e), Some(id))
                                if e.id == *id
                                    && matches!(
                                        e.state,
                                        EffectState::Submitting | EffectState::Unknown
                                    ) =>
                            {
                                e.state = match state {
                                    OperationState::Completed => EffectState::Confirmed,
                                    OperationState::Unknown => EffectState::Unknown,
                                    OperationState::Failed
                                    | OperationState::Cancelled
                                    | OperationState::Interrupted => EffectState::Failed,
                                    _ => return Err(conflict()),
                                };
                            }
                            _ => return Err(conflict()),
                        }
                        if matches!(cmd.base.source, Source::Offer { .. }) {
                            match state {
                                OperationState::Completed
                                    if d.at < cmd.base.expires
                                        && d.media.as_ref().is_some_and(|m| m.state == "ready") => {
                                }
                                OperationState::Failed
                                | OperationState::Cancelled
                                | OperationState::Interrupted
                                    if d.media.as_ref().is_some_and(|m| m.state == "retired") =>
                                {
                                    cmd.retired = true
                                }
                                OperationState::Unknown if d.media.is_none() => {}
                                _ => return Err(conflict()),
                            }
                        }
                        cmd.record.state = *state;
                        cmd.record.result = result.clone();
                        cmd.record.problem = problem.clone();
                    }
                    Change::Retire { effect }
                        if cmd.record.state == OperationState::Completed
                            && matches!(cmd.base.source, Source::Offer { .. })
                            && cmd.dispatch.as_ref().is_some_and(|t| t.effect == *effect)
                            && d.media.as_ref().is_some_and(|m| m.state == "retired") =>
                    {
                        cmd.retired = true
                    }
                    _ => return Err(conflict()),
                }
                if !matches!(change, Change::Retire { .. }) && !prev.record.state.terminal() {
                    cmd.record.revision += 1;
                }
                cmd.record.updated_at = d.at;
                cmd
            }
        };
        if let Some(media) = &d.media {
            media.validate(
                &next,
                self.media.get(&next.base.connection).map(AsRef::as_ref),
            )?;
        }
        next.seal = signed.seal;
        next.n = d.ordinal;
        if next.record.causal_event_ids.len() < 100 {
            next.record.causal_event_ids.push(d.event());
        } else {
            next.record.events_omitted += 1;
        }
        Ok(next)
    }
    fn apply(&mut self, mut next: Command, media: Option<Media>, seq: i64) {
        let key = next.record.record_id.clone();
        if next.n == 1 {
            self.names.insert(
                (
                    next.base.tenant.clone(),
                    next.base.issuer.clone(),
                    next.base.operation.clone(),
                ),
                key.clone(),
            );
            if let Source::Offer { preparation, .. } | Source::Refused { preparation, .. } =
                &next.base.source
            {
                self.preparations.insert(preparation.clone(), key.clone());
            }
            if let Some(data) = next.base.data() {
                self.writes
                    .by_message
                    .insert(data.message.clone(), key.clone());
            }
            next.first = seq;
        }
        if let Source::Stream { parent, .. } = &next.base.source {
            if next.record.state.terminal() {
                self.active.remove(parent);
            } else {
                self.active.insert(parent.clone(), key.clone());
            }
        }
        if let Some(row) = next.decision.take() {
            self.names.insert(
                (
                    row.tenant.clone(),
                    row.owner.clone(),
                    row.record.operation_id.clone(),
                ),
                row.record.record_id.clone(),
            );
            self.decisions
                .insert(row.record.record_id.clone(), (key.clone(), row));
        }
        if let Some(media) = media {
            // Stream reconciliation can republish an updated snapshot in
            // state Ready. Only the original confirmed offer owns that event.
            if matches!(next.base.source, Source::Offer { .. }) {
                if media.state == "ready" {
                    self.media_sequence
                        .insert(next.base.connection.clone(), seq);
                } else {
                    self.media_sequence.remove(&next.base.connection);
                }
            }
            let inactive =
                |m: &Media| matches!(m.state.as_str(), "retired" | "failed" | "interrupted");
            let closed = inactive(&media);
            let imported =
                self.prior
                    .overlay(&next.base.connection, &next.base.session, &media.state);
            let prior = self
                .media
                .insert(next.base.connection.clone(), Arc::new(media));
            match (prior.as_deref().is_some_and(inactive), closed) {
                _ if imported => {}
                (false, true) => self.inactive += 1,
                (true, false) => self.inactive -= 1,
                _ => {}
            }
        }
        self.records.insert(key, Arc::new(next));
    }
}
impl Admission {
    fn owner_missing(&self) -> bool {
        self.tenant.is_empty()
            || self.issuer.is_empty()
            || self.operation.is_empty()
            || self.session.is_empty()
            || self.conversation.is_empty()
            || self.connection.is_empty()
    }
}
impl Index {
    pub(crate) fn new(signer: Seal) -> Self {
        Self {
            signer,
            entries: Default::default(),
            rotations: Default::default(),
            progress: Default::default(),
        }
    }
    pub(crate) fn restore_budget(&mut self, owner: &InstallationOwnership) -> Result<()> {
        let held = self
            .entries
            .get_mut()
            .map_err(err)?
            .records
            .values()
            .try_fold((0u64, 0u64), |(events, receipts), row| {
                let (e, r) = row.held();
                Ok::<_, Error>((
                    events.checked_add(e).ok_or_else(Error::storage)?,
                    receipts.checked_add(r).ok_or_else(Error::storage)?,
                ))
            })?;
        let events = held
            .0
            .checked_add(self.entries.get_mut().map_err(err)?.writes.held())
            .ok_or_else(Error::storage)?;
        owner
            .facts()
            .session_budget()
            .restore_native((events, held.1));
        Ok(())
    }
    pub(crate) fn replay_into(
        &mut self,
        entry: &Entry,
        media: &mut crate::runtime_membership::topology::attempts::media::Index,
    ) -> Result<()> {
        self.fold(entry, Some(media))
    }
    #[cfg(test)]
    fn replay(&mut self, entry: &Entry) -> Result<()> {
        self.fold(entry, None)
    }
    fn fold(
        &mut self,
        entry: &Entry,
        media: Option<&mut crate::runtime_membership::topology::attempts::media::Index>,
    ) -> Result<()> {
        let signed = decode(entry)?;
        if signed.data.sign(&self.signer)? != signed.seal {
            return Err(Error::storage());
        }
        let state = self.entries.get_mut().map_err(err)?;
        let next = state.advance(&signed)?;
        if let (Some(index), Some(observed)) = (media, &signed.data.media) {
            let connection = &next.base.connection;
            if observed.state == "retired" {
                index.remove(connection);
            } else {
                let revision = observed
                    .readiness
                    .as_ref()
                    .and_then(|v| v["stream_revision"].as_u64())
                    .ok_or_else(Error::storage)?;
                crate::runtime_membership::topology::attempts::media::original(
                    index,
                    connection,
                    observed.generation,
                    &next.base.runtime,
                    revision,
                    observed.snapshot.as_ref(),
                );
            }
        }
        state.apply(next, signed.data.media, entry.seq);
        Ok(())
    }
}
pub(super) fn installed(c: &Connection) -> bool {
    crate::operations::application::installed(c).is_some()
}
fn read<T>(c: &Connection, f: impl FnOnce(&State) -> T) -> Result<Option<T>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = commands(&owner) else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    let state = index.entries.read().map_err(err)?;
    Ok(Some(f(&state)))
}
pub(super) fn find(c: &Connection, tenant: &str, issuer: &str, id: &str) -> Result<Option<String>> {
    Ok(read(c, |s| {
        s.names
            .get(&(tenant.into(), issuer.into(), id.into()))
            .cloned()
    })?
    .flatten())
}
pub(super) fn get(c: &Connection, id: &str) -> Result<Option<Arc<Command>>> {
    Ok(read(c, |s| s.records.get(id).cloned())?.flatten())
}
pub(crate) fn frozen_data(
    c: &Connection,
    actor: &Actor,
    operation: &str,
) -> Result<Option<(String, Vec<connect_protocol::membership::MemberView>)>> {
    let tenant = authority::tenant(c, actor)?;
    let Some(id) = find(c, &tenant, &actor.identity_id, operation)? else {
        return Ok(None);
    };
    let cmd = get(c, &id)?.ok_or_else(conflict)?;
    let data = cmd.base.data().ok_or_else(conflict)?;
    Ok(Some((cmd.base.digest.clone(), data.members.clone())))
}

pub(super) fn row(c: &Connection, id: &str, events: bool) -> Result<Option<rows::Saved>> {
    Ok(read(c, |s| {
        s.records
            .get(id)
            .map(|v| v.saved(events))
            .or_else(|| s.decisions.get(id).map(|(_, r)| r.clone()))
    })?
    .flatten())
}
pub(crate) fn snapshot_ids(c: &Connection, actor: &Actor, cid: &str) -> Result<Vec<(i64, String)>> {
    actor.require("operation.get")?;
    Ok(read(c, |s| {
        s.records
            .values()
            .filter(|r| r.base.issuer == actor.identity_id && r.base.conversation == cid)
            .map(|r| (r.record.created_at, r.record.record_id.clone()))
            .chain(
                s.decisions
                    .values()
                    .filter(|(_, r)| {
                        r.owner == actor.identity_id
                            && r.record.conversation_id.as_deref() == Some(cid)
                    })
                    .map(|(_, r)| (r.record.created_at, r.record.record_id.clone())),
            )
            .collect()
    })?
    .unwrap_or_default())
}
pub(super) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    record: &str,
    change: Change,
    media: Option<Media>,
    custody: Option<crate::protected_sdp::parent::Pending>,
    approve: impl FnOnce() -> Result<()>,
) -> Result<OperationRecord> {
    commit_with_history(store, tx, record, change, media, custody, None, approve)
}

pub(super) fn commit_with_history(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    record: &str,
    change: Change,
    media: Option<Media>,
    custody: Option<crate::protected_sdp::parent::Pending>,
    history: Option<crate::messages::journal::native::Pending>,
    approve: impl FnOnce() -> Result<()>,
) -> Result<OperationRecord> {
    let expected = match &change {
        Change::Admit { admission, .. } => admission.data().map(|v| v.history_digest),
        _ => None,
    };
    if expected
        != history
            .as_ref()
            .map(|h| <[u8; 32]>::from(Sha256::digest(&h.fact.body)))
        || (history.is_some() && custody.is_some())
    {
        return Err(conflict());
    }
    let owner = store.require_runtime_owner()?;
    let index = commands(&owner).ok_or_else(Error::storage)?;
    let writer = owner
        .session_writer
        .get()
        .and_then(|b| b.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let mut audience = Vec::new();
    let mut cut = None;
    let (scope, epoch, ordinal, previous) = match &change {
        Change::Admit { admission: a, .. } => {
            let d = owner
                .session_directories
                .live(&a.conversation)?
                .filter(|d| d.current() && !d.closed && d.tenant == a.tenant)
                .ok_or_else(Error::forbidden)?;
            let m = d.resolve(&a.issuer)?;
            if !m.member.active
                || m.member.participant_id != a.participant
                || m.member.membership_epoch != a.epoch
                || a.runtime != store.runtime_epoch()
            {
                return Err(Error::forbidden());
            }
            if matches!(a.source, Source::Offer { .. }) {
                for id in &a.resources {
                    let entry = d.resolve(id)?;
                    if entry.member.identity_id != *id || !entry.member.active {
                        return Err(Error::forbidden());
                    }
                    audience.push(Delivery {
                        recipient_k: entry.principal_k,
                        membership_epoch: Some(
                            entry.member.membership_epoch.try_into().map_err(err)?,
                        ),
                        projection: 1,
                    });
                }
                audience.sort_unstable_by_key(|a| a.recipient_k);
            }
            cut = Some(d.clone());
            (
                (d.tenant_k, m.principal_k, d.conversation_k),
                a.epoch,
                1,
                None,
            )
        }
        _ => {
            let prior = get(&tx, record)?.ok_or_else(conflict)?;
            (prior.scope, prior.base.epoch, prior.n + 1, Some(prior.seal))
        }
    };
    let mut data = Mutation {
        tenant: scope.0,
        actor: scope.1,
        room: scope.2,
        epoch,
        name: String::new(),
        record: record.into(),
        at: history.as_ref().map_or_else(crate::now, |h| h.at()),
        ordinal,
        previous,
        change,
        media,
        audience,
    };
    data.name = match &data.change {
        Change::Admit { admission, .. } => admission.operation.clone(),
        Change::Cancel(d) => d.operation.clone(),
        _ => data.event(),
    };
    let signed = Signed {
        seal: data.sign(&index.signer)?,
        data,
    };
    let fact = signed
        .data
        .fact(serde_json::to_vec(&signed).map_err(err)?)?;
    let (next, held, observed) = {
        let state = index.entries.read().map_err(err)?;
        let next = state.advance(&signed)?;
        let media = state.media.get(&next.base.connection);
        let observed = media.map(|m| m.state.clone());
        let held = state.records.get(record).map_or((0, 0), |v| v.held());
        (next, held, observed)
    };
    if let Some(observation) = &signed.data.media {
        if observed.as_ref() != Some(&observation.state) {
            store
                .authority_writer_boundary
                .stage_native_enrollment(&next.base.session)?;
        }
        store
            .authority_writer_boundary
            .stage_observed_stream(&next.base.connection)?;
        if observation.state == "retired" {
            store
                .authority_writer_boundary
                .stage_native_retirement(&next.base.connection)?;
        }
    }
    if !matches!(signed.data.change, Change::Admit { .. }) {
        store
            .authority_writer_boundary
            .stage_handoff_control(record)?;
    }
    store
        .authority_writer_boundary
        .movement_notice(OperationStateChange {
            owner_id: next.base.issuer.clone(),
            operation_id: next.base.operation.clone(),
            record_id: record.into(),
            state: next.record.state.as_str().into(),
            revision: next.record.revision,
            conversation_id: Some(next.base.conversation.clone()),
            session_id: Some(next.base.session.clone()),
            progress: true,
        })?;
    if let Some(decision) = &next.decision {
        store
            .authority_writer_boundary
            .movement_notice(OperationStateChange {
                owner_id: decision.owner.clone(),
                operation_id: decision.record.operation_id.clone(),
                record_id: decision.record.record_id.clone(),
                state: decision.record.state.as_str().into(),
                revision: decision.record.revision,
                conversation_id: decision.record.conversation_id.clone(),
                session_id: decision.record.session_id.clone(),
                progress: true,
            })?;
    }
    if matches!(next.base.source, Source::Stream { .. }) {
        store.authority_writer_boundary.schedule_native_recovery()?;
    }
    let tx = MovementTransaction::new(tx);
    let promises = owner
        .facts()
        .session_budget()
        .transfer_native(held, next.held())?;
    let receipt = (ordinal == 1 || next.decision.is_some())
        .then(|| store.reserve_application_receipt(&tx))
        .transpose()?;
    let debit = store.reserve_journal_deliveries(
        &tx,
        fact.deliveries.len() + history.as_ref().map_or(0, |h| h.fact.deliveries.len()),
    )?;
    let stored =
        store.reserve_message_bytes(&tx, history.as_ref().map_or(0, |h| h.body_bytes()))?;
    let mut group = vec![fact];
    if let Some(history) = &history {
        group.push(history.fact.clone());
    }
    if let Some(custody) = &custody {
        group.push(custody.fact.clone());
    }
    let send = history
        .as_ref()
        .map(|h| {
            h.admit(
                group.get(1).ok_or_else(Error::storage)?,
                owner.current()
                    && cut.as_ref().is_some_and(|d| d.current())
                    && crate::now() < next.base.expires,
                receipt.is_some(),
            )
        })
        .transpose()?;
    writer.append_application_group(&tx, &group).map_err(err)?;
    let mut state = index.entries.write().map_err(err)?;
    let commit = || {
        approve()?;
        if state.records.get(record).map(|p| p.seal) != previous
            || !owner.current()
            || cut.as_ref().is_some_and(|d| !d.current())
            || (matches!(signed.data.change, Change::Begin(_) | Change::Admit { .. })
                && crate::now() >= next.base.expires)
        {
            return Err(Error::forbidden());
        }
        let seq = tx.commit().map_err(err)?;
        if let Some(send) = send {
            send.commit(&group[1..], seq.checked_add(1).ok_or_else(Error::storage)?)?;
        }
        Ok((seq, seq))
    };
    let seq = if let Some(history) = history {
        history.publish(
            &owner
                .session_writer
                .get()
                .ok_or_else(Error::storage)?
                .originals,
            commit,
        )?
    } else {
        commit()?.0
    };
    promises.committed();
    if let Some(debit) = receipt {
        debit.committed();
    }
    debit.committed();
    stored.committed();
    let result = next
        .decision
        .as_ref()
        .map_or_else(|| next.record.clone(), |r| r.record.clone());
    let release = (next.base.command == "stream.reconcile" && next.record.state.terminal())
        .then(|| next.base.connection.clone());
    state.apply(next, signed.data.media, seq);
    drop(state);
    if let Some(connection) = release {
        index.progress.released(&connection);
    }
    if let Some(custody) = custody {
        custody.publish()?;
    }
    Ok(result)
}

impl Store {
    pub(crate) fn issued_command(&self, id: &str) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        let Some(index) = commands(&owner) else {
            return Ok(false);
        };
        let state = index.entries.read().map_err(err)?;
        Ok(state.records.contains_key(id))
    }
}

/// Caller holds admission. Imported and newly issued physical slots are disjoint.
pub(crate) fn occupied_preparations(c: &Connection) -> Result<usize> {
    prepared_slots(c, false)
}

/// Initial invitations reserve a Store slot until retirement or failure.
/// Imported interrupted lifetimes still count here. Session-owned offers
/// and their transport limits remain with the Session owner.
pub(crate) fn initial_telephone_slots(c: &Connection) -> Result<usize> {
    if crate::operations::application::history::installed(c)?.is_none() {
        return c.query_row(
            "SELECT COUNT(*) FROM current_native_connections WHERE state NOT IN ('retired','failed')",
            [],
            |r| r.get(0),
        ).map_err(err);
    }
    prepared_slots(c, true)?
        .checked_add(super::private_execution::sip::reservation::occupied(c)?)
        .ok_or_else(Error::storage)
}

fn prepared_slots(c: &Connection, initial: bool) -> Result<usize> {
    let issued = crate::connection_control::preparation::issued_count(c)?;
    read(c, |state| {
        let imported = if initial {
            state.prior.initial_slots()?
        } else {
            state.prior.occupied()?
        };
        issued
            .checked_sub(state.inactive)
            .and_then(|v| v.checked_add(imported))
            .ok_or_else(Error::storage)
    })?
    .ok_or_else(Error::forbidden)?
}

/// Inspect only this Session's imported unknowns and prepared names.
/// Preparation itself cannot mark a connection Unknown.
pub(in crate::transitions) fn has_unknown_connection(
    c: &Connection,
    session: &str,
) -> Result<bool> {
    let names = crate::connection_control::preparation::session_sources(c, session)?;
    read(c, |state| {
        Ok(state.prior.unknown(session)?
            || names.iter().any(|prepared| {
                state
                    .media
                    .get(&prepared.value.connection_id)
                    .is_some_and(|m| m.state == "unknown")
            }))
    })?
    .ok_or_else(Error::forbidden)?
}

/// Only a completed, live native offer supplies a lifetime. Public slots
/// are merged separately by the owner. Historical sessions must include
/// their physical lifetimes, even when signed offers also exist.
pub(crate) fn installed_roster(
    c: &Connection,
    session: &str,
    runtime: &str,
) -> Result<Option<BTreeSet<String>>> {
    let Some(names) = crate::operations::application::history::installed(c)? else {
        return Ok(None);
    };
    if names.prior_session_connections(session) {
        return Ok(None);
    }
    let sources = crate::connection_control::preparation::session_sources(c, session)?;
    if sources
        .iter()
        .any(|p| names.prior_connection(&p.value.connection_id))
    {
        return Ok(None);
    }
    read(c, |state| {
        let mut ids = BTreeSet::new();
        for p in sources {
            let v = &p.value;
            let Some(media) = state.media.get(&v.connection_id) else {
                continue;
            };
            if media.runtime.as_deref() != Some(runtime)
                || !matches!(media.state.as_str(), "ready" | "active")
            {
                continue;
            }
            // Never silently drop an observed port with a broken parent.
            let cmd = state
                .records
                .get(&media.parent)
                .ok_or_else(Error::storage)?;
            let a = &cmd.base;
            if cmd.retired
                || cmd.record.state != OperationState::Completed
                || cmd.record.record_id != media.parent
                || a.runtime != runtime
                || a.session != session
                || a.connection != v.connection_id
                || a.generation != media.generation
                || a.generation != v.generation
                || !matches!(&a.source, Source::Offer { preparation, core, endpoint }
                    if preparation == &p.record && core == &p.runtime_connection_id
                        && endpoint == &v.endpoint_id)
            {
                return Err(Error::storage());
            }
            ids.insert(v.connection_id.clone());
        }
        Ok(ids)
    })?
    .transpose()
}

pub(crate) enum CapturedPort {
    Live,
    Retired,
}

/// Resolve one captured native port for return planning or recording. This
/// proves physical lifetime only. Current authority is checked separately.
/// An absent or crossed observation cannot count as evidence of retirement.
pub(crate) fn captured_port(
    c: &Connection,
    request: &TransitionRequest,
    runtime: &str,
    port: &Value,
) -> Result<Option<CapturedPort>> {
    Ok(captured_preparation(c, request, runtime, port)?.map(|(state, _)| state))
}

/// Return admission also needs the immutable endpoint owner. Keep the
/// preparation checked against the signed parent rather than looking it up again.
pub(super) fn captured_preparation(
    c: &Connection,
    request: &TransitionRequest,
    runtime: &str,
    port: &Value,
) -> Result<
    Option<(
        CapturedPort,
        Arc<crate::connection_control::preparation::Preparation>,
    )>,
> {
    let id = port["connection_id"].as_str().ok_or_else(Error::storage)?;
    let Some(prepared) = crate::connection_control::preparation::get(c, id)? else {
        return Ok(None);
    };
    let names =
        crate::operations::application::history::installed(c)?.ok_or_else(Error::forbidden)?;
    if names.prior_connection(id) {
        return Ok(None);
    }
    let v = &prepared.value;
    if v.connection_id != id
        || v.session_id != request.session_id
        || v.conversation_id != request.conversation_id
        || port["runtime_connection_id"] != prepared.runtime_connection_id
        || port["participant_id"] != v.participant_id
        || port["membership_epoch"] != v.membership_epoch
        || port["generation"] != v.generation
    {
        return Err(Error::forbidden());
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let observed = read(c, |index| {
        let media = index.media.get(id)?;
        let cmd = index.records.get(&media.parent)?;
        let a = &cmd.base;
        let (Some(dispatch), [effect]) = (&cmd.dispatch, cmd.record.effects.as_slice()) else {
            return None;
        };
        if cmd.record.record_id != media.parent
            || cmd.record.state != OperationState::Completed
            || dispatch.runtime != runtime
            || dispatch.effect != effect.id
            || effect.state != EffectState::Confirmed
            || a.runtime != runtime
            || a.connection != id
            || a.session != v.session_id
            || a.conversation != v.conversation_id
            || a.issuer != prepared.owner
            || a.tenant != prepared.tenant
            || a.participant != v.participant_id
            || a.epoch != v.membership_epoch
            || a.generation != v.generation
            || !matches!(&a.source, Source::Offer { preparation, core, endpoint }
                if preparation == &prepared.record && core == &prepared.runtime_connection_id
                    && endpoint == &v.endpoint_id)
        {
            return None;
        }
        if cmd.retired {
            return (media.state == "retired"
                && v.generation.checked_add(1) == Some(media.generation)
                && media.runtime.is_none()
                && media.at.is_none()
                && media.readiness.is_none()
                && media.snapshot.is_none())
            .then_some(CapturedPort::Retired);
        }
        (media.generation == v.generation
            && media.runtime.as_deref() == Some(runtime)
            && matches!(media.state.as_str(), "ready" | "active")
            && media.readiness.is_some())
        .then_some(CapturedPort::Live)
    })?
    .flatten()
    .ok_or_else(Error::forbidden)?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(Some((observed, prepared)))
}

/// Read the offer, physical generation and completed effect in one index
/// snapshot. A prepared-only or retired slot cannot borrow a sibling proof.
pub(super) fn issued_connection(
    c: &Connection,
    prepared: &crate::connection_control::preparation::Preparation,
    runtime: &str,
) -> Result<authority::IssuedConnection> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    issued_by_owner(&owner, prepared, runtime)
}

/// Resolve the signed offer and its confirmed effect from one live owner.
/// A missing or non-current command never grants access to another source.
pub(crate) fn issued_by_owner(
    owner: &InstallationOwnership,
    prepared: &crate::connection_control::preparation::Preparation,
    runtime: &str,
) -> Result<authority::IssuedConnection> {
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let v = &prepared.value;
    let id = &v.connection_id;
    let inspect = |index: &State| {
        let Some(media) = index.media.get(id) else {
            return (v.generation, v.state.clone(), None, false);
        };
        let confirmed = media.generation == v.generation
            && media.runtime.as_deref() == Some(runtime)
            && matches!(media.state.as_str(), "ready" | "active" | "held")
            && media.readiness.is_some()
            && index.records.get(&media.parent).is_some_and(|cmd| {
                let a = &cmd.base;
                let (Some(dispatch), [effect]) = (&cmd.dispatch, cmd.record.effects.as_slice()) else {
                    return false;
                };
                !cmd.retired
                    && !cmd.record.cancel_requested
                    && cmd.record.state == OperationState::Completed
                    && cmd.record.record_id == media.parent
                    && dispatch.runtime == runtime
                    && dispatch.effect == effect.id
                    && effect.state == EffectState::Confirmed
                    && a.runtime == runtime
                    && a.issuer == prepared.owner
                    && a.tenant == prepared.tenant
                    && a.session == v.session_id
                    && a.conversation == v.conversation_id
                    && a.connection == *id
                    && a.participant == v.participant_id
                    && a.epoch == v.membership_epoch
                    && a.generation == v.generation
                    && matches!(&a.source, Source::Offer {preparation, core, endpoint}
                        if preparation == &prepared.record && core == &prepared.runtime_connection_id
                            && endpoint == &v.endpoint_id)
            });
        (
            media.generation,
            media.state.clone(),
            media.runtime.clone(),
            confirmed,
        )
    };
    let (generation, state, observed, retained) = {
        let index = commands(owner).ok_or_else(Error::forbidden)?;
        let state = index.entries.read().map_err(err)?;
        inspect(&state)
    };
    let withdrawn = crate::runtime_membership::topology::withdrawn(owner, id, generation)?;
    Ok(authority::IssuedConnection {
        session: v.session_id.clone(),
        participant: v.participant_id.clone(),
        identity: prepared.owner.clone(),
        tenant: prepared.tenant.clone(),
        epoch: v.membership_epoch,
        generation,
        endpoint: v.endpoint_id.clone(),
        state,
        runtime: observed,
        retained: retained && !withdrawn,
    })
}

/// Validate one issued consultation candidate against its original offer
/// and the latest physical generation. This does not authorize media.
pub(crate) fn require_candidate(
    c: &Connection,
    candidate: &crate::NativeMediaOrigin,
    runtime: &str,
) -> Result<()> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let id = candidate.connection_id();
    let prepared =
        crate::connection_control::preparation::get(c, id)?.ok_or_else(Error::forbidden)?;
    let v = &prepared.value;
    if prepared.runtime_connection_id != candidate.runtime_connection_id()
        || v.session_id != candidate.session_id()
        || v.conversation_id != candidate.conversation_id()
        || v.participant_id != candidate.participant_id()
        || v.membership_epoch != candidate.membership_epoch()
        || v.generation != candidate.generation()
        || crate::runtime_membership::topology::withdrawn(&owner, id, v.generation)?
    {
        return Err(Error::forbidden());
    }
    let current = read(c, |state| {
        state.media.get(id).is_some_and(|media| {
            media.parent == candidate.offer_record_id()
                && media.generation == v.generation
                && media.runtime.as_deref() == Some(runtime)
                && matches!(media.state.as_str(), "ready" | "active" | "held")
                && state.records.get(&media.parent).is_some_and(|cmd| {
                    !cmd.retired && !cmd.record.cancel_requested
                        && cmd.record.state == OperationState::Completed
                        && matches!(&cmd.base.source, Source::Offer {preparation, core, ..}
                            if preparation == &prepared.record && core == &prepared.runtime_connection_id)
                })
        })
    })?;
    if current != Some(true) || !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(())
}

/// Project the same media generation and observed handoff revision as a live
/// command. Take one immutable value under the directory read guard, then
/// release it before consulting the receiver's topology.
/// Only a committed appearance for this runtime can supply observation
/// provenance. A prepared Connection has no media authority on its own.
pub(crate) fn observation_generation(c: &Connection, id: &str, epoch: &str) -> Result<Option<u64>> {
    Ok(read(c, |state| {
        let media = state.media.get(id)?;
        (media.runtime.as_deref() == Some(epoch)
            && matches!(media.state.as_str(), "ready" | "active" | "held"))
        .then_some(media.generation)
    })?
    .flatten())
}

/// One signed physical receiver, including its confirmed issuing offer. The
/// immutable media snapshot survives dropping the command-directory guard.
pub(crate) fn receiver_base(
    c: &Connection,
    session: &str,
    id: &str,
    generation: u64,
    receiver: &str,
) -> Result<Option<(Arc<Media>, u64)>> {
    Ok(read(c, |state| {
        let item = state.media.get(id)?;
        let cmd = state.records.get(&item.parent)?;
        let a = &cmd.base;
        if item.generation != generation
            || !matches!(item.state.as_str(), "ready" | "active")
            || item.runtime.as_deref() != Some(a.runtime.as_str())
            || cmd.record.record_id != item.parent
            || cmd.retired
            || cmd.record.state != OperationState::Completed
            || a.session != session
            || a.connection != id
            || a.generation != generation
            || !matches!(&a.source, Source::Offer { core, .. } if core == receiver)
        {
            return None;
        }
        let base = item.readiness.as_ref()?["stream_revision"]
            .as_u64()
            .filter(|v| (1..=9_007_199_254_740_991).contains(v))?;
        Some((item.clone(), base))
    })?
    .flatten())
}

pub(crate) fn project_connection(
    c: &Connection,
    state: &mut connect_protocol::events::ConnectionState,
) -> Result<()> {
    let Some(item) = read(c, |s| s.media.get(&state.connection_id).cloned())?.flatten() else {
        return Ok(());
    };
    state.generation = item.generation;
    state.revision = item.revision;
    state.state.clone_from(&item.state);
    let base = item
        .readiness
        .as_ref()
        .and_then(|details| details["stream_revision"].as_u64())
        .filter(|v| (1..=9_007_199_254_740_991).contains(v));
    state.stream_revision = match (state.state.as_str(), item.runtime.as_deref(), base) {
        ("ready" | "active", Some(epoch), Some(base)) => Some(
            crate::runtime_membership::topology::attempts::media::revision(
                c,
                &state.connection_id,
                state.generation,
                epoch,
                base,
            )?,
        ),
        _ => None,
    };
    Ok(())
}

pub(crate) fn snapshot(
    c: &Connection,
    connection: &str,
) -> Result<Option<(u64, u64, bool, String)>> {
    let Some(item) = read(c, |s| s.media.get(connection).cloned())?.flatten() else {
        return Ok(None);
    };
    let revision = item
        .readiness
        .as_ref()
        .and_then(|v| v["stream_revision"].as_u64())
        .unwrap_or(0);
    Ok(Some((
        item.generation,
        revision,
        item.snapshot.is_some(),
        item.snapshot
            .as_ref()
            .map_or_else(|| "{}".into(), Value::to_string),
    )))
}

pub(super) fn authorize(proof: &crate::PeerAuthorityGuard) -> Result<()> {
    if proof.current() && proof.expires_at() > crate::now() {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}
pub(super) fn recover(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    row: &rows::Saved,
    authority: &crate::AuthorityGuardSet,
    approve: impl FnOnce() -> Result<()>,
) -> Result<OperationRecord> {
    admission::require_native_recovery(store, authority, row)?;
    let cmd = get(&tx, &row.record.record_id)?.ok_or_else(conflict)?;
    let effect = cmd.dispatch.as_ref().map(|d| d.effect.clone());
    let state = if effect.is_some() {
        OperationState::Unknown
    } else {
        OperationState::Failed
    };
    let media = (row.native && effect.is_none()).then(|| Media::retired(&cmd, 0));
    let problem = if effect.is_some() {
        None
    } else if row.record.expires_at.is_some_and(|t| t > crate::now()) {
        // Only the restart fence settles a command before its expiry.
        Some(Error::new(
            "interrupted",
            "The server restarted before this command had an effect",
        ))
    } else {
        row.native_stream
            .then(|| Error::new("expired", "Native stream command expired before its effect"))
    }
    .map(|problem| serde_json::to_value(problem).map_err(err))
    .transpose()?;
    commit(
        store,
        tx,
        &row.record.record_id,
        Change::Finish {
            state,
            effect,
            problem,
            result: None,
        },
        media,
        None,
        approve,
    )
}

pub(crate) fn media_sequence(c: &Connection, connection: &str) -> Result<Option<i64>> {
    Ok(read(c, |s| s.media_sequence.get(connection).copied())?.flatten())
}

pub(crate) fn capture(c: &Connection, connection: &str) -> Result<Option<Media>> {
    Ok(read(c, |s| s.media.get(connection).map(|r| (**r).clone()))?.flatten())
}

pub(crate) fn stream_deadline(c: &Connection, runtime: &str) -> Result<Option<i64>> {
    Ok(read(c, |s| {
        s.active
            .values()
            .filter_map(|k| s.records.get(k))
            .filter(|r| !r.record.state.terminal() && r.record.state != OperationState::Unknown)
            .map(|r| {
                if r.base.runtime != runtime {
                    0
                } else {
                    r.base.expires
                }
            })
            .min()
    })?
    .flatten())
}
pub(super) fn due(c: &Connection, runtime: &str, limit: usize) -> Result<Vec<String>> {
    let now = crate::now();
    Ok(read(c, |s| {
        s.active
            .values()
            .filter_map(|k| s.records.get(k))
            .filter(|r| {
                !r.record.state.terminal()
                    && r.record.state != OperationState::Unknown
                    && (r.base.runtime != runtime || r.base.expires <= now)
            })
            .take(limit)
            .map(|r| r.record.record_id.clone())
            .collect()
    })?
    .unwrap_or_default())
}
/// Commands another runtime owned that still lack a terminal, uncertain or
/// retired outcome. The second value is false for a confirmed offer, which
/// only an observed release can retire.
pub(super) fn unsettled(c: &Connection, runtime: &str) -> Result<Vec<(String, bool)>> {
    Ok(read(c, |s| {
        s.records
            .values()
            .filter(|r| {
                let owner = r.dispatch.as_ref().map_or(&r.base.runtime, |d| &d.runtime);
                owner != runtime
            })
            .filter_map(|r| {
                let open = !r.record.state.terminal() && r.record.state != OperationState::Unknown;
                let confirmed = r.record.state == OperationState::Completed
                    && matches!(r.base.source, Source::Offer { .. })
                    && !r.retired;
                (open || confirmed).then(|| (r.record.record_id.clone(), open))
            })
            .collect()
    })?
    .unwrap_or_default())
}
pub(super) fn occupied(c: &Connection, parent: &str) -> Result<Option<String>> {
    Ok(read(c, |s| {
        s.active
            .get(parent)
            .and_then(|id| s.records.get(id))
            .map(|r| r.base.command.clone())
    })?
    .flatten())
}

pub(crate) fn decision(c: &Connection, id: &str) -> Result<Option<(String, String)>> {
    Ok(read(c, |s| {
        s.decisions
            .get(id)
            .map(|(target, _)| (target.clone(), "cancel".into()))
    })?
    .flatten())
}
