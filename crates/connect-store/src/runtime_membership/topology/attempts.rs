//! Installed physical handoff journal. Reservation fixes one immutable
//! selection and effect. Begin spends its one submission privilege. Only
//! the same attempt may attach the observed Core result after that point.
pub(crate) mod control;
pub(crate) mod media;
pub(crate) mod occupancy;
pub(crate) mod receivers;
pub(crate) mod reporter;
use super::*;
use crate::transitions::native_command;
use crate::{InstallationOwnership, OperationStateChange};
use connect_durable::{
    session_journal::{Entry, SUBJECT_NATIVE_ATTEMPT},
    MovementTransaction,
};
use connect_protocol::transitions::{
    EffectState, IdempotencyMode, OperationEffect, OperationRecord,
};
use hmac::{Hmac, Mac};
use rusqlite::{functions::FunctionFlags, params, Connection};
use std::sync::Weak;

type Seal = Hmac<Sha256>;

fn err<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Default)]
pub(super) struct Index(OnceLock<Ledger>);

struct Ledger {
    signer: Seal,
    receivers: RwLock<receivers::Receivers>,
    records: RwLock<Attempts>,
    media: RwLock<media::Index>,
    controls: RwLock<control::State>,
    commands: native_command::Index,
    reporters: reporter::Reporters,
}

// Reserving a physical handoff permanently takes the Session out of the
// ordinary fast path for this runtime. A miss can only exclude a handoff.
// A hit never grants media rights or establishes a successful cut.
#[derive(Default)]
struct Attempts {
    by_record: HashMap<String, Arc<Attempt>>,
    sessions: HashMap<String, HashMap<String, occupancy::Session>>,
}

impl Attempts {
    fn publish(&mut self, record: String, attempt: Arc<Attempt>, change: occupancy::Publication) {
        self.sessions
            .entry(attempt.binding.runtime.clone())
            .or_default()
            .entry(attempt.progress.session.clone())
            .or_default()
            .publish(&record, change);
        self.by_record.insert(record, attempt);
    }

    fn contains(&self, runtime: &str, session: &str) -> bool {
        self.sessions
            .get(runtime)
            .is_some_and(|sessions| sessions.contains_key(session))
    }
}

pub(crate) fn excludes_handoff(c: &Connection, runtime: &str, session: &str) -> Result<bool> {
    let Some(names) = crate::operations::application::history::installed(c)? else {
        return Ok(false);
    };
    if names.prior_handoffs(runtime) {
        return Ok(false);
    }
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let attempts = ledger(&owner)?.records.read().map_err(err)?;
    Ok(!attempts.contains(runtime, session))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    pub credential: String,
    pub runtime: String,
    pub worker: String,
    pub until: i64,
    pub attempt: String,
    pub effect: String,
    pub plan: String,
    pub selection: String,
    pub hash: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub(crate) enum Step {
    Reserve(Binding),
    Begin,
    Applied {
        observation: String,
        public: String,
        media: Vec<media::Shift>,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    tenant: i64,
    actor: i64,
    room: i64,
    at: i64,
    progress: Progress,
    attempt: String,
    effect: String,
    step: Step,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    data: Evidence,
    seal: [u8; 32],
}

#[derive(Clone)]
struct Attempt {
    binding: Arc<Binding>,
    scope: (i64, i64, i64),
    started: bool,
    observed: Option<String>,
    progress: Progress,
    at: i64,
    events: Vec<String>,
}

/// Everyone this handoff leaves out of its audience. No new grant lets them
/// hear anyone in it. A grant from before must end with this same commit, or
/// it comes back to life when a later private consultation returns.
fn outside(binding: &Binding) -> Result<Vec<String>> {
    let plan: serde_json::Value = serde_json::from_str(&binding.plan).map_err(err)?;
    let slots: Vec<serde_json::Value> = serde_json::from_str(&binding.selection).map_err(err)?;
    let audience = plan["private_connections"]
        .as_array()
        .ok_or_else(Error::storage)?;
    slots
        .iter()
        .filter(|slot| !audience.contains(&slot["runtime_connection_id"]))
        .map(|slot| {
            slot["connection_id"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(Error::storage)
        })
        .collect()
}

impl Evidence {
    fn seal(&self, signer: &Seal) -> Result<[u8; 32]> {
        let mut mac = signer.clone();
        mac.update(&serde_json::to_vec(&("connect-native-attempt/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }

    fn name(&self) -> String {
        format!(
            "native_attempt_{}_{}",
            hex::encode(Sha256::digest(self.progress.record.as_bytes())),
            self.progress.revision
        )
    }

    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let p = &self.progress;
        if self.actor <= 0
            || self.tenant <= 0
            || self.room <= 0
            || p.previous == 0
            || p.command != "session.handoff"
            || p.epoch == 0
            || p.result.is_some()
            || p.cancelled_by.is_some()
            || p.preparing
            || !p.retirements.is_empty()
            || !matches!(p.state, OperationState::Preparing | OperationState::Unknown)
            || p.previous.checked_add(1) != Some(p.revision)
            || p.revision >= 9_007_199_254_740_991
            || self.at < 0
            || self.at.checked_mul(1000).is_none()
        {
            return Err(Error::storage());
        }
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.room),
            session_k: None,
            subject_kind: SUBJECT_NATIVE_ATTEMPT,
            subject_k: connect_durable::movement_ledger::session_address(
                self.tenant,
                self.actor,
                &p.record,
            ),
            occurred_ms: self.at * 1000,
            revision: Some(p.revision as i64),
            phase: Phase::Immediate {
                mutation_id: self.name(),
                digest: Sha256::digest(&body).into(),
            },
            deliveries: vec![Delivery {
                recipient_k: self.actor,
                membership_epoch: Some(p.epoch.try_into().map_err(err)?),
                projection: 1,
            }],
            body,
        })
    }

    fn advance(&self, before: Option<&Attempt>) -> Result<Attempt> {
        let p = &self.progress;
        let mut next = match (&self.step, before) {
            (Step::Reserve(b), None) => {
                if p.state != OperationState::Preparing
                    || b.credential.is_empty()
                    || b.runtime.is_empty()
                    || b.worker.is_empty()
                    || b.until <= self.at
                    || b.attempt.is_empty()
                    || b.effect.is_empty()
                    || b.plan.len() > 32768
                    || b.selection.len() > 32768
                    || crate::transitions::digest(&serde_json::from_str(&b.plan).map_err(err)?)?
                        != (b.hash.clone(), b.plan.clone())
                    || !serde_json::from_str::<serde_json::Value>(&b.selection)
                        .map_err(err)?
                        .is_array()
                {
                    return Err(Error::storage());
                }
                Attempt {
                    binding: Arc::new(b.clone()),
                    scope: (self.tenant, self.actor, self.room),
                    started: false,
                    observed: None,
                    progress: p.clone(),
                    at: self.at,
                    events: Vec::new(),
                }
            }
            (Step::Begin, Some(prior))
                if !prior.started
                    && p.state == OperationState::Preparing
                    && prior.binding.until > self.at =>
            {
                let mut next = prior.clone();
                next.started = true;
                next
            }
            (
                Step::Applied {
                    observation,
                    public,
                    ..
                },
                Some(prior),
            ) if prior.started && prior.observed.is_none() => {
                if observation.len() > 32768 || public.len() > 32768 {
                    return Err(Error::storage());
                }
                let observed: serde_json::Value = serde_json::from_str(observation).map_err(err)?;
                let notice: serde_json::Value = serde_json::from_str(public).map_err(err)?;
                let role = &observed["participant_handoff"];
                if role["operation_id"].as_str() != Some(p.record.as_str())
                    || role["session"].as_str() != Some(p.session.as_str())
                    || notice["operation_id"].as_str() != Some(p.operation.as_str())
                    || notice["native_handoff_applied"] != true
                    || notice["source_participant"] != role["outgoing"]
                    || notice["target_participant"] != role["incoming"]
                    || notice["outgoing_epoch"] != role["outgoing_epoch"]
                    || notice["incoming_epoch"] != role["incoming_epoch"]
                    || notice["outgoing_role"] != role["outgoing_role"]
                    || notice["incoming_role"] != role["incoming_role"]
                    || notice["participant_revision"] != role["revision"]
                    || notice["audience_revision"] != observed["audience_revision"]
                {
                    return Err(Error::storage());
                }
                let mut next = prior.clone();
                next.observed = Some(observation.clone());
                next
            }
            _ => {
                return Err(Error::new(
                    "reconciliation-required",
                    "Physical handoff already reserved or submitted",
                ))
            }
        };
        let prior = &next.progress;
        if next.scope != (self.tenant, self.actor, self.room)
            || next.binding.attempt != self.attempt
            || next.binding.effect != self.effect
            || prior.record != p.record
            || prior.issuer != p.issuer
            || prior.original_digest != p.original_digest
            || prior.operation != p.operation
            || prior.epoch != p.epoch
            || prior.participant != p.participant
            || prior.conversation != p.conversation
            || prior.session != p.session
            || before.is_some_and(|v| {
                v.progress.revision > p.previous
                    // The report can follow a cancellation or the final
                    // `unknown`. `State::validates` checks its exact revision.
                    || (!matches!(self.step, Step::Applied { .. })
                        && v.progress.revision != p.previous)
            })
        {
            return Err(Error::storage());
        }
        next.progress = p.clone();
        next.at = self.at;
        next.events.push(self.name());
        Ok(next)
    }
}

pub(crate) fn commands(owner: &InstallationOwnership) -> Option<&native_command::Index> {
    owner.memberships.2 .2 .0.get().map(|i| &i.commands)
}

fn ledger(owner: &InstallationOwnership) -> Result<&Ledger> {
    owner.memberships.2 .2 .0.get().ok_or_else(Error::storage)
}

fn decode(entry: &Entry) -> Result<Envelope> {
    let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if env.data.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(env)
}

impl Store {
    pub fn check_native_attempt(entry: &Entry) -> Result<()> {
        decode(entry).map(|_| ())
    }
}

pub(crate) fn projection(body: &[u8]) -> Result<(Progress, String)> {
    let env: Envelope = serde_json::from_slice(body).map_err(err)?;
    let id = env.data.name();
    Ok((env.data.progress, id))
}

pub(crate) fn restore(c: &Connection, owner: &InstallationOwnership) -> Result<()> {
    use crate::ephemeral_journal::recovering;
    let index = &owner.memberships.2 .2 .0;
    if index.get().is_some() {
        return Ok(());
    }
    let key: String = c
        .query_row(
            "SELECT cursor_key FROM installation WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(err)?;
    let signer = Seal::new_from_slice(key.as_bytes()).map_err(err)?;
    let mut records = Attempts::default();
    let mut media = media::Index::new();
    let mut receivers = receivers::Receivers::restore(c)?;
    let mut private = crate::transitions::private_execution::Replay::default();
    let mut controls = control::State::default();
    let mut commands = native_command::Index::new(signer.clone());
    let present: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='durable_journal_facts')",
            [],
            |r| r.get(0),
        )
        .map_err(err)?;
    if present {
        let mut joining = Vec::new();
        let mut after = 0;
        loop {
            let page = connect_durable::session_journal::native_attempts(c, after).map_err(err)?;
            if page.is_empty() {
                break;
            }
            for entry in page {
                after = entry.seq;
                crate::Store::observe_consultation_step(&mut joining, &entry, None)?;
                if entry.fact.subject_kind == 7 {
                    continue;
                }
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_NATIVE_DATA_WRITE
                {
                    recovering("native-data-writes", commands.replay_write(&entry))?;
                    continue;
                }
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_NATIVE_COMMAND
                {
                    recovering("native-commands", commands.replay_into(&entry, &mut media))?;
                    continue;
                }
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION
                {
                    recovering(
                        "private-consultations",
                        private.apply(c, &entry, &signer, &mut media, &controls),
                    )?;
                    continue;
                }
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_NATIVE_CONTROL
                {
                    recovering(
                        "native-controls",
                        controls.replay(c, &signer, &entry, &records.by_record, &mut private),
                    )?;
                    continue;
                }
                let env = decode(&entry)?;
                if env.seal != env.data.seal(&signer)? {
                    return Err(Error::storage());
                }
                let p = &env.data.progress;
                if !controls
                    .validates(&env.data, records.by_record.get(&p.record).map(Arc::as_ref))?
                    && !records.by_record.contains_key(&p.record)
                {
                    let Step::Reserve(binding) = &env.data.step else {
                        return Err(Error::storage());
                    };
                    let exact:bool=c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM operations o JOIN operation_members m
                         ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
                         JOIN identities i ON i.id=o.owner_id JOIN conversations v ON v.id=o.conversation_id
                         WHERE o.record_id=?1 AND o.command_type='session.handoff' AND o.digest=?2
                         AND o.owner_id=?3 AND o.operation_id=?4 AND o.conversation_id=?5 AND o.session_id=?6
                         AND m.participant_id=?7 AND m.membership_epoch=?8 AND i.durable_tenant_k=?9
                         AND i.durable_principal_k=?10 AND v.conversation_k=?11
                         AND o.ledger_version=1 AND o.expires_at>=?12 AND o.revision>=?13
                         AND NOT EXISTS(SELECT 1 FROM main.native_handoffs WHERE operation_record_id=o.record_id)
                         AND NOT EXISTS(SELECT 1 FROM main.operation_effects WHERE operation_record_id=o.record_id))",
                        params![p.record,p.original_digest,p.issuer,p.operation,p.conversation,p.session,p.participant,p.epoch,
                            env.data.tenant,env.data.actor,env.data.room,binding.until,p.previous],|r|r.get(0)
                    ).map_err(err)?;
                    if !exact {
                        return Err(Error::storage());
                    }
                }
                let next = env
                    .data
                    .advance(records.by_record.get(&p.record).map(Arc::as_ref))?;
                for projection in media::fold(c, &media, &next.binding, &env.data.step)? {
                    media.insert(projection.connection.clone(), projection);
                }
                let parent = controls.parent(&p.record);
                let change = occupancy::Publication::prepare(&next, parent.as_ref())?;
                if let Some(change) = receivers::Publication::from_attempt(&next, parent)? {
                    receivers.publish(change);
                }
                records.publish(p.record.clone(), Arc::new(next), change);
            }
        }
        if !joining.is_empty() {
            return Err(Error::storage());
        }
    }
    commands.restore_budget(owner)?;
    controls.restore_budget(owner);
    private.install(owner, signer.clone())?;
    let _ = index.set(Ledger {
        commands,
        signer,
        records: RwLock::new(records),
        receivers: RwLock::new(receivers),
        media: RwLock::new(media),
        controls: RwLock::new(controls),
        reporters: reporter::Reporters::default(),
    });
    Ok(())
}

fn get(c: &Connection, id: &str) -> Result<Option<Arc<Attempt>>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    let map = ledger(&owner)?.records.read().map_err(err)?;
    Ok(map.by_record.get(id).cloned())
}

pub(crate) fn owns(c: &Connection, id: &str) -> Result<bool> {
    Ok(get(c, id)?.is_some())
}
pub(crate) fn physical(
    c: &Connection,
    id: &str,
) -> Result<Option<(Arc<Binding>, bool, Option<String>)>> {
    Ok(get(c, id)?.map(|a| (a.binding.clone(), a.started, a.observed.clone())))
}

/// Recovery or cancellation may still use a worker-state update. Its SQL
/// trigger only sees the base revision. Replace the coalesced notification
/// with the exact revision addressed by this transaction's final event.
pub(crate) fn recovery_notice(
    c: &Connection,
    store: &Store,
    record: &str,
    revision: u64,
    state: &str,
) -> Result<()> {
    let Some(a) = get(c, record)? else {
        return Ok(());
    };
    let p = &a.progress;
    store
        .authority_writer_boundary
        .movement_notice(OperationStateChange {
            owner_id: p.issuer.clone(),
            operation_id: p.operation.clone(),
            record_id: p.record.clone(),
            state: state.into(),
            revision,
            conversation_id: Some(p.conversation.clone()),
            session_id: Some(p.session.clone()),
            progress: true,
        })
}

pub(crate) fn project(
    c: &Connection,
    record: &mut OperationRecord,
) -> Result<Option<(String, i64, String)>> {
    let Some(attempt) = get(c, &record.record_id)? else {
        return Ok(None);
    };
    if !record.effects.is_empty() || record.operation_id != attempt.progress.operation {
        return Err(Error::storage());
    }
    let state = if attempt.observed.is_some() {
        EffectState::Confirmed
    } else if !attempt.started && record.state.terminal() {
        EffectState::Cancelled
    } else if !attempt.started {
        EffectState::Prepared
    } else if record.state == OperationState::Unknown {
        EffectState::Unknown
    } else if record.state.terminal() {
        // Submitted, and proved to have changed nothing.
        EffectState::Failed
    } else {
        EffectState::Submitting
    };
    record.effects.push(OperationEffect {
        id: attempt.binding.effect.clone(),
        provider: "native-handoff".into(),
        correlation_key: record.record_id.clone(),
        idempotency: IdempotencyMode::None,
        state,
        attempt: u64::from(attempt.started),
        compensates_effect_id: None,
        submission_generation: u64::from(attempt.started),
    });
    record.revision = record
        .revision
        .checked_add(attempt.events.len() as u64)
        .ok_or_else(Error::storage)?;
    record.updated_at = record.updated_at.max(attempt.at);
    if record.state == OperationState::Accepted {
        record.state = OperationState::Preparing;
        let b = &attempt.binding;
        return Ok(Some((b.attempt.clone(), b.until, b.worker.clone())));
    }
    Ok(None)
}

/// Cancellation, fencing and uncertain recovery still transition through
/// the pre-existing operation state trigger. Reify the historical worker
/// in that exceptional transaction only. This never grants a new lease.
pub(crate) fn recovery_worker(c: &Connection, id: &str) -> Result<()> {
    let Some(a) = get(c, id)? else { return Ok(()) };
    let b = &a.binding;
    crate::operations::update_operation(
        c,
        crate::operations::Prior::state(OperationState::Accepted),
        "UPDATE operations SET state='preparing',lease_owner=?2,lease_expires_at=?3,
                  worker_generation=1,worker_runtime=?4,worker_cleanup=0
               WHERE record_id=?1 AND command_type='session.handoff' AND state='accepted'
                 AND lease_owner IS NULL AND worker_generation=0",
        params![id, b.attempt, b.until, b.worker],
    )?;
    Ok(())
}

pub(crate) fn events(c: &Connection, record: &mut OperationRecord) -> Result<()> {
    if let Some(a) = get(c, &record.record_id)? {
        for id in &a.events {
            if record.causal_event_ids.len() < 100 {
                record.causal_event_ids.push(id.clone());
            } else {
                record.events_omitted += 1;
            }
        }
    }
    Ok(())
}

/// Existing resource predicates join an immutable original to its issued
/// attempt. The runtime owns these values. No SQLite result is retained.
pub(super) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    use rusqlite::{types::Value, Error as SqlError};
    crate::connection_control::preparation::register(c, owner)?;
    native_command::register(c, owner)?;
    media::register(c, owner)?;
    control::register(c, owner)?;
    let revisions = owner.clone();
    c.create_scalar_function(
        "connect_attempt_steps_v1",
        1,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(id) = ctx.get::<Option<String>>(0)? else {
                return Ok(0_i64);
            };
            let Some(owner) = revisions.upgrade() else {
                return Ok(0);
            };
            let Some(index) = owner.memberships.2 .2 .0.get() else {
                return Ok(0);
            };
            let records = index.records.read().map_err(|_| SqlError::InvalidQuery)?;
            Ok(records
                .by_record
                .get(&id)
                .map_or(0, |a| a.events.len() as i64))
        },
    )
    .map_err(err)?;
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_handoff_field_v1",
        2,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(id) = ctx.get::<Option<String>>(0)? else {
                return Ok(Value::Null);
            };
            let Some(owner) = owner.upgrade() else {
                return Ok(Value::Null);
            };
            let Some(index) = owner.memberships.2 .2 .0.get() else {
                return Ok(Value::Null);
            };
            let records = index.records.read().map_err(|_| SqlError::InvalidQuery)?;
            let Some(a) = records.by_record.get(&id) else {
                return Ok(Value::Null);
            };
            let b = &a.binding;
            Ok(match ctx.get::<String>(1)?.as_str() {
                "credential" => Value::Text(b.credential.clone()),
                "runtime" => Value::Text(b.runtime.clone()),
                "worker" => Value::Text(b.worker.clone()),
                "until" => Value::Integer(b.until),
                "attempt" => Value::Text(b.attempt.clone()),
                "effect" => Value::Text(b.effect.clone()),
                "plan" => Value::Text(b.plan.clone()),
                "selection" => Value::Text(b.selection.clone()),
                "hash" => Value::Text(b.hash.clone()),
                "started" => Value::Integer(i64::from(a.started)),
                "observed" => a.observed.clone().map_or(Value::Null, Value::Text),
                _ => return Err(SqlError::InvalidQuery),
            })
        },
    )
    .map_err(err)
}

pub(super) fn install(db: &Connection) -> Result<()> {
    native_command::install(db)?;
    control::install(db)?;
    db.execute_batch(
        "CREATE TEMP VIEW issued_native_handoffs AS
         SELECT n.operation_record_id,n.credential_id,n.runtime_epoch,n.original_digest,n.attempt_id,
                n.effect_id,n.plan_json,n.selection_json,n.plan_digest,n.started,n.applied_json,
                o.state AS operation_state,o.lease_owner,o.lease_expires_at,o.worker_runtime
           FROM main.native_handoffs n JOIN main.operations o ON o.record_id=n.operation_record_id
         UNION ALL
         SELECT record_id,connect_handoff_field_v1(record_id,'credential'),
                connect_handoff_field_v1(record_id,'runtime'),digest,
                connect_handoff_field_v1(record_id,'attempt'),
                connect_handoff_field_v1(record_id,'effect'),
                connect_handoff_field_v1(record_id,'plan'),
                connect_handoff_field_v1(record_id,'selection'),
                connect_handoff_field_v1(record_id,'hash'),
                connect_handoff_field_v1(record_id,'started'),
                connect_handoff_field_v1(record_id,'observed'),
                CASE WHEN state='accepted' THEN 'preparing' ELSE state END,
                CASE WHEN state='accepted' THEN connect_handoff_field_v1(record_id,'attempt') ELSE lease_owner END,
                CASE WHEN state='accepted' THEN connect_handoff_field_v1(record_id,'until') ELSE lease_expires_at END,
                CASE WHEN state='accepted' THEN connect_handoff_field_v1(record_id,'worker') ELSE worker_runtime END
           FROM handoff_operations WHERE command_type='session.handoff' AND connect_attempt_steps_v1(record_id)>0;
         CREATE TEMP VIEW handoff_effects AS
         SELECT id,operation_record_id,provider,correlation_key,idempotency_mode,state,
                attempt,submission_generation,observation_json,provider_ref
           FROM main.operation_effects
         UNION ALL
         SELECT connect_handoff_field_v1(record_id,'effect'),record_id,'native-handoff',record_id,'none',
                CASE WHEN connect_handoff_field_v1(record_id,'observed') IS NOT NULL THEN 'confirmed'
                     WHEN connect_handoff_field_v1(record_id,'started')=0 THEN
                          CASE WHEN state IN ('failed','cancelled') THEN 'cancelled' ELSE 'prepared' END
                     WHEN state='unknown' THEN 'unknown'
                     WHEN state IN ('failed','cancelled') THEN 'failed'
                     ELSE 'submitting' END,
                connect_handoff_field_v1(record_id,'started'),
                connect_handoff_field_v1(record_id,'started'),NULL,NULL
           FROM handoff_operations WHERE command_type='session.handoff' AND connect_attempt_steps_v1(record_id)>0;"
    ).map_err(err)
}

pub(crate) fn installed(c: &Connection) -> bool {
    crate::operations::application::installed(c).is_some()
}

pub(crate) struct Pending {
    before: Option<Arc<Attempt>>,
    streams: Vec<Arc<media::Projection>>,
    next: Arc<Attempt>,
    fact: Fact,
    owner: Arc<InstallationOwnership>,
}

pub(crate) fn stage(
    store: &Store,
    c: &Connection,
    record: &str,
    attempt: &str,
    effect: &str,
    step: Step,
) -> Result<Pending> {
    let owner = store.require_runtime_owner()?;
    let index = ledger(&owner)?;
    let before = get(c, record)?;
    let (credential, until) = match &step {
        Step::Reserve(b) => (Some(b.credential.as_str()), b.until),
        _ => (None, 0),
    };
    let (tenant, actor, room, mut progress, consultation) = if let Some(base) =
        control::basis(c, record, credential, until)?
    {
        base
    } else {
        c.query_row(
        "SELECT i.durable_tenant_k,i.durable_principal_k,v.conversation_k,
                o.operation_id,o.session_id,o.conversation_id,o.owner_id,
                m.participant_id,m.membership_epoch,o.digest,o.revision,o.state,
                json_extract(o.intent_json,'$.payload_extensions.consultation_record_id')
         FROM operations o JOIN operation_members m
           ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
         JOIN identities i ON i.id=o.owner_id JOIN conversations v ON v.id=o.conversation_id
         WHERE o.record_id=?1 AND o.command_type='session.handoff' AND o.ledger_version=1
           AND (o.state IN ('preparing','unknown') OR
                (o.state='accepted' AND o.worker_generation=0 AND o.lease_owner IS NULL))
           AND (?2 IS NULL OR (o.state='accepted' AND o.expires_at>=?3
              AND o.tombstoned=0 AND o.cancel_requested=0 AND EXISTS(
              SELECT 1 FROM credentials k WHERE k.id=?2 AND k.identity_id=o.owner_id AND k.revoked=0)
              AND NOT EXISTS(SELECT 1 FROM main.native_handoffs WHERE operation_record_id=o.record_id)
              AND NOT EXISTS(SELECT 1 FROM main.operation_effects WHERE operation_record_id=o.record_id)))",
        params![record,credential,until], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,Progress {
            record:record.into(),operation:r.get(3)?,command:"session.handoff".into(),
            session:r.get(4)?,conversation:r.get(5)?,issuer:r.get(6)?,participant:r.get(7)?,
            epoch:r.get(8)?,original_digest:r.get(9)?,previous:r.get(10)?,
            state:if r.get::<_,String>(11)?=="unknown"{OperationState::Unknown}else{OperationState::Preparing},
            cancelled_by:None,retirements:vec![],preparing:false,result:None,revision:0,
        },r.get::<_,Option<String>>(12)?)),
    ).map_err(err)?
    };
    progress.previous = progress
        .previous
        .checked_add(before.as_ref().map_or(0, |a| a.events.len() as u64))
        .ok_or_else(Error::storage)?;
    progress.revision = progress
        .previous
        .checked_add(1)
        .ok_or_else(Error::storage)?;
    let data = Evidence {
        tenant,
        actor,
        room,
        at: crate::now(),
        progress,
        attempt: attempt.into(),
        effect: effect.into(),
        step,
    };
    index
        .controls
        .read()
        .map_err(err)?
        .validates(&data, before.as_deref())?;
    let next = Arc::new(data.advance(before.as_deref())?);
    let streams = {
        let prior = index.media.read().map_err(err)?;
        media::fold(c, &prior, &next.binding, &data.step)?
    };
    for stream in &streams {
        store
            .authority_writer_boundary
            .stage_observed_stream(&stream.connection)?;
    }
    let env = Envelope {
        seal: data.seal(&index.signer)?,
        data,
    };
    let fact = env.data.fact(serde_json::to_vec(&env).map_err(err)?)?;
    let p = &next.progress;
    if !matches!(&env.data.step, Step::Begin) {
        store.authority_writer_boundary.stage_handoff_attempt(
            &p.session,
            record,
            matches!(&env.data.step, Step::Reserve(_)),
            consultation.as_deref(),
        )?;
    }
    if matches!(&env.data.step, Step::Applied { .. }) {
        for bystander in outside(&next.binding)? {
            store
                .authority_writer_boundary
                .stage_outside_audience(&bystander)?;
        }
    }
    store
        .authority_writer_boundary
        .movement_notice(OperationStateChange {
            owner_id: p.issuer.clone(),
            operation_id: p.operation.clone(),
            record_id: p.record.clone(),
            state: p.state.as_str().into(),
            revision: p.revision,
            conversation_id: Some(p.conversation.clone()),
            session_id: Some(p.session.clone()),
            progress: true,
        })?;
    Ok(Pending {
        before,
        next,
        fact,
        owner,
        streams,
    })
}

impl Pending {
    pub(crate) fn commit<T>(
        self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        approve: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.commit_with_issue(store, tx, || Ok(()), approve)
    }

    pub(crate) fn commit_with_issue<T>(
        self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        issue: impl FnOnce() -> Result<()>,
        approve: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let writer = self
            .owner
            .session_writer
            .get()
            .and_then(|b| b.durable.upgrade())
            .ok_or_else(Error::storage)?;
        let tx = MovementTransaction::new(tx);
        let debit = store.reserve_journal_deliveries(&tx, 1)?;
        // A duplicate begin or rejected debit must not spend the caller's
        // dispatch marker. The next operation is the first durable write.
        issue()?;
        writer.append_application(&tx, &self.fact).map_err(err)?;
        let ledger = ledger(&self.owner)?;
        let parent = ledger
            .controls
            .read()
            .map_err(err)?
            .parent(&self.next.progress.record);
        let change = occupancy::Publication::prepare(&self.next, parent.as_ref())?;
        let publication = receivers::Publication::from_attempt(&self.next, parent)?;
        let mut records = ledger.records.write().map_err(err)?;
        let record = self.next.progress.record.clone();
        let expected = match (records.by_record.get(&record), self.before.as_ref()) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !expected
            || !self.owner.current()
            || (self.next.observed.is_none() && self.next.binding.until <= crate::now())
        {
            return Err(Error::forbidden());
        }
        let streams = if self.streams.is_empty() {
            None
        } else {
            Some(ledger.media.write().map_err(err)?)
        };
        let receivers = publication
            .map(|change| {
                ledger
                    .receivers
                    .write()
                    .map(|index| (index, change))
                    .map_err(err)
            })
            .transpose()?;
        let approved = approve()?;
        tx.commit().map_err(err)?;
        debit.committed();
        if let Some(mut index) = streams {
            for stream in &self.streams {
                index.insert(stream.connection.clone(), stream.clone());
            }
        }
        let session = self.next.progress.session.clone();
        records.publish(record, self.next, change);
        if let Some((mut index, change)) = receivers {
            index.publish(change);
        }
        drop(records);
        for stream in &self.streams {
            stream.publish(&self.owner, &session);
        }
        Ok(approved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reservation() -> Evidence {
        let (hash, plan) =
            crate::transitions::digest(&serde_json::json!({"operation_id":"record"})).unwrap();
        Evidence {
            tenant: 11,
            actor: 20,
            room: 31,
            at: 10,
            attempt: "attempt".into(),
            effect: "effect".into(),
            progress: Progress {
                record: "record".into(),
                operation: "operation".into(),
                command: "session.handoff".into(),
                session: "session".into(),
                conversation: "room".into(),
                issuer: "issuer".into(),
                participant: "participant".into(),
                epoch: 3,
                state: OperationState::Preparing,
                cancelled_by: None,
                retirements: vec![],
                original_digest: "source".into(),
                previous: 1,
                preparing: false,
                result: None,
                revision: 2,
            },
            step: Step::Reserve(Binding {
                credential: "credential".into(),
                runtime: "boot-a".into(),
                worker: "worker".into(),
                until: 30,
                attempt: "attempt".into(),
                effect: "effect".into(),
                plan,
                selection: "[]".into(),
                hash,
            }),
        }
    }

    fn next(value: &mut Evidence, step: Step) {
        value.progress.previous = value.progress.revision;
        value.progress.revision += 1;
        value.step = step;
    }

    #[test]
    fn replay_requires_reserve_before_begin_and_never_allows_another_dispatch() {
        let mut value = reservation();
        let reserved = value.advance(None).unwrap();
        assert!(!reserved.started);
        // The same publication is used for replay and for a live commit.
        let mut index = Attempts::default();
        assert!(!index.contains("boot-a", "session"));
        index.publish(
            "record".into(),
            Arc::new(value.advance(None).unwrap()),
            occupancy::Publication::prepare(&reserved, None).unwrap(),
        );
        assert!(index.contains("boot-a", "session"));
        assert!(!index.contains("boot-b", "session"));
        assert!(!index.contains("boot-a", "unrelated"));
        assert!(value.advance(Some(&reserved)).is_err());
        next(&mut value, Step::Begin);
        assert!(value.advance(None).is_err());
        let started = value.advance(Some(&reserved)).unwrap();
        assert!(started.started);
        assert!(value.advance(Some(&started)).is_err());
        next(&mut value,Step::Applied {
            media:vec![],
            observation:serde_json::json!({"participant_handoff":{"operation_id":"record","session":"session"}}).to_string(),
            public:serde_json::json!({"operation_id":"operation","native_handoff_applied":true}).to_string(),
        });
        value.progress.state = OperationState::Unknown;
        assert!(value.advance(Some(&reserved)).is_err());
        let observed = value.advance(Some(&started)).unwrap();
        assert!(observed.observed.is_some());
        assert_eq!(observed.events.len(), 3);
        assert!(value.advance(Some(&observed)).is_err());
    }

    #[test]
    fn changed_attempt_effect_epoch_or_expired_reservation_never_rebinds() {
        let mut value = reservation();
        let reserved = value.advance(None).unwrap();
        value.at = reserved.binding.until;
        assert!(value.advance(None).is_err());
        value.at = 11;
        next(&mut value, Step::Begin);
        value.attempt = "replacement".into();
        assert!(value.advance(Some(&reserved)).is_err());
        value.attempt = "attempt".into();
        value.effect = "replacement".into();
        assert!(value.advance(Some(&reserved)).is_err());
        value.effect = "effect".into();
        value.progress.epoch += 1;
        assert!(value.advance(Some(&reserved)).is_err());
    }

    /// A prepared handoff keeps the credential it was reserved with: no later
    /// step carries one, a second reservation is refused whatever it names,
    /// and a saved reservation with another credential no longer bears its seal.
    #[test]
    fn a_prepared_handoffs_credential_cannot_be_changed() {
        let mut value = reservation();
        let reserved = value.advance(None).unwrap();
        assert_eq!(reserved.binding.credential, "credential");

        let mut other = reservation();
        let Step::Reserve(binding) = &mut other.step else {
            unreachable!()
        };
        binding.credential = "another".into();
        for revision in [2, 3] {
            other.progress.previous = revision - 1;
            other.progress.revision = revision;
            let refused = other.advance(Some(&reserved)).err().unwrap();
            assert_eq!(refused.code, "reconciliation-required", "{revision}");
        }
        assert_eq!(reserved.binding.credential, "credential");

        next(&mut value, Step::Begin);
        let started = value.advance(Some(&reserved)).unwrap();
        assert!(Arc::ptr_eq(&started.binding, &reserved.binding));
        assert_eq!(started.binding.credential, "credential");
        next(&mut other, Step::Begin);
        other.progress = value.progress.clone();
        assert!(other.advance(Some(&started)).is_err());

        let signer = Seal::new_from_slice(&[7; 32]).unwrap();
        let first = reservation();
        let mut changed = reservation();
        let Step::Reserve(binding) = &mut changed.step else {
            unreachable!()
        };
        binding.credential = "another".into();
        assert_ne!(first.seal(&signer).unwrap(), changed.seal(&signer).unwrap());
    }

    #[test]
    fn attempt_deliveries_are_issuer_bound_and_replay_checks_the_exact_body() {
        let data = reservation();
        let signer = Seal::new_from_slice(&[7; 32]).unwrap();
        let mut sealed = Envelope {
            seal: data.seal(&signer).unwrap(),
            data,
        };
        let mut entry = Entry {
            seq: 10,
            fact: sealed
                .data
                .fact(serde_json::to_vec(&sealed).unwrap())
                .unwrap(),
        };
        let decoded = decode(&entry).unwrap();
        assert_eq!(decoded.data.seal(&signer).unwrap(), decoded.seal);
        entry.fact.deliveries[0].recipient_k += 1;
        assert!(decode(&entry).is_err());
        sealed.data.attempt = "substituted".into();
        assert_ne!(sealed.data.seal(&signer).unwrap(), sealed.seal);
        sealed.data.progress.revision += 1;
        assert!(sealed.data.fact(vec![]).is_err());
    }
}
