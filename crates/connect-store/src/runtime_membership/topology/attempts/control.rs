//! Admission, refusal, cancellation and recovery of an installed native
//! handoff. One sealed fact owns a decision and its target transition.
//! No terminal decision can create another physical submission privilege.
use super::*;
use crate::transitions::rows::Saved;
use connect_durable::session_journal::SUBJECT_NATIVE_CONTROL;
use std::collections::{BTreeMap, BTreeSet};

use crate::transitions::{
    consultation_owner::{self, Moment},
    private_execution as private,
};
mod bridge;
mod evidence;
mod finished;
pub(super) use bridge::{install, register};
pub(crate) use evidence::{attributed, observe_terminal};
pub(crate) use finished::finish;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Admission {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub returning: Option<private::Return>,
    pub tenant: String,
    pub runtime: String,
    pub connection: Option<String>,
    pub expected: u64,
    pub expires: i64,
    pub intent: String,
    pub members: BTreeMap<String, (String, u64)>,
    pub connections: BTreeMap<String, u64>,
    pub endpoints: BTreeMap<String, u64>,
    pub model: Option<(String, String)>,
    pub resources: Vec<(String, String, u64)>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decision {
    pub record: String,
    pub command: String,
    pub operation: String,
    pub digest: String,
    pub intent: String,
    pub result: serde_json::Value,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Change {
    Admit(Admission),
    Settle {
        problem: Option<serde_json::Value>,
        /// The media engine proved that the submitted switch changed nothing.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        not_applied: bool,
        /// The result of a consultation whose switch is recorded, but whose
        /// completion was not. The server stopped in between.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        switched: Option<serde_json::Value>,
    },
    Decision(Decision),
    Evidence(evidence::Observation),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Control {
    tenant: i64,
    actor: i64,
    room: i64,
    at: i64,
    progress: Progress,
    change: Change,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    data: Control,
    seal: [u8; 32],
}

impl Control {
    fn sign(&self, key: &Seal) -> Result<[u8; 32]> {
        let mut mac = key.clone();
        mac.update(&serde_json::to_vec(&("connect-native-control/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }
    fn name(&self) -> String {
        match &self.change {
            Change::Admit(_) => self.progress.operation.clone(),
            Change::Decision(d) => d.operation.clone(),
            Change::Settle { .. } => self.event_id(),
            Change::Evidence(e) => e.id.clone(),
        }
    }
    fn event_id(&self) -> String {
        let p = &self.progress;
        let id = match &self.change {
            Change::Decision(d) => &d.record,
            _ => &p.record,
        };
        format!(
            "native_control_{}_{}",
            hex::encode(Sha256::digest(id.as_bytes())),
            p.revision
        )
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let p = &self.progress;
        if self.actor <= 0
            || self.tenant <= 0
            || self.room <= 0
            || self.at <= 0
            || !matches!(
                p.command.as_str(),
                "session.handoff" | "session.consult" | "session.consult.return"
            )
            || p.epoch == 0
            || p.operation.is_empty()
            || p.record.is_empty()
            || p.cancelled_by.is_some()
            || !p.retirements.is_empty()
            || p.result.is_some()
            || p.preparing
            || p.revision == 0
            || p.revision >= 9_007_199_254_740_991
            || p.previous.checked_add(1) != Some(p.revision)
        {
            return Err(Error::storage());
        }
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.room),
            session_k: None,
            subject_kind: SUBJECT_NATIVE_CONTROL,
            subject_k: connect_durable::movement_ledger::session_address(
                self.tenant,
                self.actor,
                &p.record,
            ),
            phase: Phase::Immediate {
                mutation_id: self.name(),
                digest: Sha256::digest(&body).into(),
            },
            revision: Some(p.revision as i64),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            deliveries: if matches!(self.change, Change::Evidence(_)) {
                Vec::new()
            } else {
                vec![Delivery {
                    recipient_k: self.actor,
                    membership_epoch: Some(p.epoch.try_into().map_err(err)?),
                    projection: 1,
                }]
            },
            body,
        })
    }
}
fn decode(entry: &Entry) -> Result<Signed> {
    let env: Signed = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if env.data.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(env)
}

impl Store {
    pub fn check_native_control(entry: &Entry) -> Result<()> {
        if finished::matches(&entry.fact.body) {
            return finished::check(entry);
        }
        decode(entry).map(|_| ())
    }
}

pub(crate) fn projection(body: &[u8]) -> Result<(Progress, String, &'static str)> {
    if finished::matches(body) {
        return finished::projection(body);
    }
    let env: Signed = serde_json::from_slice(body).map_err(err)?;
    let id = env.data.event_id();
    let mut p = env.data.progress;
    let kind = match env.data.change {
        Change::Admit(_) => "operation_accepted",
        Change::Decision(d) if d.result["disposition"] == "already_terminal" => {
            p.operation = d.operation;
            p.record = d.record;
            p.command = d.command;
            p.state = OperationState::Completed;
            "operation_decision"
        }
        _ => "operation_updated",
    };
    Ok((p, id, kind))
}

#[derive(Clone)]
struct Original {
    admission: Arc<Admission>,
    scope: (i64, i64, i64),
    progress: Progress,
    created: i64,
    updated: i64,
    // Physical steps have their own sequence of immutable receipts.
    revision: u64,
    cancelled: bool,
    problem: Option<serde_json::Value>,
    result: Option<serde_json::Value>,
    events: Vec<(u64, String)>,
}
#[derive(Default)]
pub(crate) struct State {
    originals: HashMap<String, Arc<Original>>,
    names: HashMap<(String, String, String), String>,
    snapshots: HashMap<(String, String, String), Vec<(i64, String)>>,
    operation_ids: std::collections::HashSet<String>,
    decisions: HashMap<String, (String, Arc<Decision>, i64, String)>,
    // Late answers about commands that finished in another owner's domain.
    finished: HashMap<String, Arc<finished::Finished>>,
    observations: evidence::Observations,
    resources: HashMap<(String, String, String), (String, u64)>,
    open: BTreeSet<String>,
}
struct Update {
    abort_original: bool,
    observation: Option<evidence::Observation>,
    original: Arc<Original>,
    decision: Option<(Arc<Decision>, i64, String)>,
    added: bool,
    released: bool,
}

pub(crate) struct Parent {
    pub(crate) scope: (i64, i64, i64),
    pub(crate) admission: Arc<Admission>,
    pub(crate) progress: Progress,
    pub(crate) revision: u64,
    pub(crate) created: i64,
}
impl Parent {
    /// The Session reservation this movement was signed with. Admission takes
    /// the next one only after the movement before it settled, so it orders the
    /// handoffs of one Session, and replay restores it unchanged.
    pub(crate) fn turn(&self) -> Result<u64> {
        self.admission
            .resources
            .iter()
            .find(|(kind, id, _)| kind == "session" && *id == self.progress.session)
            .map(|(_, _, generation)| *generation)
            .ok_or_else(Error::storage)
    }
}
pub(crate) fn parent(c: &Connection, id: &str) -> Result<Option<Parent>> {
    read(c, |s| s.parent(id))
}

/// Signed original and its latest state, copied under one control read.
pub(crate) fn session_parent(owner: &InstallationOwnership, id: &str) -> Result<Option<Parent>> {
    Ok(ledger(owner)?.controls.read().map_err(err)?.parent(id))
}

/// The decided state of one original, for a reader with no SQL snapshot.
pub(crate) fn state(owner: &InstallationOwnership, id: &str) -> Result<Option<OperationState>> {
    let state = ledger(owner)?.controls.read().map_err(err)?;
    Ok(state.state(id))
}

/// The outcome of a submitted effect is still to be reported. Only journal
/// facts decide this, so replay selects the same state.
pub(crate) fn reporting(c: &Connection, id: &str) -> Result<bool> {
    Ok(get(c, id)?.is_some_and(|a| a.started)
        || private::physical(c, id)?.is_some_and(|a| a.reporting))
}

/// This original was cancelled or stopped, and what it started has yet to
/// report its end. It may not be used for anything new.
pub(crate) fn ending(c: &Connection, id: &str) -> Result<bool> {
    Ok(read(c, |s| s.state(id))? == Some(OperationState::Preparing))
}

/// `unknown` is this original's final result, not only what can be read now.
pub(crate) fn finished_unknown(c: &Connection, id: &str) -> Result<bool> {
    Ok(read(c, |s| s.state(id))? == Some(OperationState::Unknown))
}

/// A cancelled original without a final result.
pub(crate) fn cancelling(c: &Connection, id: &str) -> Result<bool> {
    Ok(read(c, |s| {
        s.originals.get(id).map(|o| {
            o.cancelled
                && !o.progress.state.terminal()
                && o.progress.state != OperationState::Unknown
        })
    })?
    .unwrap_or(false))
}

impl Original {
    fn parent(&self) -> Parent {
        Parent {
            scope: self.scope,
            admission: self.admission.clone(),
            progress: self.progress.clone(),
            revision: self.revision,
            created: self.created,
        }
    }

    fn matches(&self, p: &Progress, scope: (i64, i64, i64)) -> bool {
        let a = &self.progress;
        self.scope == scope
            && a.record == p.record
            && a.operation == p.operation
            && a.command == p.command
            && a.conversation == p.conversation
            && a.session == p.session
            && a.issuer == p.issuer
            && a.participant == p.participant
            && a.epoch == p.epoch
            && a.original_digest == p.original_digest
    }

    fn row(&self, decision: Option<(&Decision, i64, &str)>, reserved: bool) -> Saved {
        let p = &self.progress;
        let a = &self.admission;
        let mut value = Saved {
            record: OperationRecord {
                operation_id: p.operation.clone(),
                record_id: p.record.clone(),
                command_type: p.command.clone(),
                conversation_id: Some(p.conversation.clone()),
                session_id: Some(p.session.clone()),
                connection_id: a.connection.clone(),
                expected_revision: Some(a.expected),
                subscription_record_id: None,
                state: p.state,
                revision: self.revision,
                expires_at: Some(a.expires),
                created_at: self.created,
                updated_at: self.updated,
                cancel_requested: self.cancelled,
                result: self.result.clone(),
                problem: self.problem.clone(),
                effects: vec![],
                causal_event_ids: vec![],
                custody: None,
                events_omitted: 0,
            },
            tenant: a.tenant.clone(),
            owner: p.issuer.clone(),
            digest: p.original_digest.clone(),
            intent: Some(a.intent.clone()),
            ledger: true,
            control: false,
            initial_telephone: false,
            native: false,
            native_stream: false,
            received_dtmf: false,
            native_consultation: false,
            native_provider: false,
            native_return: false,
            native_handoff: reserved && p.command == "session.handoff",
            unsupported_handoff_model: a.model.as_ref().is_some_and(|(hash, data)| {
                crate::transitions::handoff_model::incarnation(hash, data).is_none()
            }),
            native_replacement: false,
            telephone_commit_attempt: false,
            native_decision: false,
            tombstoned: false,
            generation: 0,
            worker: None,
            lease_until: None,
            runtime: None,
            cleanup: false,
        };
        if let Some((d, at, event)) = decision {
            value.record.record_id = d.record.clone();
            value.record.operation_id = d.operation.clone();
            value.record.command_type = d.command.clone();
            value.record.created_at = at;
            value.record.updated_at = at;
            value.record.state = OperationState::Completed;
            value.record.revision = 1;
            value.record.expires_at = None;
            value.record.expected_revision = None;
            value.record.connection_id = None;
            value.record.cancel_requested = false;
            value.record.result = Some(d.result.clone());
            value.record.problem = None;
            value.record.causal_event_ids.push(event.into());
            value.ledger = false;
            value.native_handoff = false;
            value.unsupported_handoff_model = false;
            value.digest = d.digest.clone();
            value.intent = Some(d.intent.clone());
        }
        value
    }
}

impl State {
    #[cfg(test)]
    fn prepare(&self, data: &Control, attempt: Option<&Attempt>) -> Result<Update> {
        self.prepare_step(data, attempt, None, None)
    }
    fn prepare_step(
        &self,
        data: &Control,
        attempt: Option<&Attempt>,
        private: Option<private::Physical>,
        standing: Option<private::standing::Standing>,
    ) -> Result<Update> {
        if (attempt.is_some() && data.progress.command != "session.handoff")
            || (private.is_some() && data.progress.command == "session.handoff")
        {
            return Err(Error::storage());
        }
        let p = &data.progress;
        let scope = (data.tenant, data.actor, data.room);
        let prior = self.originals.get(&p.record);
        let same_original = prior.is_some_and(|base| base.matches(p, scope));
        let mut decision = None;
        let mut added = false;
        let mut released = false;
        let mut abort_original = false;
        let mut next = match (&data.change, prior) {
            (Change::Admit(a), None)
                if attempt.is_none()
                    && private.is_none()
                    && p.state == OperationState::Accepted
                    && p.previous == 0 =>
            {
                let mut value: serde_json::Value = serde_json::from_str(&a.intent).map_err(err)?;
                if a.tenant.is_empty()
                    || a.runtime.is_empty()
                    || a.expires <= data.at
                    || a.resources.is_empty()
                    || value["intent"]["type"] != p.command
                    || (a.returning.is_some() != (p.command == "session.consult.return"))
                    || a.returning.as_ref().is_some_and(|r| {
                        value["intent"]["consultation_record_id"] != r.target.source
                            || r.credential.is_empty()
                            || r.target.source == p.record
                    })
                    || value["session_id"] != p.session
                    || value["conversation_id"] != p.conversation
                    || value["expected_revision"] != a.expected
                    || value["expires_at"] != a.expires
                    || crate::transitions::digest(&value)?
                        != (p.original_digest.clone(), a.intent.clone())
                    || a.members.get(&p.participant) != Some(&(p.issuer.clone(), p.epoch))
                    || self.names.contains_key(&(
                        a.tenant.clone(),
                        p.issuer.clone(),
                        p.operation.clone(),
                    ))
                    || self.decisions.contains_key(&p.record)
                    || self.finished.contains_key(&p.record)
                {
                    return Err(Error::storage());
                }
                // Both live staging and replay must select the same v3 command
                // from the original scope. A valid digest alone does not bind
                // an independently substituted connection or reservation list.
                if value
                    .as_object_mut()
                    .ok_or_else(Error::storage)?
                    .insert(
                        "operation_id".into(),
                        serde_json::Value::String(p.operation.clone()),
                    )
                    .is_some()
                {
                    return Err(Error::storage());
                }
                let mut request: connect_protocol::transitions::TransitionRequest =
                    serde_json::from_value(value).map_err(err)?;
                request.normalize().map_err(err)?;
                if a.connection != request.connection_id
                    || a.members
                        .values()
                        .any(|(id, epoch)| id.is_empty() || *epoch == 0)
                    || a.connections.values().any(|generation| *generation == 0)
                    || request
                        .intent
                        .candidate()
                        .is_some_and(|candidate| !a.connections.contains_key(candidate))
                    || !crate::transitions::handoff_control::footprint(
                        &p.session,
                        a.connection.as_deref(),
                        &p.conversation,
                        &request.intent,
                    )
                    .eq(a
                        .resources
                        .iter()
                        .map(|(kind, key, _)| (kind.as_str(), key.as_str())))
                {
                    return Err(Error::storage());
                }
                crate::transitions::handoff_control::select_admission(
                    &request, a, &p.issuer, data.at, standing,
                )?;
                for (kind, key, generation) in &a.resources {
                    if *generation == 0
                        || *generation > 9_007_199_254_740_991
                        || self
                            .resources
                            .get(&(a.tenant.clone(), kind.clone(), key.clone()))
                            .is_some_and(|(_, g)| g >= generation)
                    {
                        return Err(Error::storage());
                    }
                }
                added = true;
                Original {
                    admission: Arc::new(a.clone()),
                    scope,
                    progress: p.clone(),
                    created: data.at,
                    updated: data.at,
                    revision: 1,
                    cancelled: false,
                    problem: None,
                    result: None,
                    events: vec![],
                }
            }
            (_, Some(base)) if same_original => {
                let mut result = (**base).clone();
                let started =
                    attempt.is_some_and(|a| a.started) || private.is_some_and(|v| v.spent);
                let previous = base.revision
                    + attempt.map_or(0, |a| a.events.len() as u64)
                    + private.map_or(0, |v| v.steps);
                let expected = match &data.change {
                    Change::Evidence(e) => {
                        self.observations.validate(e, base, p)?;
                        return Ok(Update {
                            abort_original: false,
                            original: base.clone(),
                            observation: Some(e.clone()),
                            decision: None,
                            added: false,
                            released: false,
                        });
                    }
                    Change::Settle {
                        problem,
                        not_applied,
                        switched,
                    } => {
                        // Only a submitted switch without a result can have
                        // been proved to change nothing.
                        if *not_applied
                            && (private.is_some()
                                || !attempt.is_some_and(|a| a.started && a.observed.is_none()))
                        {
                            return Err(Error::storage());
                        }
                        if switched.is_some()
                            && (p.command != "session.consult" || *not_applied || problem.is_some())
                        {
                            return Err(Error::storage());
                        }
                        let started = started && !not_applied;
                        if base.progress.state.terminal()
                            || base.progress.state == OperationState::Unknown
                            || (started && problem.is_some())
                        {
                            return Err(Error::storage());
                        }
                        result.problem = problem.clone();
                        result.result = switched.clone();
                        if let Some(outcome) = switched {
                            // Live staging and sealed replay load the physical
                            // attempt by this exact original. Spending the
                            // provider or merely beginning is not a switch.
                            applied_consultation(
                                base.cancelled,
                                same_original
                                    && p.previous == previous
                                    && p.previous.checked_add(1) == Some(p.revision),
                                outcome.is_object()
                                    && private.is_some_and(|a| {
                                        a.switched && a.spent && !a.unchanged && !a.provider_only
                                    }),
                            )?
                        } else if p.state == OperationState::Preparing
                            && base.progress.state == OperationState::Accepted
                            && attempt.is_none()
                            && private.is_some_and(|v| v.provider_only)
                        {
                            // It stopped before its media switch. Its provider
                            // still has to report its own end.
                            OperationState::Preparing
                        } else if started {
                            OperationState::Unknown
                        } else if base.cancelled {
                            OperationState::Cancelled
                        } else {
                            OperationState::Failed
                        }
                    }
                    Change::Decision(d) => {
                        if d.record == p.record
                            || self.originals.contains_key(&d.record)
                            || self.decisions.contains_key(&d.record)
                            || self.finished.contains_key(&d.record)
                            || self.names.contains_key(&(
                                base.admission.tenant.clone(),
                                p.issuer.clone(),
                                d.operation.clone(),
                            ))
                            || d.result["target_operation_id"] != p.operation
                            || crate::transitions::digest(
                                &serde_json::from_str(&d.intent).map_err(err)?,
                            )? != (d.digest.clone(), d.intent.clone())
                        {
                            return Err(Error::storage());
                        }
                        decision = Some((Arc::new(d.clone()), data.at, data.event_id()));
                        if d.result["disposition"] == "already_terminal" {
                            if d.command == "operation.reconcile" {
                                let wire: serde_json::Value =
                                    serde_json::from_str(&d.intent).map_err(err)?;
                                let id = d.result["evidence_id"]
                                    .as_str()
                                    .ok_or_else(Error::storage)?;
                                if wire["evidence_id"] != id
                                    || wire["outcome"] != d.result["state_at_decision"]
                                    || !self.observations.attributed(
                                        &p.record,
                                        id,
                                        base.progress.state,
                                    )
                                {
                                    return Err(Error::storage());
                                }
                            }
                            if !matches!(
                                d.command.as_str(),
                                "operation.cancel" | "operation.reconcile"
                            ) || (!base.progress.state.terminal()
                                && d.result["state_at_decision"] != "completed")
                                || p.previous != 0
                                || p.state != OperationState::Completed
                            {
                                return Err(Error::storage());
                            }
                            return Ok(Update {
                                abort_original: false,
                                observation: None,
                                original: base.clone(),
                                decision,
                                added: false,
                                released: false,
                            });
                        }
                        if d.command != "operation.cancel" || base.progress.state.terminal() {
                            return Err(Error::storage());
                        }
                        let Cancellation {
                            state: chosen,
                            disposition,
                            abort,
                        } = cancel_outcome(
                            base.progress.state,
                            started,
                            attempt.is_some_and(|a| a.started)
                                || private.is_some_and(|v| v.reporting),
                            d.result["target_operation_id"] == p.operation,
                        )?;
                        let state = chosen.as_str();
                        if d.result["state_at_decision"] != state
                            || d.result["disposition"] != disposition
                        {
                            return Err(Error::storage());
                        }
                        // One request holds the only abort privilege.
                        abort_original = abort && !base.cancelled;
                        result.cancelled = true;
                        chosen
                    }
                    _ => return Err(Error::storage()),
                };
                if p.state != expected || p.previous != previous {
                    return Err(Error::storage());
                }
                released = expected.terminal();
                result.progress = p.clone();
                result.revision += 1;
                result.updated = data.at;
                result
            }
            _ => return Err(Error::storage()),
        };
        next.events.push((p.revision, data.event_id()));
        Ok(Update {
            abort_original,
            observation: None,
            original: Arc::new(next),
            decision,
            added,
            released,
        })
    }
    fn publish(&mut self, next: Update) {
        let item = next.original;
        let p = &item.progress;
        let a = &item.admission;
        if next.added {
            self.snapshots
                .entry((a.tenant.clone(), p.issuer.clone(), p.conversation.clone()))
                .or_default()
                .push((item.created, p.record.clone()));
            self.names.insert(
                (a.tenant.clone(), p.issuer.clone(), p.operation.clone()),
                p.record.clone(),
            );
            self.operation_ids.insert(p.operation.clone());
            for (kind, key, generation) in &a.resources {
                self.resources.insert(
                    (a.tenant.clone(), kind.clone(), key.clone()),
                    (p.record.clone(), *generation),
                );
            }
            self.open.insert(p.record.clone());
        }
        if let Some(e) = next.observation {
            self.observations.publish(&p.record, e);
            return;
        }
        if next.released {
            self.open.remove(&p.record);
        }
        if let Some((d, at, event)) = next.decision {
            self.snapshots
                .entry((a.tenant.clone(), p.issuer.clone(), p.conversation.clone()))
                .or_default()
                .push((at, d.record.clone()));
            self.names.insert(
                (a.tenant.clone(), p.issuer.clone(), d.operation.clone()),
                d.record.clone(),
            );
            self.operation_ids.insert(d.operation.clone());
            self.decisions
                .insert(d.record.clone(), (p.record.clone(), d, at, event));
        }
        self.originals.insert(p.record.clone(), item);
    }
}

impl State {
    pub(super) fn replay(
        &mut self,
        c: &Connection,
        key: &Seal,
        entry: &Entry,
        attempts: &HashMap<String, Arc<Attempt>>,
        private: &mut private::Replay,
    ) -> Result<()> {
        if finished::matches(&entry.fact.body) {
            return self.replay_finished(c, key, entry, private);
        }
        let signed = decode(entry)?;
        let d = &signed.data;
        if d.sign(key)? != signed.seal {
            return Err(Error::storage());
        }
        let p = &d.progress;
        if let Change::Admit(a) = &d.change {
            let issuer = private.original_issuer(c, entry.seq, &p.issuer)?;
            let room = private.original_room(
                c,
                entry.seq,
                &p.conversation,
                &a.tenant,
                (d.tenant, d.room),
            )?;
            let reused: bool = c
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM operations WHERE record_id=?1)",
                    [&p.record],
                    |r| r.get(0),
                )
                .map_err(err)?;
            if !room {
                return crate::ephemeral_journal::recovering(
                    "native-control-room",
                    Err(Error::storage()),
                );
            }
            if reused || issuer.tenant_id != a.tenant || issuer.keys != Some((d.tenant, d.actor)) {
                return Err(Error::storage());
            }
        }
        let change = self.prepare_step(
            d,
            attempts.get(&p.record).map(Arc::as_ref),
            private.physical(&p.record),
            None,
        )?;
        if change.added {
            private.restore_parent(c, &change.original.parent(), entry.seq)?;
        }
        self.publish(change);
        Ok(())
    }
    pub(super) fn state(&self, id: &str) -> Option<OperationState> {
        self.originals.get(id).map(|o| o.progress.state)
    }

    pub(crate) fn parent(&self, id: &str) -> Option<Parent> {
        self.originals.get(id).map(|o| o.parent())
    }

    pub(super) fn validates(&self, d: &Evidence, prior: Option<&Attempt>) -> Result<bool> {
        let p = &d.progress;
        let Some(base) = self.originals.get(&p.record) else {
            return Ok(false);
        };
        if !base.matches(p, (d.tenant, d.actor, d.room))
            || base.progress.state.terminal()
            || base.revision + prior.map_or(0, |a| a.events.len() as u64) != p.previous
            || (p.state == OperationState::Unknown)
                != (base.progress.state == OperationState::Unknown)
            || (base.cancelled && !matches!(&d.step, Step::Applied { .. }))
            || matches!(&d.step,Step::Reserve(b) if b.until>base.admission.expires)
        {
            return Err(Error::storage());
        }
        Ok(true)
    }
    pub(super) fn restore_budget(&self, owner: &InstallationOwnership) {
        owner
            .facts()
            .session_budget()
            .restore_handoffs(self.open.len() as u64);
    }
}
fn read<T>(c: &Connection, access: impl FnOnce(&State) -> Option<T>) -> Result<Option<T>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let Some(index) = owner.memberships.2 .2 .0.get() else {
        return Ok(None);
    };
    let live = index.controls.read().map_err(err)?;
    let result = access(&live);
    if result.is_some() {
        crate::authority_facts::used_process_state();
    }
    Ok(result)
}
pub(super) fn basis(
    c: &Connection,
    id: &str,
    credential: Option<&str>,
    until: i64,
) -> Result<Option<(i64, i64, i64, Progress, Option<String>)>> {
    let Some(base) = read(c, |s| s.originals.get(id).cloned())? else {
        return Ok(None);
    };
    if base.progress.state.terminal() || super::super::settled(c, id)?.is_some() {
        return Err(Error::forbidden());
    }
    if let Some(credential) = credential {
        if base.cancelled
            || base.admission.expires < until
            || base.progress.state != OperationState::Accepted
            || crate::identity::actor_from_connection(c, credential)?.identity_id
                != base.progress.issuer
        {
            return Err(Error::forbidden());
        }
    }
    let (tenant, actor, room) = base.scope;
    let mut p = base.progress.clone();
    p.previous = base.revision;
    if p.state == OperationState::Accepted {
        p.state = OperationState::Preparing;
    }
    let intent: serde_json::Value = serde_json::from_str(&base.admission.intent).map_err(err)?;
    let consultation = intent["payload_extensions"]["consultation_record_id"]
        .as_str()
        .map(str::to_owned);
    Ok(Some((tenant, actor, room, p, consultation)))
}
/// Classification chooses a reader only. The caller still authenticates
/// the actual issuer, original and authority chain in its snapshot.
pub(crate) fn candidate(c: &Connection, id: &str) -> Result<bool> {
    Ok(read(c, |s| s.operation_ids.contains(id).then_some(()))?.is_some())
}
/// Return candidate IDs only. The common snapshot renderer still verifies
/// current member epochs, decision ancestry and all source scopes.
pub(crate) fn snapshot_ids(
    c: &Connection,
    actor: &crate::Actor,
    cid: &str,
) -> Result<Vec<(i64, String)>> {
    actor.require("operation.get")?;
    let tenant =
        crate::authority_facts::tenant(c, &actor.identity_id)?.ok_or_else(Error::forbidden)?;
    let key = (tenant, actor.identity_id.clone(), cid.into());
    Ok(read(c, |s| {
        Some(s.snapshots.get(&key).cloned().unwrap_or_default())
    })?
    .unwrap_or_default())
}
pub(crate) fn find(c: &Connection, tenant: &str, issuer: &str, id: &str) -> Result<Option<String>> {
    read(c, |s| {
        s.names
            .get(&(tenant.into(), issuer.into(), id.into()))
            .cloned()
    })
}
pub(crate) fn admission(c: &Connection, id: &str) -> Result<Option<Arc<Admission>>> {
    read(c, |s| s.originals.get(id).map(|o| o.admission.clone()))
}
pub(crate) fn row(c: &Connection, id: &str, events: bool) -> Result<Option<Saved>> {
    if let Some(answer) = read(c, |s| s.finished.get(id).cloned())? {
        return Ok(Some(answer.row()));
    }
    let Some((item, decision)) = read(c, |s| {
        let decision = s.decisions.get(id);
        let record = decision.map_or(id, |d| d.0.as_str());
        s.originals
            .get(record)
            .map(|o| (o.clone(), decision.cloned()))
    })?
    else {
        return Ok(None);
    };
    let attempt = get(c, id)?;
    let mut value = item.row(
        decision
            .as_ref()
            .map(|(_, d, at, event)| (d.as_ref(), *at, event.as_str())),
        attempt.is_some(),
    );
    let private_events = if decision.is_none() && item.progress.command != "session.handoff" {
        private::hydrate(c, &mut value)?
    } else {
        Vec::new()
    };
    if events && decision.is_none() {
        let mut ids = item.events.clone();
        ids.extend(private_events);
        if let Some(a) = attempt {
            for (n, event) in a.events.iter().enumerate() {
                let revision = if n == 2 {
                    a.progress.revision
                } else {
                    n as u64 + 2
                };
                ids.push((revision, event.clone()));
            }
        }
        ids.sort_by_key(|x| x.0);
        value.record.events_omitted = ids.len().saturating_sub(100) as u64;
        value.record.causal_event_ids = ids
            .into_iter()
            .skip(value.record.events_omitted as usize)
            .map(|x| x.1)
            .collect();
    }
    Ok(Some(value))
}
pub(crate) fn decision(c: &Connection, id: &str) -> Result<Option<(String, String)>> {
    if let Some(target) = private::sip::decision(c, id)? {
        return Ok(Some(target));
    }
    if let Some(target) = crate::transitions::native_command::decision(c, id)? {
        return Ok(Some(target));
    }
    read(c, |s| {
        if let Some(answer) = s.finished.get(id) {
            return Some(answer.target());
        }
        s.decisions.get(id).map(|d| {
            (
                d.0.clone(),
                d.1.command.trim_start_matches("operation.").into(),
            )
        })
    })
}
/// The movement that holds one resource, and the generation it was given.
pub(crate) struct Claim {
    pub(crate) record: String,
    pub(crate) generation: u64,
    pub(crate) state: OperationState,
    /// The operation stays `unknown`, but this claim is used up.
    pub(crate) released: bool,
}
pub(crate) fn reservation(
    c: &Connection,
    tenant: &str,
    kind: &str,
    key: &str,
) -> Result<Option<Claim>> {
    let Some((record, generation, state)) = read(c, |s| {
        let (id, generation) = s.resources.get(&(tenant.into(), kind.into(), key.into()))?;
        Some((id.clone(), *generation, s.originals.get(id)?.progress.state))
    })?
    else {
        return Ok(None);
    };
    let state = if super::super::settled(c, &record)?.is_some() {
        OperationState::Completed
    } else {
        state
    };
    let released = claim_released(c, &record, state)?;
    Ok(Some(Claim {
        record,
        generation,
        state,
        released,
    }))
}
/// The one rule that gives back a claim whose operation finished `unknown`.
/// It is asked for the exact record that holds the resource now, so evidence
/// about an older movement cannot reach the claim of a newer one.
///
/// Its media switch was never submitted, so the topology is the one before
/// it. What it left behind was the consultant's own provider or telephone
/// leg, and the journal holds the end of that exact original. A switch that
/// was submitted keeps its claim: the end of a leg does not show who controls
/// the call.
/// A handoff has no such leg of its own, so nothing here gives it back.
fn claim_released(c: &Connection, record: &str, state: OperationState) -> Result<bool> {
    Ok(state == OperationState::Unknown
        && private::physical(c, record)?.is_some_and(|physical| !physical.spent))
}
pub(crate) fn completed(owner: &InstallationOwnership, id: &str) {
    if let Some(index) = owner.memberships.2 .2 .0.get() {
        index
            .controls
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .open
            .remove(id);
    }
}
pub(crate) fn open(c: &Connection) -> Result<Vec<String>> {
    Ok(read(c, |s| {
        Some(
            s.open
                .iter()
                .filter(|id| {
                    s.originals.get(*id).is_some_and(|o| {
                        matches!(
                            o.progress.state,
                            OperationState::Accepted | OperationState::Preparing
                        )
                    })
                })
                .cloned()
                .collect(),
        )
    })?
    .unwrap_or_default())
}

pub(crate) struct Pending {
    update: Update,
    fact: Fact,
    owner: Arc<InstallationOwnership>,
    session: Option<consultation_owner::Decision>,
}
/// The consultation that a return or a handoff being admitted names.
fn consultation(d: &Control) -> Result<Option<String>> {
    let Change::Admit(a) = &d.change else {
        return Ok(None);
    };
    let intent: serde_json::Value = serde_json::from_str(&a.intent).map_err(err)?;
    let named = match d.progress.command.as_str() {
        "session.consult.return" => &intent["intent"]["consultation_record_id"],
        "session.handoff" => &intent["payload_extensions"]["consultation_record_id"],
        _ => return Ok(None),
    };
    Ok(named.as_str().filter(|id| !id.is_empty()).map(Into::into))
}

/// The switch of this consultation is recorded, and its completion is not.
pub(crate) fn completing(c: &Connection, id: &str) -> Result<bool> {
    Ok(parent(c, id)?.is_some_and(|o| !o.progress.state.terminal())
        && super::super::settled(c, id)?.is_none()
        && private::physical(c, id)?.is_some_and(|p| p.switched))
}

fn stage(store: &Store, c: &Connection, d: Control) -> Result<Pending> {
    let owner = store.require_runtime_owner()?;
    let ledger = ledger(&owner)?;
    let prior = get(c, &d.progress.record)?;
    let physical = private::physical(c, &d.progress.record)?;
    let named = consultation(&d)?;
    // The completion of a switch moves the Session to its next revision. A
    // return that was admitted at the old one could never be completed.
    if d.progress.command == "session.consult.return" {
        if let Some(id) = &named {
            if completing(c, id)? {
                return Err(Error::new(
                    "not-ready",
                    "The private consultation is still being recorded",
                ));
            }
        }
    }
    let standing = named
        .map(|id| private::standing::named(c, &id))
        .transpose()?
        .flatten();
    let update = ledger.controls.read().map_err(err)?.prepare_step(
        &d,
        prior.as_deref(),
        physical,
        standing,
    )?;
    let signed = Signed {
        seal: d.sign(&ledger.signer)?,
        data: d,
    };
    let fact = signed
        .data
        .fact(serde_json::to_vec(&signed).map_err(err)?)?;
    let p = &signed.data.progress;
    let notice = |id: &str, operation: &str, state: OperationState, revision: u64| {
        store
            .authority_writer_boundary
            .movement_notice(OperationStateChange {
                owner_id: p.issuer.clone(),
                operation_id: operation.into(),
                record_id: id.into(),
                state: state.as_str().into(),
                revision,
                conversation_id: Some(p.conversation.clone()),
                session_id: Some(p.session.clone()),
                progress: true,
            })
    };
    if let Some((d, _, _)) = &update.decision {
        notice(&d.record, &d.operation, OperationState::Completed, 1)?;
    }
    if update.added || p.previous != 0 {
        notice(&p.record, &p.operation, p.state, p.revision)?;
        // adapter.abortOriginal invalidates the exact physical custodian's
        // owner-operation guard at commit. The guard also closes on settlement
        // or on a proved unsent cancellation. An already unknown attempt has
        // no live custodian to stop again. Replay never dispatches an abort.
        if update.abort_original
            || update.released
            || matches!(&signed.data.change, Change::Settle { .. })
        {
            store
                .authority_writer_boundary
                .stage_handoff_control(&p.record)?;
        }
        // An unclear return or handoff ends the private pair it came from.
        if matches!(&signed.data.change, Change::Settle { .. })
            && p.state == OperationState::Unknown
        {
            let parent = update.original.parent();
            let source = match &parent.admission.returning {
                Some(returning) => Some(returning.target.source.clone()),
                None if p.command == "session.handoff" => {
                    super::occupancy::consulted(&parent.admission.intent)?
                }
                None => None,
            };
            if let Some(source) = source {
                store.authority_writer_boundary.stage_handoff_attempt(
                    &p.session,
                    &p.record,
                    false,
                    Some(&source),
                )?;
            }
        }
    }
    let moment = match (&signed.data.change, p.state) {
        (Change::Admit(_), _) => Some(Moment::Admitted),
        (Change::Settle { .. } | Change::Decision(_), OperationState::Cancelled) => {
            Some(Moment::Ended { cancelled: true })
        }
        (Change::Settle { .. }, OperationState::Failed) => Some(Moment::Ended { cancelled: false }),
        // A target that may have been submitted keeps its own answer. A
        // consultation that still waits to switch hears of the request, so
        // that it need not wait any longer.
        (Change::Decision(_), state) if !state.terminal() && p.command == "session.consult" => {
            Some(Moment::CancelAsked)
        }
        _ => None,
    };
    let session = moment
        .map(|moment| {
            let admission = &update.original.admission;
            consultation_owner::Decision::of(c, &owner, p, admission, moment)
        })
        .transpose()?
        .flatten();
    Ok(Pending {
        update,
        fact,
        owner,
        session,
    })
}
pub(crate) fn admit(
    store: &Store,
    c: &Connection,
    p: Progress,
    admission: Admission,
) -> Result<Pending> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
    let (tenant, actor, room) = if let Some(d) = owner.session_directories.live(&p.conversation)? {
        let m = d.resolve(&p.participant)?;
        if d.closed
            || d.tenant != admission.tenant
            || !d.current()
            || !m.member.active
            || m.member.participant_id != p.participant
            || m.member.identity_id != p.issuer
            || m.member.membership_epoch != p.epoch
        {
            return Err(Error::forbidden());
        }
        (d.tenant_k, m.principal_k, d.conversation_k)
    } else {
        c.query_row(
            "SELECT i.durable_tenant_k,i.durable_principal_k,v.conversation_k
             FROM identities i JOIN conversations v ON v.id=?2 AND v.tenant_id=i.tenant_id
             WHERE i.id=?1 AND i.tenant_id=?3 AND i.revoked=0 AND v.closed=0",
            params![p.issuer, p.conversation, admission.tenant],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(err)?
    };
    stage(
        store,
        c,
        Control {
            tenant,
            actor,
            room,
            at: crate::now(),
            progress: p,
            change: Change::Admit(admission),
        },
    )
}

#[cfg(test)]
std::thread_local! {
    pub(crate) static APPLIED_ROW: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

/// The switch owner has reported the original physical outcome. A prior
/// cancel requested an abort, but did not prove that the switch failed.
/// Both paths finish the same original in the caller's existing journal
/// group. This decision neither dispatches again nor claims decoded media.
pub(crate) fn applied_consultation(
    cancelling: bool,
    correlated: bool,
    switched: bool,
) -> Result<OperationState> {
    use connect_orchestration::{
        typed::connection_selection::{step, Event, GuardValues, OperationEffect as Phase, State},
        Effect,
    };
    let state = State {
        operation_effect: if cancelling {
            Phase::Cancelling
        } else {
            Phase::Pending
        },
        ..State::default()
    };
    let guards = GuardValues {
        event_custody_matches_fact_custody: correlated,
        event_applied_witness: switched,
        ..GuardValues::default()
    };
    let (next, row) = step(state, Event::EffectCompletionApplied, &guards).map_err(err)?;
    if next.operation_effect != Phase::Applied
        || !matches!(
            (cancelling, row.id, row.effects),
            (false, "ORCH-OPERATION/applied", [])
                | (
                    true,
                    "ORCH-OPERATION/abort-applied",
                    [Effect::JournalFinishOriginalOperation]
                )
        )
    {
        return Err(Error::storage());
    }
    #[cfg(test)]
    APPLIED_ROW.set(Some(row.id));
    Ok(OperationState::Completed)
}

pub(crate) struct Cancellation {
    pub(crate) state: OperationState,
    pub(crate) disposition: &'static str,
    abort: bool,
}

/// Evaluate both the request and the strongest proof available to the
/// installed custodian. A local fence cannot certify remote non-application.
/// `reporting` says that the owner of the submitted effect has not reported its
/// outcome yet: a media switch it started, or a captured provider that is the
/// only effect left. The original then stays open for that report.
pub(crate) fn cancel_outcome(
    original: OperationState,
    submitted: bool,
    reporting: bool,
    correlated: bool,
) -> Result<Cancellation> {
    use connect_orchestration::{
        typed::connection_selection::{step, Event, GuardValues, OperationEffect as Phase, State},
        Effect,
    };
    if original.terminal() || !correlated {
        return Err(Error::storage());
    }
    let guards = GuardValues {
        fact_current_authority: correlated,
        event_custody_matches_fact_custody: correlated,
        fact_no_submission: !submitted,
        fact_possible_submission: submitted,
        event_definitely_not_applied: !submitted,
        ..GuardValues::default()
    };
    let state = State {
        operation_effect: Phase::Pending,
        ..State::default()
    };
    let (next, selected, abort) = if original == OperationState::Unknown {
        // Reconstruct the already recorded completion. It cannot be cancelled
        // back into pending, and cannot acquire a second abort privilege.
        let (next, selected) =
            step(state, Event::EffectCompletionUnknownTerminal, &guards).map_err(err)?;
        (next, selected, false)
    } else {
        let event = if submitted {
            Event::OperationCancelRequestSubmitted
        } else {
            Event::OperationCancelRequest
        };
        let (pending, request) = step(state, event, &guards).map_err(err)?;
        if pending.operation_effect != Phase::Cancelling {
            return Err(Error::storage());
        }
        if reporting && submitted && request.effects == [Effect::AdapterAbortOriginal] {
            return Ok(Cancellation {
                state: OperationState::Preparing,
                disposition: "cancel_requested",
                abort: true,
            });
        }
        let (answer, abort) = match request.effects {
            [] if !submitted => (Event::EffectCompletionNotApplied, false),
            [Effect::AdapterAbortOriginal] if submitted => (Event::EffectCompletionUnknown, true),
            _ => return Err(Error::storage()),
        };
        let (next, selected) = step(pending, answer, &guards).map_err(err)?;
        (next, selected, abort)
    };
    let (state, disposition) = match (next.operation_effect, selected.effects) {
        (Phase::Cancelled, [Effect::JournalFinishOriginalOperation]) if !abort => {
            (OperationState::Cancelled, "cancelled_before_commit")
        }
        (Phase::Unknown, [Effect::JournalFinishOriginalOperation]) => {
            (OperationState::Unknown, "reconciliation_required")
        }
        _ => return Err(Error::storage()),
    };
    Ok(Cancellation {
        state,
        disposition,
        abort,
    })
}

#[cfg(test)]
#[test]
fn cancellation_needs_the_original_and_never_certifies_an_uncertain_effect() {
    use OperationState::*;
    for (prior, submitted, reporting, expected, abort) in [
        (Accepted, false, false, Cancelled, false),
        (Preparing, false, false, Cancelled, false),
        (Preparing, true, false, Unknown, true),
        (Preparing, true, true, Preparing, true),
        (Unknown, true, false, Unknown, false),
        (Unknown, true, true, Unknown, false),
        (Unknown, false, false, Unknown, false),
    ] {
        assert!(cancel_outcome(prior, submitted, reporting, false).is_err());
        let result = cancel_outcome(prior, submitted, reporting, true).unwrap();
        assert_eq!((result.state, result.abort), (expected, abort));
    }
    for settled in [Cancelled, Completed, Failed] {
        assert!(cancel_outcome(settled, true, false, true).is_err());
    }
}

pub(crate) fn settle(
    store: &Store,
    c: &Connection,
    row: &Saved,
    problem: Option<serde_json::Value>,
    receipt: Option<Decision>,
) -> Result<Pending> {
    let wait = receipt.is_none() && private::awaits_provider(c, store, &row.record.record_id)?;
    settle_as(store, c, row, problem, receipt, wait, false)
}
/// The submitted media switch is proved to have changed nothing.
pub(crate) fn not_applied(
    store: &Store,
    c: &Connection,
    row: &Saved,
    problem: serde_json::Value,
) -> Result<Pending> {
    settle_as(store, c, row, Some(problem), None, false, true)
}
/// The provider's owner gave up without observing the provider's end.
pub(crate) fn abandon(store: &Store, c: &Connection, row: &Saved) -> Result<Pending> {
    settle_as(store, c, row, None, None, false, false)
}
fn settle_as(
    store: &Store,
    c: &Connection,
    row: &Saved,
    problem: Option<serde_json::Value>,
    receipt: Option<Decision>,
    wait: bool,
    not_applied: bool,
) -> Result<Pending> {
    let id = &row.record.record_id;
    let base = read(c, |s| s.originals.get(id).cloned())?.ok_or_else(Error::storage)?;
    let mut p = base.progress.clone();
    // What the journal knows about the switch counts, also when the server
    // stopped before it could say that the consultation is complete.
    let switched = if receipt.is_none() && !not_applied && !row.record.state.terminal() {
        crate::transitions::switched_result(c, row)?
    } else {
        None
    };
    let started = !not_applied
        && (get(c, id)?.is_some_and(|a| a.started)
            || private::physical(c, id)?.is_some_and(|a| a.spent));
    p.previous = row.record.revision;
    p.state = if row.record.state.terminal() {
        if receipt.is_none() {
            return Err(Error::forbidden());
        }
        p.previous = 0;
        OperationState::Completed
    } else if switched.is_some() {
        OperationState::Completed
    } else if receipt.is_some() && row.record.state != OperationState::Unknown && reporting(c, id)?
    {
        OperationState::Preparing
    } else if wait && base.progress.state == OperationState::Accepted {
        OperationState::Preparing
    } else if started || row.record.state == OperationState::Unknown {
        OperationState::Unknown
    } else if receipt.is_some() || base.cancelled {
        OperationState::Cancelled
    } else {
        OperationState::Failed
    };
    p.revision = p.previous.checked_add(1).ok_or_else(Error::storage)?;
    let (tenant, actor, room) = base.scope;
    let settle = Change::Settle {
        problem: problem.filter(|_| switched.is_none()),
        not_applied,
        switched,
    };
    let change = receipt.map_or(settle, Change::Decision);
    stage(
        store,
        c,
        Control {
            tenant,
            actor,
            room,
            at: crate::now(),
            progress: p,
            change,
        },
    )
}
impl Pending {
    pub(crate) fn result(&self) -> OperationRecord {
        let target = self.update.original.as_ref();
        if let Some((d, at, event)) = &self.update.decision {
            return target.row(Some((d, *at, event)), false).record;
        }
        let mut result = target.row(None, false).record;
        result.causal_event_ids.push(target.events[0].1.clone());
        result
    }

    pub(crate) fn commit(
        self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        approve: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let writer = self
            .owner
            .session_writer
            .get()
            .and_then(|binding| binding.durable.upgrade())
            .ok_or_else(Error::storage)?;
        let book = self.owner.facts().session_budget();
        let tx = MovementTransaction::new(tx);
        let receipt = (self.update.added || self.update.decision.is_some())
            .then(|| store.reserve_movement_receipt(&tx, self.update.released))
            .transpose()?;
        let debit = book.movement(
            &tx,
            store.limits.journal_events,
            self.fact.deliveries.len().try_into().map_err(err)?,
            u64::from(self.update.released),
            0,
        )?;
        writer
            .append_application(&tx, &self.fact)
            .map_err(|e| match e {
                connect_durable::Error::Conflict(_) => {
                    Error::new("conflict", "Logical operation ID already in use")
                }
                _ => Error::storage(),
            })?;
        let mut controls = ledger(&self.owner)?.controls.write().map_err(err)?;
        let returning = if self.update.added {
            private::prepare_parent(&self.owner, &self.update.original.parent())?
        } else {
            None
        };
        // Any writer or projection wait has now ended. Only lifetime and
        // generation guards can run under this lock, never another SQL read.
        approve()?;
        if !self.owner.current()
            || (self.update.added && self.update.original.admission.expires <= crate::now())
        {
            return Err(Error::forbidden());
        }
        if let Some(session) = &self.session {
            session.decide()?;
        }
        #[cfg(feature = "test-support")]
        let committed = if self
            .session
            .as_ref()
            .is_some_and(|s| s.roll_back_reservation_for_test())
        {
            // Use SQLite rollback, preserving the writer boundary hooks.
            // Only the ordinary failed-write observer can prove absence.
            tx.rollback().and(Err(connect_durable::Error::Storage))
        } else {
            tx.commit()
        };
        #[cfg(not(feature = "test-support"))]
        let committed = tx.commit();
        if committed.is_err() {
            drop((controls, returning));
            if let Some(session) = &self.session {
                session.failed(present(store, &self.fact));
            }
            return Err(Error::storage());
        }
        debit.committed();
        if let Some(receipt) = receipt {
            receipt.committed();
        }
        if self.update.added {
            book.open_handoff();
        }
        if self.update.released {
            book.finish_one();
        }
        if let Some(restore) = returning {
            restore.publish();
        }
        controls.publish(self.update);
        drop(controls);
        if let Some(session) = &self.session {
            session.kept();
        }
        Ok(())
    }
}

/// Whether a failed commit left its entry in the journal after all.
fn present(store: &Store, fact: &Fact) -> Result<bool> {
    let Phase::Immediate { mutation_id, .. } = &fact.phase else {
        return Err(Error::storage());
    };
    // The caller still holds the writer's own connection.
    crate::database::Database::file(&store.path)
        .reader(crate::authority_fences::DEFAULT_WAIT)?
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM durable_journal_facts
             WHERE tenant_k=?1 AND actor_k=?2 AND subject_kind=?3 AND subject_k=?4 AND mutation_id=?5)",
            params![
                fact.tenant_k,
                fact.actor_k,
                fact.subject_kind,
                fact.subject_k,
                mutation_id
            ],
            |r| r.get(0),
        )
        .map_err(err)
}

impl Pending {
    /// Shape an authorized reply while the durable mutation is still private.
    /// This value is discarded if approval or commit fails.
    pub(crate) fn apply_to(&self, row: &mut Saved) -> Result<()> {
        let next = &self.update.original;
        let p = &next.progress;
        if row.record.record_id != p.record
            || row.record.revision != p.previous
            || self.update.decision.is_some()
        {
            return Err(Error::storage());
        }
        row.record.revision = p.revision;
        row.record.state = p.state;
        row.record.updated_at = next.updated;
        row.record.problem = next.problem.clone();
        row.record.result = next.result.clone();
        row.worker = None;
        row.runtime = None;
        row.lease_until = None;
        for effect in &mut row.record.effects {
            if effect.state != EffectState::Confirmed {
                // A never-started effect is over, whatever the parent waits for.
                effect.state = if p.state == OperationState::Unknown && effect.attempt > 0 {
                    EffectState::Unknown
                } else {
                    EffectState::Cancelled
                };
            }
        }
        let id = next.events.last().ok_or_else(Error::storage)?.1.clone();
        if row.record.causal_event_ids.len() >= 100 {
            row.record.causal_event_ids.remove(0);
            row.record.events_omitted += 1;
        }
        row.record.causal_event_ids.push(id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn admission() -> Control {
        let (original_digest, intent) = crate::transitions::digest(&serde_json::json!({
            "session_id":"s","conversation_id":"room","expected_revision":2,"expires_at":40,
            "connection_id":"incumbent",
            "intent":{"type":"session.handoff","candidate_connid":"candidate",
                "source_participant":"p","target_participant":"q","retained_connid":"remote",
                "outgoing":"observe","role_scope":"session","expected_conversation_revision":null}
        }))
        .unwrap();
        Control {
            tenant: 3,
            actor: 5,
            room: 7,
            at: 10,
            progress: Progress {
                record: "opr_a".into(),
                operation: "a".into(),
                issuer: "alice".into(),
                command: "session.handoff".into(),
                session: "s".into(),
                conversation: "room".into(),
                participant: "p".into(),
                epoch: 3,
                state: OperationState::Accepted,
                original_digest,
                revision: 1,
                previous: 0,
                preparing: false,
                cancelled_by: None,
                retirements: vec![],
                result: None,
            },
            change: Change::Admit(Admission {
                returning: None,
                tenant: "tenant".into(),
                runtime: "boot-1".into(),
                connection: Some("incumbent".into()),
                expected: 2,
                expires: 40,
                intent,
                members: BTreeMap::from([
                    ("p".into(), ("alice".into(), 3)),
                    ("q".into(), ("bob".into(), 1)),
                ]),
                connections: BTreeMap::from([
                    ("incumbent".into(), 1),
                    ("candidate".into(), 7),
                    ("remote".into(), 1),
                ]),
                endpoints: BTreeMap::new(),
                model: None,
                resources: vec![
                    ("session".into(), "s".into(), 1),
                    ("connection".into(), "incumbent".into(), 1),
                    ("connection".into(), "remote".into(), 1),
                ],
            }),
        }
    }
    #[test]
    fn a_handoff_from_an_ended_consultation_is_refused_before_it_is_saved() {
        use private::standing::{Floor, Standing};
        let mut d = admission();
        let Change::Admit(a) = &mut d.change else {
            unreachable!()
        };
        let mut value: serde_json::Value = serde_json::from_str(&a.intent).unwrap();
        value["payload_extensions"] = serde_json::json!({"consultation_record_id":"opr_consult"});
        (d.progress.original_digest, a.intent) = crate::transitions::digest(&value).unwrap();
        let state = State::default();
        let from = |standing: Option<Floor>, heard| {
            let standing = standing.map(|floor| Standing { floor, heard });
            state.prepare_step(&d, None, None, standing).is_ok()
        };
        assert_eq!(consultation(&d).unwrap().as_deref(), Some("opr_consult"));
        assert!(from(Some(Floor::Private), true));
        // Nobody has heard the person who would take the call.
        assert!(!from(Some(Floor::Private), false));
        for ended in [
            Floor::Public,
            Floor::Reserving,
            Floor::Preparing,
            Floor::Publishing,
            Floor::Uncertain,
            Floor::Restoring,
        ] {
            assert!(!from(Some(ended), true), "{ended:?}");
        }
        // An entry that is already in the journal always opens again.
        assert!(from(None, false));
    }
    fn cancel(d: &mut Control) {
        let (digest, intent) =
            crate::transitions::digest(&serde_json::json!({"target_operation_id":"a"})).unwrap();
        d.progress.previous = 1;
        d.progress.revision = 2;
        d.progress.state = OperationState::Cancelled;
        d.change = Change::Decision(Decision {
            record: "opr_b".into(),
            command: "operation.cancel".into(),
            operation: "b".into(),
            digest,
            intent,
            result: serde_json::json!({"target_operation_id":"a","state_at_decision":"cancelled","disposition":"cancelled_before_commit"}),
        });
    }

    #[test]
    fn control_replay_binds_epoch_and_rejects_private_receipt_substitution() {
        let mut s = State::default();
        let mut d = admission();
        let pending = s.prepare(&d, None).unwrap();
        assert!(s.names.is_empty() && s.resources.is_empty());
        s.publish(pending);
        assert!(s.prepare(&d, None).is_err());
        cancel(&mut d);
        d.progress.epoch += 1;
        assert!(s.prepare(&d, None).is_err());
        d.progress.epoch -= 1;
        let Change::Decision(ref mut v) = d.change else {
            unreachable!()
        };
        v.operation = "a".into();
        assert!(s.prepare(&d, None).is_err());
        cancel(&mut d);
        let final_state = s.prepare(&d, None).unwrap();
        assert!(final_state.released);
        s.publish(final_state);
        assert!(s.open.is_empty());
        assert_eq!(s.decisions["opr_b"].0, "opr_a");
        assert_eq!(s.snapshots.len(), 1);
        assert_eq!(
            s.snapshots[&("tenant".into(), "alice".into(), "room".into())],
            vec![(10, "opr_a".to_string()), (10, "opr_b".to_string())]
        );
        assert!(s.prepare(&d, None).is_err());
    }

    fn consultation_admission() -> Control {
        let mut d = admission();
        let Change::Admit(admitted) = &mut d.change else {
            unreachable!()
        };
        let (digest,intent)=crate::transitions::digest(&serde_json::json!({
            "session_id":"s","conversation_id":"room","expected_revision":2,"expires_at":40,
            "connection_id":"incumbent",
            "intent":{"type":"session.consult","private_participants":["p","q"],"retained_connid":"remote"}
        })).unwrap();
        d.progress.command = "session.consult".into();
        d.progress.original_digest = digest;
        admitted.members.insert("q".into(), ("bob".into(), 1));
        admitted.intent = intent;
        d
    }

    #[test]
    fn a_recorded_consultation_switch_can_finish_only_its_own_live_original() {
        for cancelling in [false, true] {
            let mut state = State::default();
            let mut d = consultation_admission();
            state.publish(state.prepare(&d, None).unwrap());
            let mut physical = private::Physical {
                steps: 2,
                spent: true,
                reporting: true,
                provider_only: false,
                unchanged: false,
                switched: false,
            };
            if cancelling {
                cancel(&mut d);
                d.progress.previous = 3;
                d.progress.revision = 4;
                d.progress.state = OperationState::Preparing;
                let Change::Decision(request) = &mut d.change else {
                    unreachable!()
                };
                request.result = serde_json::json!({"target_operation_id":"a","state_at_decision":"preparing","disposition":"cancel_requested"});
                let request = state.prepare_step(&d, None, Some(physical), None).unwrap();
                assert!(request.abort_original && !request.released);
                state.publish(request);
            }
            physical.steps += 1;
            physical.switched = true;
            d.progress.state = OperationState::Completed;
            d.progress.previous = state.originals["opr_a"].revision + physical.steps;
            d.progress.revision = d.progress.previous + 1;
            d.change = Change::Settle {
                problem: None,
                not_applied: false,
                switched: Some(serde_json::json!({
                    "admitted_connection_ids":["candidate"],
                    "retained_connection_ids":["incumbent","remote"],
                    "retired_connection_ids":[],
                    "session_revision":2,
                    "conversation_revision":null,
                })),
            };
            APPLIED_ROW.set(None);
            for missing in [
                None,
                Some(private::Physical {
                    switched: false,
                    ..physical
                }),
                Some(private::Physical {
                    unchanged: true,
                    ..physical
                }),
                Some(private::Physical {
                    provider_only: true,
                    ..physical
                }),
            ] {
                assert!(state.prepare_step(&d, None, missing, None).is_err());
            }
            d.progress.epoch += 1;
            assert!(state.prepare_step(&d, None, Some(physical), None).is_err());
            d.progress.epoch -= 1;
            d.progress.previous -= 1;
            assert!(state.prepare_step(&d, None, Some(physical), None).is_err());
            d.progress.previous += 1;
            assert_eq!(APPLIED_ROW.take(), None);
            let update = state.prepare_step(&d, None, Some(physical), None).unwrap();
            assert!(update.released && !update.abort_original);
            assert_eq!(
                APPLIED_ROW.take(),
                Some(if cancelling {
                    "ORCH-OPERATION/abort-applied"
                } else {
                    "ORCH-OPERATION/applied"
                })
            );
            state.publish(update);
            assert_eq!(
                state.originals["opr_a"].progress.state,
                OperationState::Completed
            );
            assert_eq!(state.originals["opr_a"].cancelled, cancelling);
            assert!(!state.open.contains("opr_a"));
            assert!(state.prepare_step(&d, None, Some(physical), None).is_err());
            assert_eq!(APPLIED_ROW.take(), None);
        }
    }

    #[test]
    fn private_cancel_requires_latest_revision_and_preserves_possible_submission() {
        let mut state = State::default();
        let mut d = consultation_admission();
        state.publish(state.prepare(&d, None).unwrap());
        cancel(&mut d);
        let observed = Some(private::Physical {
            steps: 2,
            spent: true,
            reporting: false,
            provider_only: false,
            unchanged: false,
            switched: false,
        });
        assert!(state.prepare_step(&d, None, observed, None).is_err());
        d.progress.previous = 3;
        d.progress.revision = 4;
        assert!(
            state.prepare_step(&d, None, observed, None).is_err(),
            "private submission cannot be labelled unsent"
        );
        d.progress.state = OperationState::Unknown;
        let Change::Decision(decision) = &mut d.change else {
            unreachable!()
        };
        decision.result = serde_json::json!({"target_operation_id":"a","state_at_decision":"unknown","disposition":"reconciliation_required"});
        let update = state.prepare_step(&d, None, observed, None).unwrap();
        assert!(!update.released && update.abort_original);
        state.publish(update);
        assert!(state.open.contains("opr_a"));
        assert!(state.originals["opr_a"].cancelled);
        assert_eq!(
            state.originals["opr_a"].progress.state,
            OperationState::Unknown
        );
        // A late observation cannot reopen an original already finalized
        // as unknown, even when its revision and witness now match.
        let late = private::Physical {
            steps: 3,
            switched: true,
            ..observed.unwrap()
        };
        d.progress.previous = 5;
        d.progress.revision = 6;
        d.progress.state = OperationState::Completed;
        d.change = Change::Settle {
            problem: None,
            not_applied: false,
            switched: Some(serde_json::json!({"session_revision":2})),
        };
        APPLIED_ROW.set(None);
        assert!(state.prepare_step(&d, None, Some(late), None).is_err());
        assert_eq!(APPLIED_ROW.take(), None);
    }

    #[test]
    fn occupied_handoff_reads_stay_in_rust_and_pending_is_never_a_grant() {
        use crate::runtime_membership::topology::attempts::occupancy::{self, Lookup};
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
                .unwrap();
        let mut c = store.connection().unwrap();
        let owner = crate::authority_facts::active_owner(&c).unwrap();
        let index = ledger(&owner).unwrap();
        let original = admission();
        let parent = {
            let mut controls = index.controls.write().unwrap();
            let update = controls.prepare(&original, None).unwrap();
            controls.publish(update);
            controls.parent("opr_a").unwrap()
        };
        let runtime = store.runtime_epoch();
        let mut attempt = Attempt {
            binding: Arc::new(Binding {
                worker: "worker".into(),
                attempt: "a".into(),
                effect: "e".into(),
                runtime: runtime.into(),
                until: 30,
                credential: "k".into(),
                plan: serde_json::json!({
                    "handoff":{"incoming":"new","retained":"remote"},
                    "private_connections":["new","remote"]
                }).to_string(),
                selection: serde_json::json!([
                    {"connection_id":"incumbent","participant_id":"p","runtime_connection_id":"old"},
                    {"connection_id":"second","participant_id":"p","runtime_connection_id":"old2"},
                    {"connection_id":"candidate","participant_id":"q","runtime_connection_id":"new"},
                    {"connection_id":"far","participant_id":"r","runtime_connection_id":"remote"},
                    {"connection_id":"other","participant_id":"q","runtime_connection_id":"extra"}
                ]).to_string(),
                hash: "hash".into(),
            }),
            scope: (3, 5, 7),
            started: false,
            observed: None,
            progress: original.progress,
            at: 12,
            events: vec!["reserve".into()],
        };
        let publish = |a: &Attempt| {
            let change = occupancy::Publication::prepare(a, Some(&parent)).unwrap();
            index
                .records
                .write()
                .unwrap()
                .publish("opr_a".into(), Arc::new(a.clone()), change);
        };
        thread_local! {static READS:std::cell::Cell<u32>=const{std::cell::Cell::new(0)};}
        c.trace(Some(|_| READS.set(READS.get() + 1)));
        READS.set(0);
        {
            let find = |boot: &str, session: &str, id: &str, own: Option<&str>| {
                let Lookup::Mounted(cut) =
                    occupancy::current(&c, boot, session, &[id.into()], own).unwrap()
                else {
                    panic!("unexpected historical lookup")
                };
                cut
            };
            let members = |id: &str| {
                let Lookup::Mounted(last) = occupancy::last_audience(&c, runtime, "s", id).unwrap()
                else {
                    panic!("unexpected historical audience")
                };
                last.map(|(_, group)| group).unwrap_or_default()
            };
            publish(&attempt);
            assert!(find(runtime, "s", "incumbent", None).is_none());
            attempt.started = true;
            publish(&attempt);
            for id in ["incumbent", "second", "candidate", "far"] {
                assert!(find(runtime, "s", id, None).unwrap().observed.is_none());
            }
            assert!(find(runtime, "s", "other", None).is_none());
            assert!(find(runtime, "s", "candidate", Some("opr_a")).is_none());
            assert!(find("retired", "s", "candidate", None).is_none());
            assert!(find(runtime, "different", "candidate", None).is_none());
            assert!(members("new").is_empty());
            attempt.observed = Some(serde_json::json!({"audience_revision":4}).to_string());
            publish(&attempt);
            assert!(find(runtime, "s", "candidate", None)
                .unwrap()
                .observed
                .is_some());
            assert_eq!(
                members("new"),
                BTreeSet::from(["new".into(), "remote".into()])
            );
            assert!(members("old").is_empty());
        }
        c.trace(None);
        assert_eq!(READS.get(), 0);
    }

    #[test]
    fn uncertain_started_attempt_cannot_be_cancelled_as_unsent_or_released() {
        let mut s = State::default();
        let mut d = admission();
        let pending = s.prepare(&d, None).unwrap();
        s.publish(pending);
        let attempt = Attempt {
            binding: Arc::new(Binding {
                worker: "worker".into(),
                attempt: "a".into(),
                effect: "e".into(),
                runtime: "boot-1".into(),
                until: 30,
                credential: "k".into(),
                plan: "{}".into(),
                selection: "[]".into(),
                hash: "hash".into(),
            }),
            scope: (3, 5, 7),
            started: true,
            observed: None,
            progress: d.progress.clone(),
            at: 12,
            events: vec!["reserve".into(), "begin".into()],
        };
        cancel(&mut d);
        d.progress.previous = 3;
        d.progress.revision = 4;
        assert!(s.prepare(&d, Some(&attempt)).is_err());
        // The switch it started has not been reported. Neither "not applied"
        // nor "unknown" may be written before that.
        d.progress.state = OperationState::Unknown;
        assert!(s.prepare(&d, Some(&attempt)).is_err());
        d.progress.state = OperationState::Preparing;
        let Change::Decision(ref mut v) = d.change else {
            unreachable!()
        };
        v.result = serde_json::json!({"target_operation_id":"a","state_at_decision":"preparing","disposition":"cancel_requested"});
        let update = s.prepare(&d, Some(&attempt)).unwrap();
        assert!(!update.released && update.abort_original);
        s.publish(update);
        assert!(s.open.contains("opr_a"));
        assert!(s.originals["opr_a"].cancelled);
        assert_eq!(
            s.originals["opr_a"].progress.state,
            OperationState::Preparing
        );
        // A second request with another ID finds the first one. It stops nothing again.
        let Change::Decision(ref mut v) = d.change else {
            unreachable!()
        };
        v.record.push_str("_second");
        v.operation.push_str("-second");
        d.progress.previous = 4;
        d.progress.revision = 5;
        let update = s.prepare(&d, Some(&attempt)).unwrap();
        assert!(!update.released && !update.abort_original);
        s.publish(update);
        // A proof that nothing changed needs a submitted switch without a result.
        d.progress.previous = 5;
        d.progress.revision = 6;
        d.progress.state = OperationState::Cancelled;
        d.change = Change::Settle {
            problem: None,
            not_applied: true,
            switched: None,
        };
        assert!(s.prepare(&d, Some(&attempt)).unwrap().released);
        assert!(s.prepare(&d, None).is_err());
        let mut other = attempt.clone();
        other.started = false;
        assert!(s.prepare(&d, Some(&other)).is_err());
        other.started = true;
        other.observed = Some("{}".into());
        assert!(s.prepare(&d, Some(&other)).is_err());
        d.progress.state = OperationState::Unknown;
        assert!(s.prepare(&d, Some(&attempt)).is_err());
        // Once nobody can report it, the original finishes unknown. That is final.
        d.change = Change::Settle {
            problem: None,
            not_applied: false,
            switched: None,
        };
        d.progress.previous = 5;
        d.progress.revision = 6;
        d.progress.state = OperationState::Cancelled;
        assert!(s.prepare(&d, Some(&attempt)).is_err());
        d.progress.state = OperationState::Unknown;
        let update = s.prepare(&d, Some(&attempt)).unwrap();
        assert!(!update.released && !update.abort_original);
        s.publish(update);
        assert_eq!(s.originals["opr_a"].progress.state, OperationState::Unknown);
        d.progress.previous = 6;
        d.progress.revision = 7;
        assert!(s.prepare(&d, Some(&attempt)).is_err());
    }

    #[test]
    fn replay_checks_the_v3_audience_and_all_original_resource_claims() {
        let state = State::default();
        let admitted = admission();
        assert!(state.prepare(&admitted, None).is_ok());
        for damage in 0..9 {
            let mut altered = admission();
            let Change::Admit(a) = &mut altered.change else {
                unreachable!()
            };
            match damage {
                0 => {
                    a.members.remove("q");
                }
                1 => {
                    a.connections.remove("remote");
                }
                2 => {
                    a.resources.remove(2);
                }
                3 => {
                    a.resources[1] = a.resources[2].clone();
                }
                4 => {
                    a.connection = Some("candidate".into());
                }
                5 => {
                    a.connections.remove("candidate");
                }
                6 => {
                    a.members.get_mut("q").unwrap().1 = 0;
                }
                7 => {
                    a.connections.insert("incumbent".into(), 0);
                }
                _ => {
                    a.resources.push(("conversation".into(), "room".into(), 1));
                }
            }
            assert!(state.prepare(&altered, None).is_err(), "damage {damage}");
        }
        assert!(state.resources.is_empty() && state.open.is_empty());
    }

    #[test]
    fn control_signature_binds_resource_generations_and_delivery_epoch() {
        let d = admission();
        let key = Seal::new_from_slice(&[13; 32]).unwrap();
        let mut env = Signed {
            seal: d.sign(&key).unwrap(),
            data: d,
        };
        let mut entry = Entry {
            seq: 1,
            fact: env.data.fact(serde_json::to_vec(&env).unwrap()).unwrap(),
        };
        assert_eq!(decode(&entry).unwrap().data.sign(&key).unwrap(), env.seal);
        entry.fact.deliveries[0].membership_epoch = Some(4);
        assert!(decode(&entry).is_err());
        let Change::Admit(ref mut a) = env.data.change else {
            unreachable!()
        };
        a.resources[0].2 += 1;
        assert_ne!(env.data.sign(&key).unwrap(), env.seal);
    }
}

#[cfg(test)]
pub(crate) fn uncertain_projection_for_test(store: &crate::Store, id: &str) {
    let owner = store.require_runtime_owner().unwrap();
    let mut state = ledger(&owner).unwrap().controls.write().unwrap();
    let original = Arc::make_mut(state.originals.get_mut(id).unwrap());
    assert_eq!(original.progress.state, OperationState::Accepted);
    original.progress.state = OperationState::Unknown;
}
