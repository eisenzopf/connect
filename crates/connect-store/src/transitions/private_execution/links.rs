//! Private candidate identity and delegate consent. Every step belongs to
//! one immutable consultation original. A reservation cannot authorize media.
//! The issuing transaction may inspect its own pending reservation
//! during COMMIT. Other threads see the previous generation until publication.
use super::*;
pub(crate) mod media;
mod replay;
use crate::runtime_membership::topology::attempts::control::{self as native_control, Parent};
use rusqlite::{functions::FunctionFlags, Error as SqlError};
use serde_json::{json, Value};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Candidate {
    pub connection: String,
    pub tenant: Option<String>,
    pub credential: String,
    pub primary: String,
    pub endpoint: String,
    pub revision: u64,
    pub device: String,
    pub participant: String,
    pub epoch: u64,
    pub audience: String,
    pub offer: Option<String>,
    pub sip_policy: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Link {
    Candidate(Candidate),
    Joined {
        participant: String,
        epoch: u64,
        credential: String,
        endpoint: String,
        revision: u64,
        base: u64,
        effective: u64,
        invite: String,
        accept: String,
    },
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    origin: Origin,
    runtime: String,
    at: i64,
    link: Link,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    step: Step,
    seal: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pair: Option<[u8; 32]>,
}
impl Step {
    fn sign(&self, key: &Signer, input: Option<&[u8]>, pair: Option<[u8; 32]>) -> Result<[u8; 32]> {
        let mut mac = key.clone();
        match (&self.link, input, pair) {
            (Link::Candidate(_), None, None) => {
                mac.update(&serde_json::to_vec(&("private-binding/v1", self)).map_err(err)?);
            }
            (Link::Joined { .. }, Some(input), Some(pair)) => {
                mac.update(input);
                mac.update(&pair);
            }
            _ => return Err(Error::storage()),
        }
        Ok(mac.finalize().into_bytes().into())
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let o = &self.origin;
        let revision = match &self.link {
            Link::Joined { .. } => 1,
            Link::Candidate(_) => 2,
        };
        if o.tenant <= 0
            || o.actor <= 0
            || o.room <= 0
            || o.id.is_empty()
            || o.restore
            || self.at <= 0
            || self.runtime.is_empty()
        {
            return Err(Error::storage());
        }
        Ok(Fact {
            tenant_k: o.tenant,
            actor_k: o.actor,
            conversation_k: Some(o.room),
            session_k: None,
            subject_kind: SUBJECT_PRIVATE_CONSULTATION,
            subject_k: session_address(o.tenant, o.actor, &o.id),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!(
                    "private_exec_link_{}_{}",
                    hex::encode(Sha256::digest(o.id.as_bytes())),
                    revision
                ),
                digest: Sha256::digest(&body).into(),
            },
            revision: Some(revision),
            deliveries: vec![],
            body,
        })
    }
}
pub(super) fn matches(entry: &Entry) -> bool {
    matches!(&entry.fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("private_exec_link_"))
}
fn decode(entry: &Entry) -> Result<Signed> {
    let s: Signed = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if s.step.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(s)
}
pub(super) fn check(entry: &Entry) -> Result<()> {
    decode(entry).map(|_| ())
}

#[derive(Default)]
pub(super) struct Directory {
    rows: HashMap<(String, &'static str), Arc<Step>>,
    names: HashSet<String>,
    candidates: HashMap<String, Arc<Step>>,
    // A committed native reservation permanently restricts unscoped context.
    // Replaying the same link restores the floor even after the port retired.
    native_sessions: HashSet<String>,
    // Every consultation asked for on one connection, open or over.
    primaries: HashMap<String, Vec<Arc<Step>>>,
    pub(super) phones: sip::Slots,
    // Per-original reservations. Distinct rooms and parents may queue
    // independently on the ordered journal without exposing a partial join.
    pending: HashMap<String, (ThreadId, Arc<Step>)>,
    claimed: HashMap<String, String>,
}
impl Directory {
    #[cfg(test)]
    pub(super) fn publish_candidate_for_test(
        &mut self,
        origin: Origin,
        runtime: String,
        leg: Candidate,
    ) {
        self.publish(Arc::new(Step {
            origin,
            runtime,
            at: 1,
            link: Link::Candidate(leg),
        }));
    }
    fn reserve(&mut self, step: &Arc<Step>) -> Result<()> {
        let parent = &step.origin.id;
        if self.pending.contains_key(parent) || step.names().any(|id| self.claimed.contains_key(id))
        {
            return Err(Error::new(
                "authority-busy",
                "Private binding is already reserved",
            ));
        }
        for id in step.names() {
            self.claimed.insert(id.to_owned(), parent.clone());
        }
        self.pending
            .insert(parent.clone(), (std::thread::current().id(), step.clone()));
        Ok(())
    }

    fn release(&mut self, step: &Arc<Step>) -> bool {
        let parent = &step.origin.id;
        if !self
            .pending
            .get(parent)
            .is_some_and(|(_, s)| Arc::ptr_eq(s, step))
        {
            return false;
        }
        self.pending.remove(parent);
        for id in step.names() {
            self.claimed.remove(id);
        }
        true
    }

    pub(super) fn binding(&self, id: &str) -> Option<(&Origin, &str, &Candidate)> {
        let step = self.rows.get(&(id.to_owned(), "candidate"))?;
        let Link::Candidate(candidate) = &step.link else {
            return None;
        };
        Some((&step.origin, &step.runtime, candidate))
    }
    pub(super) fn candidate(&self, id: &str) -> Option<&Candidate> {
        let Link::Candidate(c) = &self.rows.get(&(id.to_owned(), "candidate"))?.link else {
            return None;
        };
        Some(c)
    }
    /// The connection that a private candidate was admitted to speak with.
    pub(super) fn primary_of(&self, candidate: &str, consumed: Option<&str>) -> Option<&str> {
        let step = self.candidates.get(candidate)?;
        if consumed == Some(step.origin.id.as_str()) {
            return None;
        }
        match &step.link {
            Link::Candidate(c) => Some(&c.primary),
            Link::Joined { .. } => None,
        }
    }
    pub(super) fn consulted_by<'a>(
        &'a self,
        primary: &str,
    ) -> impl Iterator<Item = (&'a str, &'a str)> + use<'a> {
        let steps = self.primaries.get(primary).into_iter().flatten();
        steps.filter_map(|step| match &step.link {
            Link::Candidate(c) => Some((step.origin.id.as_str(), c.connection.as_str())),
            Link::Joined { .. } => None,
        })
    }
    pub(super) fn issued_candidate(&self, connection: &str) -> Option<(&Origin, &Candidate)> {
        let pending = self
            .claimed
            .get(connection)
            .and_then(|parent| self.pending.get(parent))
            .and_then(|(thread, step)| (*thread == std::thread::current().id()).then_some(step));
        let step = self.candidates.get(connection).or(pending)?;
        match &step.link {
            Link::Candidate(candidate) if candidate.connection == connection => {
                Some((&step.origin, candidate))
            }
            _ => None,
        }
    }

    fn verify(&self, parent: &Parent, s: &Step) -> Result<()> {
        let p = &parent.progress;
        let a = &parent.admission;
        if control_origin(parent) != s.origin
            || p.command != "session.consult"
            || p.state != OperationState::Accepted
            || a.runtime != s.runtime
            || self.rows.contains_key(&(p.record.clone(), s.kind()))
            || s.at >= a.expires
        {
            return Err(Error::storage());
        }
        let original = |pid: &str, epoch: u64| {
            a.members
                .get(pid)
                .is_some_and(|(_, e)| *e == epoch && epoch > 0)
        };
        match &s.link {
            Link::Joined {
                participant,
                epoch,
                credential,
                endpoint,
                revision,
                base,
                effective,
                invite,
                accept,
            } => {
                if !original(participant, *epoch)
                    || *base != a.expected
                    || base.checked_add(2) != Some(*effective)
                    || *revision == 0
                    || endpoint.is_empty()
                    || credential.is_empty()
                    || invite == accept
                    || invite.is_empty()
                    || accept.is_empty()
                    || self.names.contains(invite)
                    || self.names.contains(accept)
                    || self.candidate(&p.record).is_some()
                {
                    return Err(Error::storage());
                }
            }
            Link::Candidate(c) => {
                let audience: Vec<(String, String, u64)> =
                    serde_json::from_str(&c.audience).map_err(err)?;
                let command: Value = serde_json::from_str(&a.intent).map_err(err)?;
                let members = command["intent"]["private_participants"]
                    .as_array()
                    .ok_or_else(Error::storage)?;
                if !original(&c.participant, c.epoch)
                    || c.credential.is_empty()
                    || c.connection.is_empty()
                    || self.names.contains(&c.connection)
                    || Some(&c.primary) != a.connection.as_ref()
                    || c.primary == c.connection
                    || c.endpoint.is_empty()
                    || c.device.is_empty()
                    || c.revision == 0
                    || audience.len() != 2
                    || members.len() != 2
                    || audience[0].1 == audience[1].1
                    || !audience.iter().any(|(_, pid, _)| pid == &c.participant)
                    || audience.iter().any(|(identity, pid, e)| {
                        a.members.get(pid) != Some(&(identity.clone(), *e))
                            || !members.iter().any(|v| v.as_str() == Some(pid.as_str()))
                    })
                {
                    return Err(Error::storage());
                }
                match (&c.offer, &c.sip_policy) {
                    (Some(o), None)
                        if o.len() <= 65536
                            && serde_json::from_str::<Value>(o).is_ok_and(|v| {
                                v["connection_id"] == c.connection
                                    && v["session_id"] == p.session
                                    && v["conversation_id"] == p.conversation
                            }) =>
                    {
                        ()
                    }
                    (None, Some(v))
                        if c.tenant.as_ref() == Some(&a.tenant)
                            && v.len() <= 4096
                            && json(v)?.is_object() =>
                    {
                        ()
                    }
                    _ => return Err(Error::storage()),
                }
            }
        }
        Ok(())
    }
    fn publish(&mut self, s: Arc<Step>) {
        match &s.link {
            Link::Candidate(c) => {
                self.names.insert(c.connection.clone());
                self.candidates.insert(c.connection.clone(), s.clone());
                self.primaries
                    .entry(c.primary.clone())
                    .or_default()
                    .push(s.clone());
                // A private reservation is visible before the call starts.
                // Keep this binding after discard so history shows retirement.
                if c.offer.is_some() {
                    self.native_sessions.insert(s.origin.session.clone());
                }
                if c.sip_policy.is_some() {
                    self.phones
                        .bind(&s.origin.session, &c.connection, &s.origin.id);
                }
            }
            Link::Joined { invite, accept, .. } => {
                self.names.insert(invite.clone());
                self.names.insert(accept.clone());
            }
        }
        self.rows.insert((s.origin.id.clone(), s.kind()), s);
    }
}
/// Consult the exact candidate without materializing the private call
/// directory. Only the reserving thread can observe an unpublished link.
/// Only a candidate published by the current owner may supply the participant
/// and primary. A pending reservation is invisible to other custodians.
pub(crate) fn binding(c: &Connection, record: &str, runtime: &str) -> Result<(String, Candidate)> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let state = index.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    let (origin, issued, candidate) = state.links.binding(record).ok_or_else(Error::forbidden)?;
    if !owner.current() || runtime != issued || origin.id != record {
        return Err(Error::forbidden());
    }
    Ok((origin.session.clone(), candidate.clone()))
}

/// The two members of a private leg. A later handoff can make the leg public,
/// but never what happened on it before.
pub(crate) fn audience(c: &Connection, connection: &str) -> Result<Option<String>> {
    let Some(index) = directory(c)? else {
        return Ok(None);
    };
    let state = index.0.read().map_err(err)?;
    let candidate = state.links.issued_candidate(connection);
    Ok(candidate.map(|(_, leg)| leg.audience.clone()))
}

/// Whether a confirmed handoff used up the consultation of this leg, so that
/// its person is public now. An open, returned, failed or unknown one leaves
/// the leg private.
pub(crate) fn handed_over(c: &Connection, connection: &str) -> Result<bool> {
    let Some(index) = directory(c)? else {
        return Ok(false);
    };
    let (record, session, runtime) = {
        let state = index.0.read().map_err(err)?;
        let Some((origin, _)) = state.links.issued_candidate(connection) else {
            return Ok(false);
        };
        // A leg that is still being registered cannot have been handed over.
        let Some((_, runtime, _)) = state.links.binding(&origin.id) else {
            return Ok(false);
        };
        (
            origin.id.clone(),
            origin.session.clone(),
            runtime.to_owned(),
        )
    };
    // Never read the handoff directory under the private one.
    media::consumed(c, &session, &runtime, &record)
}

fn directory(c: &Connection) -> Result<Option<Arc<Index>>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = owner.private_executions.get().cloned() else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    Ok(Some(index))
}

pub(crate) struct Lifetime {
    pub candidate: String,
    pub native: bool,
    pub selection: String,
    pub primary: String,
    pub runtime: String,
    pub audience: String,
    pub restored: bool,
}

/// A private pair is established only by a confirmed topology decision.
/// Returns may need the captured pair after application but before decoding.
pub(crate) fn applied_lifetime(
    c: &Connection,
    id: &str,
    confirmed: bool,
) -> Result<Option<Lifetime>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    if confirmed {
        let Some(decision) = crate::runtime_membership::topology::settled(c, id)? else {
            return Ok(None);
        };
        let Some(mut root) = native_control::row(c, id, false)? else {
            return Ok(None);
        };
        if root.record.command_type != "session.consult"
            || root.record.record_id != id
            || root.tombstoned
        {
            return Err(Error::forbidden());
        }
        decision.apply(&mut root.record, &root.owner, &root.digest)?;
        if root.record.state != OperationState::Completed {
            return Ok(None);
        }
    }
    let state = writer.private_executions.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    let Some(attempt) = state.records.get(id) else {
        return Ok(None);
    };
    let (origin, runtime, leg) = state.links.binding(id).ok_or_else(Error::forbidden)?;
    if !owner.current()
        || origin.restore
        || *origin != attempt.origin
        || runtime != attempt.runtime
        || !attempt.submitted()
        || attempt.applied.is_none()
        || confirmed && attempt.failure.is_some()
    {
        return Err(Error::forbidden());
    }
    Ok(Some(Lifetime {
        candidate: leg.connection.clone(),
        native: leg.offer.is_some() && leg.sip_policy.is_none(),
        selection: attempt
            .plan
            .as_ref()
            .ok_or_else(Error::storage)?
            .selection
            .clone(),
        primary: leg.primary.clone(),
        runtime: runtime.into(),
        audience: leg.audience.clone(),
        restored: state.returned(id),
    }))
}

/// The pair whose private switch is recorded and not undone. Only the pair's
/// own audio and the handover to its Session owner may use this answer.
/// Everything else keeps asking for the confirmed consultation.
///
/// The recorded switch is the only source of this right. A cancel, a missing
/// first sound or the customer's departure afterwards does not take it back.
/// A return or handoff does, also when its own outcome is unclear.
pub(crate) fn switched_lifetime(c: &Connection, id: &str) -> Result<Option<Lifetime>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let Some(root) = native_control::row(c, id, false)? else {
        return Ok(None);
    };
    if root.record.command_type != "session.consult"
        || root.record.record_id != id
        || root.tombstoned
    {
        return Err(Error::forbidden());
    }
    let session = root
        .record
        .session_id
        .as_deref()
        .ok_or_else(Error::storage)?;
    let (ending, runtime) = {
        let state = writer.private_executions.0.read().map_err(err)?;
        let Some(attempt) = state.records.get(id).filter(|a| a.applied.is_some()) else {
            return Ok(None);
        };
        if attempt.failure.as_deref().is_some_and(ends_pair) {
            return Err(Error::forbidden());
        }
        let ending = state.returning.get(id).cloned();
        if ending
            .as_ref()
            .and_then(|id| state.records.get(id))
            .is_some_and(|r| r.applied.is_some() || r.uncertain)
        {
            return Err(Error::forbidden());
        }
        (ending, attempt.runtime.clone())
    };
    // The control ledger can settle an abandoned return without an execution
    // fact of its own. Its lock is never taken inside the private directory.
    if let Some(ending) = ending {
        if native_control::state(&owner, &ending)? == Some(OperationState::Unknown) {
            return Err(Error::forbidden());
        }
    }
    if crate::runtime_membership::topology::attempts::occupancy::unclear(c, &runtime, session, id)?
    {
        return Err(Error::forbidden());
    }
    applied_lifetime(c, id, false)
}

/// The reasons recorded after the switch that end the pair's audio. The others
/// only say that the first sound was not observed.
pub(super) fn ends_pair(reason: &str) -> bool {
    !matches!(reason, "timeout" | "cancelled" | "remote-ended")
}

/// Resolve the exact private pair from the committed reservation. Read the
/// control and topology ledgers first, since publication locks them before
/// the private directory. The caller still checks current room appearances.
pub(crate) fn listeners(c: &Connection, cid: &str, record: &str) -> Result<String> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let mut root = native_control::row(c, record, false)?.ok_or_else(Error::forbidden)?;
    if root.record.command_type != "session.consult"
        || root.record.record_id != record
        || root.record.conversation_id.as_deref() != Some(cid)
        || root.tombstoned
    {
        return Err(Error::forbidden());
    }
    let settled = crate::runtime_membership::topology::settled(c, record)?;
    if let Some(decision) = &settled {
        decision.apply(&mut root.record, &root.owner, &root.digest)?;
    }
    let ending = settled.is_none() && native_control::ending(c, record)?;
    let state = writer.private_executions.0.read().map_err(err)?;
    let (origin, runtime, candidate) = state.links.binding(record).ok_or_else(Error::forbidden)?;
    let attempt = state.records.get(record);
    let restored = state.returned(record);
    if !owner.current()
        || origin.restore
        || origin.hash != root.digest
        || root.record.session_id.as_ref() != Some(&origin.session)
        || root.record.connection_id.as_ref() != Some(&candidate.primary)
        || candidate.offer.is_none()
        || candidate.sip_policy.is_some()
        || attempt.is_some_and(|a| a.origin != *origin || a.runtime != runtime)
        || root.record.cancel_requested
        || ending
        || !allows_context(root.record.state, settled.is_some(), restored)
    {
        return Err(Error::forbidden());
    }
    Ok(candidate.audience.clone())
}

fn allows_context(state: OperationState, settled: bool, restored: bool) -> bool {
    !restored
        && if settled {
            state == OperationState::Completed
        } else {
            matches!(
                state,
                OperationState::Accepted
                    | OperationState::Preparing
                    | OperationState::Ready
                    | OperationState::Committing
            )
        }
}

#[test]
fn private_export_requires_current_lifetime_or_unsettled_origin_and_stops_at_return() {
    use OperationState::*;
    for state in [Accepted, Preparing, Ready, Committing] {
        assert!(allows_context(state, false, false));
        assert!(!allows_context(state, true, false));
        assert!(!allows_context(state, false, true));
    }
    for state in [Unknown, Failed, Interrupted, Cancelled] {
        assert!(!allows_context(state, false, false));
        assert!(!allows_context(state, true, false));
    }
    assert!(!allows_context(Completed, false, false));
    assert!(allows_context(Completed, true, false));
    assert!(!allows_context(Completed, true, true));
}

fn control_origin(parent: &Parent) -> Origin {
    super::control::origin(parent)
}
impl Step {
    fn names(&self) -> impl Iterator<Item = &str> {
        match &self.link {
            Link::Candidate(c) => [Some(c.connection.as_str()), None],
            Link::Joined { invite, accept, .. } => [Some(invite.as_str()), Some(accept.as_str())],
        }
        .into_iter()
        .flatten()
    }

    fn kind(&self) -> &'static str {
        match &self.link {
            Link::Candidate(_) => "candidate",
            Link::Joined { .. } => "join",
        }
    }
    fn adapter(&self, _dir: &Directory, kind: &str) -> Option<Value> {
        let o = &self.origin;
        let id = &o.id;
        let t = &self.runtime;
        Some(match (&self.link, kind) {
            (Link::Candidate(c), "native") if c.offer.is_some() => json!([
                c.connection,
                id,
                c.credential,
                o.hash,
                t,
                c.endpoint,
                c.offer,
                c.audience,
                c.primary,
                c.revision,
                c.device
            ]),
            (Link::Candidate(c), "sip") if c.sip_policy.is_some() => json!([
                c.connection,
                id,
                c.credential,
                o.hash,
                t,
                c.primary,
                c.endpoint,
                c.revision,
                c.device,
                c.participant,
                c.epoch,
                c.audience,
                c.sip_policy
            ]),
            (
                Link::Joined {
                    participant,
                    epoch,
                    credential,
                    endpoint,
                    revision,
                    base,
                    effective,
                    invite,
                    accept,
                },
                "join",
            ) => json!([
                id,
                t,
                o.hash,
                participant,
                epoch,
                credential,
                endpoint,
                revision,
                base,
                effective,
                invite,
                accept,
                self.at
            ]),
            _ => return None,
        })
    }
}
impl Directory {
    pub(super) fn restore(
        &mut self,
        c: &Connection,
        entry: &Entry,
        w: &Signer,
        controls: &native_control::State,
    ) -> Result<()> {
        let signed = decode(entry)?;
        let input = match &signed.step.link {
            Link::Joined { .. } => {
                let children =
                    connect_durable::session_journal::consultation_children(c, entry.seq)
                        .map_err(err)?;
                Some(signed.step.pair_input(&children)?)
            }
            Link::Candidate(_) => None,
        };
        if signed.step.sign(w, input.as_deref(), signed.pair)? != signed.seal {
            return Err(Error::storage());
        }
        let p = controls
            .parent(&signed.step.origin.id)
            .ok_or_else(Error::storage)?;
        self.verify(&p, &signed.step)?;
        self.publish(Arc::new(signed.step));
        Ok(())
    }
}

pub(crate) struct Pending {
    owner: Arc<InstallationOwnership>,
    index: Arc<Index>,
    step: Arc<Step>,
    until: i64,
}
impl Pending {
    pub(crate) fn parent(&self) -> &str {
        &self.step.origin.id
    }

    pub(crate) fn fact(
        &self,
        children: &[Fact],
        writer: &connect_durable::Durable,
    ) -> Result<Fact> {
        let input = if children.is_empty() {
            None
        } else {
            Some(self.step.pair_input(children)?)
        };
        let pair = input
            .as_ref()
            .map(|data| writer.ids().close_witness(&writer.installation_id(), data));
        let env = Signed {
            seal: self.step.sign(&self.index.1, input.as_deref(), pair)?,
            step: (*self.step).clone(),
            pair,
        };
        self.step.fact(serde_json::to_vec(&env).map_err(err)?)
    }

    pub(crate) fn current(&self) -> bool {
        self.owner.current() && crate::now() < self.until
    }

    /// The ordered worker has committed both Session commands and the
    /// private binding. Only this exact reservation can publish them.
    pub(crate) fn publish_join(&self) -> Result<()> {
        let mut state = self.index.0.write().map_err(err)?;
        if !matches!(self.step.link, Link::Joined { .. }) || !state.links.release(&self.step) {
            return Err(Error::storage());
        }
        state.links.publish(self.step.clone());
        Ok(())
    }
}
impl Drop for Pending {
    fn drop(&mut self) {
        let mut state = self.index.0.write().unwrap_or_else(|e| e.into_inner());
        state.links.release(&self.step);
    }
}
/// Read only a published invite and acceptance for this exact original.
/// The issuing thread's reservation is not an observed topology change.
fn joined<T>(
    owner: &InstallationOwnership,
    parent: &Parent,
    project: impl FnOnce(&str, &str, u64, u64) -> T,
) -> Result<Option<T>> {
    let index = owner
        .private_executions
        .get()
        .ok_or_else(Error::forbidden)?;
    let state = index.0.read().map_err(err)?;
    crate::authority_facts::used_process_state();
    if !owner.current() || parent.progress.command != "session.consult" {
        return Err(Error::forbidden());
    }
    let Some(step) = state
        .links
        .rows
        .get(&(parent.progress.record.clone(), "join"))
    else {
        return Ok(None);
    };
    let Link::Joined {
        credential,
        endpoint,
        revision,
        base,
        effective,
        ..
    } = &step.link
    else {
        return Err(Error::forbidden());
    };
    if step.runtime != parent.admission.runtime
        || step.origin != control_origin(parent)
        || *base != parent.admission.expected
        || base.checked_add(2) != Some(*effective)
    {
        return Err(Error::forbidden());
    }
    Ok(Some(project(credential, endpoint, *revision, *effective)))
}

pub(crate) fn joined_revision(owner: &InstallationOwnership, parent: &Parent) -> Result<u64> {
    Ok(joined(owner, parent, |_, _, _, effective| effective)?.unwrap_or(parent.admission.expected))
}

pub(in crate::transitions) fn joined_endpoint(
    owner: &InstallationOwnership,
    parent: &Parent,
) -> Result<Option<(String, String, u64)>> {
    joined(owner, parent, |credential, endpoint, revision, _| {
        (credential.to_owned(), endpoint.to_owned(), revision)
    })
}

/// Whether this original has its one candidate, or is just getting it.
pub(crate) fn candidate_registered(owner: &InstallationOwnership, id: &str) -> Result<bool> {
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let state = writer.private_executions.0.read().map_err(err)?;
    Ok(state.links.candidate(id).is_some() || state.links.pending.contains_key(id))
}

pub(crate) fn stage(store: &Store, c: &Connection, id: &str, link: Link) -> Result<Pending> {
    let parent = native_control::parent(c, id)?.ok_or_else(Error::storage)?;
    stage_mounted(store, &parent, link)
}

pub(crate) fn stage_mounted(store: &Store, parent: &Parent, link: Link) -> Result<Pending> {
    let id = &parent.progress.record;
    let owner = store.require_runtime_owner()?;
    let index = owner
        .private_executions
        .get()
        .cloned()
        .ok_or_else(Error::storage)?;
    let step = Step {
        origin: control_origin(parent),
        runtime: store.runtime_epoch().into(),
        at: crate::now(),
        link,
    };
    let step = Arc::new(step);
    let mut state = index.0.write().map_err(err)?;
    if state.records.contains_key(id) {
        return Err(Error::forbidden());
    }
    state.links.verify(parent, &step)?;
    state.links.reserve(&step)?;
    drop(state);
    Ok(Pending {
        owner,
        index,
        step,
        until: parent.admission.expires,
    })
}
pub(crate) fn commit(tx: rusqlite::Transaction<'_>, pending: Option<Pending>) -> Result<()> {
    let Some(p) = pending else {
        return tx.commit().map_err(err);
    };
    let w = p
        .owner
        .session_writer
        .get()
        .and_then(|b| b.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let tx = MovementTransaction::new(tx);
    w.append_application(&tx, &p.fact(&[], &w)?).map_err(err)?;
    let mut state = p.index.0.write().map_err(err)?;
    if !state
        .links
        .pending
        .get(&p.step.origin.id)
        .is_some_and(|(thread, s)| {
            *thread == std::thread::current().id() && Arc::ptr_eq(s, &p.step)
        })
        || !p.owner.current()
        || crate::now() >= p.until
    {
        return Err(Error::forbidden());
    }
    tx.commit().map_err(err)?;
    state.links.release(&p.step);
    state.links.publish(p.step.clone());
    Ok(())
}
pub(super) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_private_links_v1",
        1,
        FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(owner) = owner.upgrade() else {
                return Ok(String::from("[]"));
            };
            let Some(index) = owner.private_executions.get() else {
                return Ok(String::from("[]"));
            };
            if !owner.current() {
                return Err(SqlError::InvalidQuery);
            }
            let state = index.0.read().map_err(|_| SqlError::InvalidQuery)?;
            let dir = &state.links;
            let kind = ctx.get::<String>(0)?;
            let pending = dir
                .pending
                .values()
                .filter(|(thread, step)| {
                    *thread == std::thread::current().id()
                        && matches!(step.link, Link::Candidate(_))
                })
                .map(|(_, p)| p);
            let rows = dir
                .rows
                .values()
                .chain(pending)
                .filter_map(|s| s.adapter(dir, &kind))
                .collect::<Vec<_>>();
            serde_json::to_string(&rows).map_err(|_| SqlError::InvalidQuery)
        },
    )
    .map_err(err)
}

pub(crate) fn views() -> std::collections::BTreeMap<String, String> {
    let mut views = std::collections::BTreeMap::new();
    for (table, kind, width) in [
        ("native_consultation_legs", "native", 11),
        ("sip_consultation_reservations", "sip", 13),
        ("native_consultation_joins", "join", 13),
    ] {
        let cols = (0..width)
            .map(|i| format!("json_extract(item.value,'$[{i}]')"))
            .collect::<Vec<_>>()
            .join(",");
        let name = format!("issued_{table}");
        let view=format!("CREATE VIEW {name} AS SELECT * FROM {table} UNION ALL SELECT {cols} FROM json_each(connect_private_links_v1('{kind}')) item");
        views.insert(name, view);
    }
    views.insert("issued_consultation_parents".into(),"CREATE VIEW issued_consultation_parents AS
        SELECT record_id,tenant_id,owner_id,command_type,conversation_id,session_id,digest,state,lease_owner,cancel_requested FROM operations
        UNION ALL SELECT i.value,connect_handoff_basis_v1(i.value,'tenant'),connect_handoff_basis_v1(i.value,'issuer'),
         connect_handoff_basis_v1(i.value,'command'),connect_handoff_basis_v1(i.value,'conversation'),
         connect_handoff_basis_v1(i.value,'session'),connect_handoff_basis_v1(i.value,'digest'),
         connect_handoff_basis_v1(i.value,'state'),connect_private_execution_v1(i.value,'attempt_id'),
         connect_handoff_basis_v1(i.value,'cancelled')
         FROM json_each(connect_handoff_records_v1()) i WHERE connect_handoff_basis_v1(i.value,'command')='session.consult'".into());
    views
}

#[test]
fn mounted_sip_snapshot_selects_exact_reserved_legs_before_signaling() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    let c = store.connection().unwrap();
    let owner = crate::authority_facts::active_owner(&c).unwrap();
    let index = owner.private_executions.get().unwrap();
    {
        let mut state = index.0.write().unwrap();
        for (session, name) in [("call", "one"), ("call", "two"), ("other", "three")] {
            state.links.publish(Arc::new(Step {
                origin: Origin {
                    tenant: 1,
                    actor: 2,
                    room: 3,
                    id: format!("parent-{name}"),
                    hash: "digest".into(),
                    restore: false,
                    session: session.into(),
                },
                runtime: "runtime".into(),
                at: 1,
                link: Link::Candidate(Candidate {
                    connection: name.into(),
                    tenant: Some("tenant".into()),
                    credential: "key".into(),
                    primary: "primary".into(),
                    endpoint: "endpoint".into(),
                    revision: 4,
                    device: "phone".into(),
                    participant: "callee".into(),
                    epoch: 8,
                    audience: json!([["host", "caller", 3], ["guest", "callee", 8]]).to_string(),
                    offer: None,
                    sip_policy: Some("{}".into()),
                }),
            }));
        }
    }
    let read =
        |session: &str, name: Option<&str>| sip::snapshot_connections(&c, session, name).unwrap();
    assert_eq!(read("call", None).len(), 2);
    assert_eq!(
        audience(&c, "one").unwrap().unwrap(),
        json!([["host", "caller", 3], ["guest", "callee", 8]]).to_string()
    );
    assert!(audience(&c, "unreserved").unwrap().is_none());
    assert!(read("call", Some("three")).is_empty());
    assert!(read("other", Some("one")).is_empty());
    let selected = read("call", Some("one"));
    assert_eq!(selected.len(), 1);
    let (row, identity, tenant) = &selected[0];
    assert_eq!(row.connection_id, "one");
    assert_eq!(row.session_id, "call");
    assert_eq!(row.participant_id, "callee");
    assert_eq!(row.membership_epoch, 8);
    assert_eq!(row.device_id, "phone");
    assert_eq!(row.state, "preparing");
    assert_eq!(
        (row.generation, row.revision, row.stream_revision),
        (1, 1, None)
    );
    assert_eq!(identity, "guest");
    assert_eq!(tenant, "tenant");
}

#[test]
fn private_join_reservations_conflict_only_on_parent_or_child_identity() {
    let step = |parent: &str, name: &str| {
        Arc::new(Step {
            origin: Origin {
                tenant: 1,
                actor: 2,
                room: 3,
                id: parent.into(),
                hash: "digest".into(),
                restore: false,
                session: "call".into(),
            },
            runtime: "runtime".into(),
            at: 1,
            link: Link::Joined {
                participant: "ai".into(),
                epoch: 1,
                credential: "key".into(),
                endpoint: "device".into(),
                revision: 1,
                base: 4,
                effective: 6,
                invite: format!("{name}_invite"),
                accept: format!("{name}_accept"),
            },
        })
    };
    let mut directory = Directory::default();
    let a = step("first", "a");
    let b = step("second", "b");
    directory.reserve(&a).unwrap();
    directory.reserve(&b).unwrap();
    assert!(directory.reserve(&step("first", "c")).is_err());
    assert!(directory.reserve(&step("third", "a")).is_err());
    assert!(!directory.release(&step("first", "a")));
    assert!(directory.release(&a));
    directory.reserve(&a).unwrap();
    assert!(directory.release(&b));
    assert!(directory.release(&a));
    assert!(directory.claimed.is_empty() && directory.pending.is_empty());
}

#[cfg(test)]
pub(crate) fn refuse_reissue_for_test(store: &Store, id: &str) {
    let owner = store.require_runtime_owner().unwrap();
    let parent = native_control::session_parent(&owner, id).unwrap().unwrap();
    let state = owner.private_executions.get().unwrap().0.read().unwrap();
    let directory = &state.links;
    let issued = &directory.rows[&(id.to_owned(), "candidate")];
    assert!(directory.verify(&parent, issued).is_err());
    let mut altered = (**issued).clone();
    let Link::Candidate(leg) = &mut altered.link else {
        panic!()
    };
    assert!(leg.sip_policy.is_some());
    leg.connection = "a-second-reservation".into();
    assert!(directory.verify(&parent, &altered).is_err());
    assert!(directory.issued_candidate("a-second-reservation").is_none());
}
