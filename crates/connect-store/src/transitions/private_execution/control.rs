//! Subject 40 owns the request, subject 39 only the worker evidence. A
//! return's initial target belongs to its admission, so neither can survive
//! alone. Both replay and the admitting writer derive the same initial state.
use super::*;
use crate::runtime_membership::topology::attempts::control::{self, Parent};
use connect_protocol::transitions::{
    EffectState, IdempotencyMode, OperationEffect, TransitionIntent, TransitionRequest,
};
use std::sync::RwLockWriteGuard;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Return {
    pub(crate) target: Target,
    pub(crate) credential: String,
}

pub(crate) fn bind_return(
    store: &Store,
    c: &Connection,
    r: &TransitionRequest,
    actor: &crate::Actor,
    p: &Progress,
    checked: Option<&crate::transitions::native_returns::Target>,
) -> Result<Option<Return>> {
    let TransitionIntent::ConsultReturn {
        consultation_record_id,
        retained_connid,
    } = &r.intent
    else {
        return Ok(None);
    };
    let context = checked.ok_or_else(Error::forbidden)?;
    if consultation_record_id != &context.source
        || context.conversation != r.conversation_id
        || context.session != r.session_id
        || r.connection_id.as_ref() != Some(&context.primary)
        || retained_connid != &context.remote
        || actor.identity_id != p.issuer
        || p.command != "session.consult.return"
        || p.session != context.session
        || p.conversation != context.conversation
    {
        return Err(Error::forbidden());
    }
    let target = Target {
        source: consultation_record_id.clone(),
        context: crate::provisioning::canonical_json(&context.selection)?,
        audience: crate::provisioning::canonical_json(&context.audience)?,
    };
    // Only a target resolved from the signed control, applied private pair
    // and exact native or initial SIP slot can be mounted. The immutable selection
    // used by return_admission is exactly what this writer will sign.
    if !context.mounted() {
        // Standalone originals retain their physical checks.
        // The candidate is not a database row. Supply only the exact original
        // being admitted, preserving the same media lineage checks as the
        // historical adapter without publishing uncommitted authority.
        let sql = concat!(
            "WITH operations(record_id,command_type,state,digest,owner_id,connection_id,conversation_id,session_id)
            AS (SELECT ?1,'session.consult.return','accepted',?5,?8,?9,?10,?11) ",
            include_str!("return.sql")
        );
        let valid: bool = c
            .query_row(
                sql,
                params![
                    p.record,
                    target.source,
                    actor.credential_id,
                    store.runtime_epoch(),
                    p.original_digest,
                    target.context,
                    target.audience,
                    p.issuer,
                    context.primary,
                    p.conversation,
                    p.session
                ],
                |r| r.get(0),
            )
            .map_err(err)?;
        if !valid {
            return Err(Error::forbidden());
        }
    }
    store
        .authority_writer_boundary
        .stage_handoff_attempt(&p.session, &p.record, true, None)?;
    Ok(Some(Return {
        target,
        credential: actor.credential_id.clone(),
    }))
}

/// The immutable target and the one committed worker generation. The
/// issuing transaction's staged result is not custody for another action.
pub(crate) struct IssuedReturn {
    pub target: Arc<Target>,
    pub candidate: String,
    pub(in crate::transitions) credential: String,
    pub(in crate::transitions) runtime: String,
    pub(in crate::transitions) digest: String,
    pub(in crate::transitions) plan: Option<Arc<Plan>>,
    pub(in crate::transitions) started: bool,
    pub(in crate::transitions) applied: Option<Arc<String>>,
}
impl IssuedReturn {
    pub(in crate::transitions) fn matches(
        &self,
        attempt: &str,
        effect: &str,
        digest: &str,
        runtime: &str,
    ) -> bool {
        self.runtime == runtime
            && self
                .plan
                .as_ref()
                .is_some_and(|p| p.attempt == attempt && p.effect == effect && p.digest == digest)
    }
}

/// Choose the reader by the signed return original. Missing worker or
/// candidate evidence on an installed original must never try historical SQL.
pub(crate) fn issued_return(c: &Connection, id: &str) -> Result<Option<IssuedReturn>> {
    let Some(parent) = control::parent(c, id)? else {
        return Ok(None);
    };
    let signed = parent
        .admission
        .returning
        .as_ref()
        .ok_or_else(Error::forbidden)?;
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    let state = writer.private_executions.0.read().map_err(err)?;
    let a = state.records.get(id).ok_or_else(Error::forbidden)?;
    let target = a.target.as_ref().ok_or_else(Error::forbidden)?;
    let original = state
        .records
        .get(&target.source)
        .ok_or_else(Error::forbidden)?;
    let (origin, issued, leg) = state
        .links
        .binding(&target.source)
        .ok_or_else(Error::forbidden)?;
    if !owner.current()
        || !a.origin.restore
        || a.origin.id != id
        || a.origin != origin_for(&parent)
        || a.runtime != parent.admission.runtime
        || a.credential != signed.credential
        || target.source != signed.target.source
        || target.context != signed.target.context
        || target.audience != signed.target.audience
        || original.origin != *origin
        || origin.restore
        || origin.id != target.source
        || origin.session != a.origin.session
        || (origin.tenant, origin.room) != (a.origin.tenant, a.origin.room)
        || !original.started
        || original.applied.is_none()
        || original.runtime != a.runtime
        || issued != a.runtime
        || leg.audience != target.audience
        || (a.submitted() && state.returning.get(&target.source) != Some(&a.origin.id))
    {
        return Err(Error::forbidden());
    }
    Ok(Some(IssuedReturn {
        target: target.clone(),
        candidate: leg.connection.clone(),
        credential: a.credential.clone(),
        runtime: a.runtime.clone(),
        digest: a.origin.hash.clone(),
        plan: a.plan.clone(),
        started: a.submitted(),
        applied: a.applied.clone(),
    }))
}

fn origin_for(parent: &Parent) -> Origin {
    let (tenant, actor, room) = parent.scope;
    let p = &parent.progress;
    Origin {
        tenant,
        actor,
        room,
        id: p.record.clone(),
        hash: p.original_digest.clone(),
        restore: p.command == "session.consult.return",
        session: p.session.clone(),
    }
}

fn seed(parent: &Parent, returning: &Return) -> Evidence {
    Evidence {
        origin: origin_for(parent),
        version: 1,
        at: parent.created,
        change: Change::Return {
            target: returning.target.clone(),
            credential: returning.credential.clone(),
            runtime: parent.admission.runtime.clone(),
        },
        ordinary_anchor: 0,
        progress: None,
        media: Vec::new(),
    }
}

pub(crate) struct Prepared<'a> {
    state: RwLockWriteGuard<'a, State>,
    next: Arc<Attempt>,
}
impl Prepared<'_> {
    pub(crate) fn publish(mut self) {
        self.state.publish(self.next);
    }
}

pub(crate) fn prepare_parent<'a>(
    owner: &'a InstallationOwnership,
    parent: &Parent,
) -> Result<Option<Prepared<'a>>> {
    let Some(returning) = &parent.admission.returning else {
        return Ok(None);
    };
    let index = owner.private_executions.get().ok_or_else(Error::storage)?;
    let state = index.0.write().map_err(err)?;
    let next = Arc::new(state.next(&seed(parent, returning))?);
    Ok(Some(Prepared { state, next }))
}

#[derive(Clone, Copy)]
pub(crate) struct Physical {
    pub(crate) steps: u64,
    pub(crate) spent: bool,
    /// The effect's owner has yet to report how it ended: the media switch
    /// this attempt started, or the captured provider when no attempt exists.
    pub(crate) reporting: bool,
    /// No media switch was submitted, and the captured provider still exists.
    pub(crate) provider_only: bool,
    /// The submitted media switch is proved to have changed nothing.
    pub(crate) unchanged: bool,
    /// The switch of a consultation is recorded.
    pub(crate) switched: bool,
}
impl Attempt {
    /// A switch that is proved to have changed nothing counts as never made.
    /// The attempt itself is used up and cannot begin again.
    pub(super) fn submitted(&self) -> bool {
        self.started && !self.unchanged
    }
    /// Whether the call may have been taken from everybody but the consulted
    /// person. It is not only while the consultation is of the kind that
    /// closes it at the switch, the media engine has not been given that
    /// switch, no result is recorded and nobody doubts one, and the process
    /// that began the attempt still knows it. Then the engine changed nothing.
    pub(super) fn closed(&self) -> bool {
        self.cut.load(Ordering::Acquire) != AudienceCut::OPEN
            || self.applied.is_some()
            || self.uncertain
            || (self.submitted() && !self.handed_out.load(Ordering::Acquire))
    }
    /// The journal says that this consultation's switch happened. Whatever is
    /// recorded after that, or was doubted before it, doesn't undo it.
    pub(super) fn switched(&self) -> bool {
        self.applied.is_some() && !self.origin.restore
    }
    fn physical(&self) -> Physical {
        Physical {
            steps: self.events.len() as u64,
            spent: self.submitted() || self.uncertain,
            reporting: self.submitted() && (!self.uncertain || self.switched()),
            provider_only: false,
            unchanged: self.unchanged,
            switched: self.switched(),
        }
    }
}
impl Replay {
    pub(crate) fn physical(&self, id: &str) -> Option<Physical> {
        combine(
            self.0.records.get(id).map(|a| a.physical()),
            self.0.providers.get(id).map(Arc::as_ref),
            self.0.sip.spent(id),
        )
    }
    pub(crate) fn restore_parent(
        &mut self,
        c: &Connection,
        parent: &Parent,
        seq: i64,
    ) -> Result<()> {
        let Some(r) = &parent.admission.returning else {
            return Ok(());
        };
        let original = self
            .0
            .records
            .get(&r.target.source)
            .ok_or_else(Error::storage)?;
        let o = &original.origin;
        if !original.started
            || original.applied.is_none()
            || o.restore
            || o.session != parent.progress.session
            || (o.tenant, o.room) != (parent.scope.0, parent.scope.2)
            || original.runtime != parent.admission.runtime
            || !self
                .1
                .matches_credential(c, seq, &r.credential, &parent.progress.issuer)?
            || parent.admission.members.get(&parent.progress.participant)
                != Some(&(parent.progress.issuer.clone(), parent.progress.epoch))
        {
            return Err(Error::storage());
        }
        let next = self.0.next(&seed(parent, r))?;
        self.0.publish(Arc::new(next));
        Ok(())
    }
}

fn find(c: &Connection, id: &str) -> Result<Option<Arc<Attempt>>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(index) = owner.private_executions.get() else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let s = index.0.read().map_err(err)?;
    Ok(s.staged
        .as_ref()
        .filter(|(thread, a)| *thread == std::thread::current().id() && a.origin.id == id)
        .map(|(_, a)| a)
        .or_else(|| s.records.get(id))
        .cloned())
}
/// The begin of this original is about to give its caller the attempt.
pub(crate) struct HandOut(Arc<AtomicBool>);
impl HandOut {
    /// Call after the commit and before the attempt leaves the Store.
    pub(crate) fn done(self) -> Result<()> {
        #[cfg(test)]
        if LOSE_ANSWER.take() {
            return Err(Error::storage());
        }
        self.0.store(true, Ordering::Release);
        Ok(())
    }
}
/// Whether the call of one consultation is still open to everybody. It lives
/// in this process only, beside the record, and is one atomic value: reading
/// and changing it takes no lock and never waits. A record that is read back
/// from the journal starts as `HELD`, so nothing is open after a restart.
#[derive(Clone)]
pub(crate) struct AudienceCut(Arc<AtomicU8>);
impl AudienceCut {
    /// Closed from the prepare on, as every consultation was before.
    pub(super) const HELD: u8 = 0;
    /// The call goes on until the media engine is given the switch.
    pub(super) const OPEN: u8 = 1;
    /// The media engine was given the switch.
    pub(super) const CUT: u8 = 2;
    pub(crate) fn close(&self) {
        let _ = self
            .0
            .compare_exchange(Self::OPEN, Self::CUT, Ordering::AcqRel, Ordering::Acquire);
    }
    /// Only when it is certain that the media engine published nothing.
    pub(crate) fn nothing_published(&self) {
        let _ = self
            .0
            .compare_exchange(Self::CUT, Self::OPEN, Ordering::AcqRel, Ordering::Acquire);
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn detached() -> Self {
        Self(Default::default())
    }
    #[cfg(test)]
    pub(super) fn of_for_test(attempt: &Attempt) -> Self {
        Self(attempt.cut.clone())
    }
}
impl Attempt {
    /// This consultation closes its call at the switch. Said once, by the
    /// commit that prepares it, before anybody can read the attempt.
    pub(super) fn opens_until_the_switch(&self) {
        self.cut.store(AudienceCut::OPEN, Ordering::Release);
    }
}
/// The mark of the begun attempt of this consultation.
pub(crate) fn audience_cut(c: &Connection, id: &str, attempt: &str) -> Result<AudienceCut> {
    let found = find(c, id)?.ok_or_else(Error::forbidden)?;
    if !found.submitted()
        || found.origin.restore
        || found
            .plan
            .as_ref()
            .is_none_or(|plan| plan.attempt != attempt)
    {
        return Err(Error::forbidden());
    }
    Ok(AudienceCut(found.cut.clone()))
}
pub(crate) fn hand_out(c: &Connection, id: &str) -> Result<HandOut> {
    let attempt = find(c, id)?.ok_or_else(Error::storage)?;
    Ok(HandOut(attempt.handed_out.clone()))
}
#[cfg(test)]
thread_local! {
    /// The next begin on this thread is saved, and its caller gets an error.
    pub(crate) static LOSE_ANSWER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
/// The issued attempt that this proof names, and no other.
pub(super) fn exact(c: &Connection, proof: &unchanged::Proof<'_>) -> Result<Arc<Attempt>> {
    find(c, proof.record)?
        .filter(|a| {
            a.runtime == proof.runtime
                && a.plan.as_ref().is_some_and(|p| {
                    p.attempt == proof.attempt
                        && p.effect == proof.effect
                        && p.digest == proof.digest
                })
        })
        .ok_or_else(Error::forbidden)
}
pub(crate) fn physical(c: &Connection, id: &str) -> Result<Option<Physical>> {
    Ok(combine(
        find(c, id)?.map(|a| a.physical()),
        provider::find(c, id)?.as_deref(),
        sip::outstanding(c, id)?,
    ))
}
/// This original has reserved its provider and prepared no media switch.
/// Nobody's audience depends on it yet.
pub(crate) fn initializing(c: &Connection, id: &str) -> Result<bool> {
    Ok(find(c, id)?.is_none() && provider::find(c, id)?.is_some() && !sip::outstanding(c, id)?)
}
/// Only the captured provider is left of this original, and its owner is here
/// to report how it ended.
pub(crate) fn awaits_provider(c: &Connection, store: &Store, id: &str) -> Result<bool> {
    Ok(physical(c, id)?.is_some_and(|p| p.provider_only)
        && provider::owned(c, id)?
        && control::parent(c, id)?
            .is_some_and(|original| original.admission.runtime == store.runtime_epoch()))
}
/// A cancelled or stopped original that only waits for that report. Until then
/// nothing settles it, so reading its status needs no writer.
pub(crate) fn provider_ending(c: &Connection, store: &Store, id: &str) -> Result<bool> {
    Ok(control::ending(c, id)? && awaits_provider(c, store, id)?)
}
fn combine(
    attempt: Option<Physical>,
    provider: Option<&provider::Provider>,
    sip_spent: bool,
) -> Option<Physical> {
    let attempt = if sip_spent {
        Some(Physical {
            spent: true,
            reporting: false,
            provider_only: false,
            unchanged: attempt.is_some_and(|a| a.unchanged),
            switched: attempt.is_some_and(|a| a.switched),
            steps: attempt.map_or(0, |a| a.steps),
        })
    } else {
        attempt
    };
    let Some(v) = provider else { return attempt };
    let mut p = attempt.unwrap_or(Physical {
        steps: 0,
        spent: false,
        reporting: false,
        provider_only: false,
        unchanged: false,
        switched: false,
    });
    p.provider_only = !p.spent && v.closing();
    p.reporting |= p.provider_only;
    p.steps += v.events.len() as u64;
    p.spent |= v.outstanding();
    Some(p)
}

/// Project the holder of the only legitimate submission privilege. A
/// settled or uncertain worker cannot use the historical lease for new IO.
pub(crate) fn hydrate(
    c: &Connection,
    row: &mut crate::transitions::rows::Saved,
) -> Result<Vec<(u64, String)>> {
    let record = &mut row.record;
    let ending = record.state == OperationState::Preparing;
    let mut events = Vec::new();
    if let Some(provider) = provider::find(c, &record.record_id)? {
        row.native_provider = true;
        events.extend(provider.events.iter().cloned());
        record.revision = record
            .revision
            .checked_add(events.len() as u64)
            .ok_or_else(Error::storage)?;
        record.updated_at = record.updated_at.max(provider.updated);
        // A requested cancellation leaves the original preparing until the
        // provider's owner reports its end.
        if matches!(
            record.state,
            OperationState::Accepted | OperationState::Preparing
        ) {
            record.state = match provider.state() {
                OperationState::Accepted => record.state,
                state => state,
            }
        }
    }
    let Some(a) = find(c, &record.record_id)? else {
        return Ok(events);
    };
    if a.origin.hash != row.digest
        || a.origin.session != record.session_id.as_deref().unwrap_or_default()
        || a.origin.restore != (record.command_type == "session.consult.return")
    {
        return Err(Error::storage());
    }
    record.updated_at = record.updated_at.max(a.at);
    record.revision = record
        .revision
        .checked_add(a.events.len() as u64)
        .filter(|v| *v < 9_007_199_254_740_991)
        .ok_or_else(Error::storage)?;
    row.native_return = a.origin.restore;
    row.native_consultation = !a.origin.restore && a.plan.is_some();
    if let Some(p) = &a.plan {
        if matches!(
            record.state,
            OperationState::Accepted | OperationState::Preparing
        ) {
            if a.uncertain && !a.switched() {
                record.state = OperationState::Unknown;
                record.problem = None;
            } else {
                record.state = OperationState::Preparing;
                if a.submitted() || !(ending || a.unchanged) {
                    row.worker = Some(p.attempt.clone());
                    row.lease_until = Some(p.until);
                    row.runtime = Some(p.worker.clone());
                }
            }
        }
        row.generation = 1;
        let state = if a.applied.is_some() {
            EffectState::Confirmed
        } else if !a.started
            && (ending || record.state.terminal() || record.state == OperationState::Unknown)
        {
            EffectState::Cancelled
        } else if !a.started {
            EffectState::Prepared
        } else if a.unchanged {
            EffectState::Failed
        } else if record.state == OperationState::Unknown {
            EffectState::Unknown
        } else {
            EffectState::Submitting
        };
        record.effects.push(OperationEffect {
            id: p.effect.clone(),
            provider: (if a.origin.restore {
                "native-consultation-return"
            } else {
                "native-consultation"
            })
            .into(),
            correlation_key: record.record_id.clone(),
            idempotency: IdempotencyMode::None,
            state,
            attempt: u64::from(a.started),
            compensates_effect_id: None,
            submission_generation: u64::from(a.started),
        });
    }
    for (revision, id) in &a.events {
        events.push((u64::try_from(*revision).map_err(err)?, id.clone()))
    }
    Ok(events)
}

pub(super) fn validate(parent: &Parent, e: &Evidence, previous: Option<&Attempt>) -> Result<()> {
    let p = &parent.progress;
    if matches!(
        e.change,
        Change::Ended(_) | Change::Decoded | Change::Failure(_)
    ) && e.progress.is_none()
    {
        // The consultation's own operation may be long completed or unknown.
        // What became of the talk after its switch, and its first sound, change
        // neither its state nor its revision.
        if p.command != "session.consult" || origin_for(parent) != e.origin || e.progress.is_some()
        {
            return Err(Error::storage());
        }
        return dispatch(parent, e, previous);
    }
    let prior = parent.revision + previous.map_or(0, |a| a.events.len() as u64);
    if !matches!(
        p.command.as_str(),
        "session.consult" | "session.consult.return"
    ) || p.state.terminal()
        || origin_for(parent) != e.origin
        || !match p.state {
            OperationState::Accepted => true,
            // A cancelled original takes only the report of what it started.
            OperationState::Preparing => matches!(
                &e.change,
                Change::Applied(_)
                    | Change::NotApplied
                    | Change::Failure(_)
                    | Change::Decoded
                    | Change::Uncertain
            ),
            OperationState::Unknown => matches!(
                &e.change,
                Change::Applied(_) | Change::Failure(_) | Change::Decoded
            ),
            _ => false,
        }
        || matches!(&e.change, Change::Return { .. })
        || matches!(&e.change,Change::Prepare{runtime,expires,plan,..} if runtime!=&parent.admission.runtime || plan.until>*expires || plan.until>parent.admission.expires)
        || matches!(&e.change,Change::Restore(plan) if plan.until>parent.admission.expires)
    {
        return Err(Error::storage());
    }
    dispatch(parent, e, previous)?;
    let next = e.progress.as_ref().ok_or_else(Error::storage)?;
    if next.state != basis(parent, previous, &e.change)?.state
        || next.record != p.record
        || next.command != p.command
        || next.issuer != p.issuer
        || next.epoch != p.epoch
        || next.participant != p.participant
        || next.conversation != p.conversation
        || next.operation != p.operation
        || next.previous != prior
        || e.ordinary_anchor != next.revision as i64
    {
        return Err(Error::storage());
    }
    Ok(())
}

pub(super) fn basis(
    parent: &Parent,
    previous: Option<&Attempt>,
    change: &Change,
) -> Result<Progress> {
    let mut p = parent.progress.clone();
    p.previous = parent.revision + previous.map_or(0, |a| a.events.len() as u64);
    p.revision = p.previous.checked_add(1).ok_or_else(Error::storage)?;
    p.state = if matches!(change, Change::Uncertain)
        || p.state == OperationState::Unknown
        || previous.is_some_and(|a| {
            a.uncertain
                && !a.switched()
                && (a.origin.restore || !matches!(change, Change::Applied(_)))
        }) {
        OperationState::Unknown
    } else {
        OperationState::Preparing
    };
    Ok(p)
}

pub(super) fn original(c: &Connection, id: &str) -> Result<Option<Parent>> {
    control::parent(c, id)
}
pub(super) fn origin(parent: &Parent) -> Origin {
    origin_for(parent)
}

/// Replay selects the same row from immutable evidence. No operation row,
/// label, or uncertainty observation may grant a second publication.
fn dispatch(parent: &Parent, e: &Evidence, previous: Option<&Attempt>) -> Result<()> {
    use crate::transitions::handoff_control::chart::select;
    use connect_orchestration::typed::connection_selection::{Event, GuardValues};
    let from = standing::attempt(previous);
    // The journal records what happened to the audio. Whether somebody was
    // gone by then is for the live Session, which chose the row that
    // followed. All rows of one answer record the same.
    let mut grant = GuardValues {
        fact_parties_present: true,
        fact_consultant_present: true,
        fact_not_remote_alone: true,
        event_custody_matches_fact_custody: origin_for(parent) == e.origin,
        event_now: Some(e.at.try_into().map_err(err)?),
        ..GuardValues::default()
    };
    match &e.change {
        Change::Prepare { .. } => {
            grant.event_applied_witness = parent.revision > 0 && previous.is_none();
            select(
                from,
                Event::ConsultReserved,
                grant,
                &["adapter.preparePrivateLeg"],
            )?;
        }
        Change::Begin if !e.origin.restore => {
            let plan = previous
                .and_then(|a| a.plan.as_ref())
                .ok_or_else(Error::storage)?;
            grant.fact_prepare_deadline = Some(plan.until.try_into().map_err(err)?);
            grant.event_binding_matches_fact_binding =
                plan.digest == hex::encode(Sha256::digest(plan.plan.as_bytes()));
            grant.fact_private_scope = previous.is_some_and(|a| {
                a.origin == e.origin && !a.started && a.runtime == parent.admission.runtime
            });
            select(
                from,
                Event::ConsultPrepared,
                grant,
                &["core.publishPrivateGraph"],
            )?;
        }
        Change::Uncertain => {
            if e.origin.restore {
                select(
                    from,
                    Event::ReturnUnknown,
                    grant,
                    &["executor.reconcileOriginalCut"],
                )?;
            } else {
                select(
                    from,
                    Event::ConsultUnknown,
                    grant,
                    &["executor.reconcileOriginalCut"],
                )?;
            }
        }
        Change::NotApplied => {
            grant.event_definitely_not_applied =
                previous.is_some_and(|a| a.submitted() && a.applied.is_none());
            // The Store discards the consultant's leg when this original ends.
            let (event, effect) = if e.origin.restore {
                (Event::ReturnRefusedPartiesPresent, "journal.settleOriginal")
            } else {
                (Event::ConsultRefused, "adapter.discardCandidate")
            };
            select(from, event, grant, &[effect])?;
        }
        Change::Applied(v) => {
            grant.event_applied_witness = previous
                .is_some_and(|a| a.submitted() && a.applied.is_none() && a.origin == e.origin)
                && json(v)?.is_object();
            if e.origin.restore {
                select(
                    from,
                    Event::ReturnAppliedWithAgent,
                    grant,
                    &["adapter.joinPrivateCandidate", "journal.recordReturn"],
                )?;
            } else {
                select(
                    from,
                    Event::ConsultAppliedPartiesPresent,
                    grant,
                    &["journal.recordConsult"],
                )?;
            }
        }
        Change::Ended(end) => {
            // Shutting the device off is never recorded, so the hold is ended
            // from the state in which Core restores the call.
            if from != standing::Floor::Private {
                return Err(Error::storage());
            }
            grant.event_applied_witness = json(&end.observation)?.is_object();
            select(
                standing::Floor::Lifting,
                Event::ConsultHoldEnded,
                grant,
                &["journal.recordConsultEnded"],
            )?;
        }
        _ => (),
    }
    Ok(())
}
