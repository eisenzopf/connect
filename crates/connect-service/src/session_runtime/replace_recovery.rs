//! Start-up recovery of runtime-owned replaces (boundary entry 1).
//!
//! Before the service admits any new work, it reads what earlier processes
//! (other owner epochs) left unfinished in `connect-durable`, hands it to the
//! runtime's pure [`recovery::recover`], applies the close-outs as conditional
//! writes in one transaction, and holds again the capacity that every
//! operation ending Unknown still owes (an Interrupted close-out is a
//! finished failure and holds nothing). Nothing is resent.
//! This is the only place durable records inform the replace path.
#[path = "replace_recovery_journal.rs"]
mod closeouts;
#[path = "replace_recovery_lifetimes.rs"]
mod lifetimes;
use super::durable_binding::JournalWriter;
use super::durable_sink::{offer_id, replacement_id, session_end_id};
use super::replace::{
    custody::{Dials, Lost},
    decisions::Snapshot as Decisions,
};
use connect_durable as durable;
use connect_session_runtime::recovery::{
    self, EffectPhase, OperationClose, OperationPhase, Reach, RecoveryInput, RecoveryPlan, Rehold,
    Reservation, Reserved,
};
use std::{collections::HashMap, sync::Arc};

/// What recovery did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Recovered {
    pub(crate) membership: Arc<super::membership_journal::Catalog>,
    /// These remain fenced even on a later boot with no new close-outs.
    pub(crate) unresolved_ends: Arc<super::ending::UnresolvedEnds>,
    /// Operations closed: Failed `interrupted`, Failed `expired` or Unknown.
    pub(crate) closed: Vec<durable::OperationRecord>,
    /// Effect attempts closed Unknown.
    pub(crate) effects: usize,
    /// Capacity entries to hold again before admission.
    pub(crate) rehold: Vec<Rehold>,
    /// An unsettled dial is returned to its adapter for teardown by the
    /// Call-ID recorded before dispatch. A restart never redials.
    pub(crate) teardown: Vec<Teardown>,
    /// Telephone moves whose outcome stays unknown, for an attributed release.
    pub(crate) lost: Lost,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Teardown {
    pub(crate) operation: String,
    pub(crate) call_id: String,
}

/// The terminal reserve the accept recorded, if it is a native command that
/// took one, under the capacity scope of the row's own tenant key (no
/// lookup: the replace path scopes capacity by `tenant_k`).
fn reservation(record: &durable::OperationRecord) -> Option<Reservation> {
    if matches!(
        record.command,
        durable::Command::ConnectionEnd
            | durable::Command::ConnectionUpdate
            | durable::Command::CapabilityAdvertise
            | durable::Command::StreamSubscribe
            | durable::Command::StreamUnsubscribe
            | durable::Command::StreamReconcile
    ) {
        return Some(Reservation {
            tenant: super::replace::capacity_tenant(record.tenant().get())?,
            kind: Reserved::Stream,
        });
    }
    if !matches!(
        record.command,
        durable::Command::ConnectionReplace | durable::Command::ConnectionOffer
    ) {
        return None;
    }
    Some(Reservation {
        tenant: super::replace::capacity_tenant(record.tenant().get())?,
        kind: Reserved::Native {
            reserve: record.terminal_reserve?,
        },
    })
}

fn phase(record: &durable::OperationRecord) -> Option<OperationPhase> {
    use durable::Status as S;
    match record.status().ok()? {
        S::Accepted => Some(OperationPhase::Accepted),
        S::Committing => Some(OperationPhase::Committing),
        S::Unknown => Some(OperationPhase::Unknown),
        // An interrupted close-out is a finished failure; a retry is a new
        // admission, so it holds nothing across a restart.
        S::Interrupted | S::Succeeded | S::Failed(_) | S::Expired | S::Cancelled => None,
    }
}

fn effect_phase(state: durable::EffectState) -> EffectPhase {
    match state {
        durable::EffectState::Submitting => EffectPhase::Submitting,
        durable::EffectState::Confirmed => EffectPhase::Confirmed { undone: false },
        durable::EffectState::Failed => EffectPhase::Failed,
        durable::EffectState::Unknown => EffectPhase::Unknown,
    }
}

/// Close unfinished operations in one transaction, then retire prior device
/// registrations before serving. `now_ms` is wall time in Unix milliseconds,
/// the unit of `expires_at`. Each release is an idempotent lifetime observation.
pub(crate) async fn recover_settled(
    durable: &durable::Durable,
    journal: Arc<dyn JournalWriter>,
    decisions: Decisions,
    now_ms: u64,
) -> Result<Recovered, durable::Error> {
    recover_with_cost(durable, journal, decisions, now_ms)
        .await
        .map(|(recovered, _)| recovered)
}

/// For a journal that holds no release.
#[cfg(test)]
pub(crate) async fn recover_unfinished(
    durable: &durable::Durable,
    journal: Arc<dyn JournalWriter>,
    now_ms: u64,
) -> Result<Recovered, durable::Error> {
    recover_settled(durable, journal, Decisions::default(), now_ms).await
}

async fn recover_with_cost(
    durable: &durable::Durable,
    journal: Arc<dyn JournalWriter>,
    decisions: Decisions,
    now_ms: u64,
) -> Result<(Recovered, durable::Cost), durable::Error> {
    let current_epoch = durable.owner_epoch();
    let current = current_epoch.to_string();
    let ids = durable.ids().clone();
    let unit = journal.unit().map_err(|_| durable::Error::Storage)?;
    let releases = journal.clone();
    let done = durable
        .write(move |tx| {
            let (operations, effects) = {
                let reads = tx.reads();
                (reads.unfinished_operations()?, reads.unfinished_effects()?)
            };
            let dials = Dials::new(tx.reads().telephone_dials()?, current_epoch)?;
            let released = dials.released(&decisions, current_epoch)?;
            // The writer is shared. Recover only bound Session commands
            // and effects. Retain stable keys and input order, with one
            // index per collection instead of a scan for every decision.
            let mut by_op = HashMap::with_capacity(operations.len());
            let mut inputs = Vec::with_capacity(operations.len());
            let mut unresolved_ends = super::ending::UnresolvedEnds::default();
            for record in &operations {
                let key = match record.command {
                    durable::Command::SessionEnd => {
                        super::ending::source(record)?;
                        unresolved_ends.retain(record)?;
                        session_end_id
                    }
                    durable::Command::ConnectionReplace => {
                        super::durable_binding::replacement_source(record)?;
                        replacement_id
                    }
                    durable::Command::ConnectionOffer
                    | durable::Command::ConnectionEnd
                    | durable::Command::ConnectionUpdate
                    | durable::Command::CapabilityAdvertise
                    | durable::Command::StreamSubscribe
                    | durable::Command::StreamUnsubscribe
                    | durable::Command::StreamReconcile
                        if record.source.is_some() =>
                    {
                        super::offer_journal::source(record)?;
                        offer_id
                    }
                    _ => continue,
                };
                by_op.insert(record.op.get(), record);
                let original = std::str::from_utf8(&record.operation_id)
                    .ok()
                    .and_then(|id| key(record.tenant().get(), record.owner.get(), id));
                let (Some(phase), Some(original)) = (phase(record), original) else {
                    return Err(durable::Error::Invalid(
                        "invalid unfinished Session operation",
                    ));
                };
                // A private invocation can be outstanding before the public
                // device cut. Keep custody across restart until its observation.
                let phase = if phase == OperationPhase::Accepted
                    && tx.reads().movement_setup_pending(record.op)
                {
                    OperationPhase::Committing
                } else {
                    phase
                };
                inputs.push(recovery::OperationRecord {
                    record: record.op.get().to_string().into(),
                    original,
                    revision: record.revision,
                    phase,
                    epoch: record.owner_epoch.to_string().into(),
                    expires_at: record.expires_at.and_then(|at| u64::try_from(at).ok()),
                    reservation: reservation(record),
                    released: released.contains(&record.op.get()),
                });
            }
            let mut by_effect = HashMap::with_capacity(effects.len());
            let mut teardown = Vec::new();
            let mut effect_inputs = Vec::with_capacity(effects.len());
            for effect in &effects {
                let Some(record) = by_op.get(&effect.op.get()) else {
                    continue;
                };
                by_effect.insert(effect.effect.get(), effect);
                if effect.provider == durable::Provider::SipReplace
                    && effect.owner_epoch != current_epoch
                {
                    let call_id = effect
                        .provider_ref
                        .clone()
                        .filter(|id| !id.is_empty())
                        .ok_or(durable::Error::Invalid("missing dial Call-ID"))?;
                    let operation = std::str::from_utf8(&record.operation_id)
                        .map_err(|_| durable::Error::Invalid("invalid dial original"))?
                        .to_owned();
                    teardown.push(Teardown { operation, call_id });
                }
                effect_inputs.push(recovery::EffectRecord {
                    effect: effect.effect.get().to_string().into(),
                    attempt: effect.effect.get().to_string().into(),
                    record: effect.op.get().to_string().into(),
                    // Every recorded attempt leaves the process (results only).
                    reach: Reach::External,
                    phase: effect_phase(effect.state),
                    epoch: effect.owner_epoch.to_string().into(),
                });
            }
            let plan: RecoveryPlan = recovery::recover(&RecoveryInput {
                current_epoch: &current,
                now: now_ms,
                operations: &inputs,
                effects: &effect_inputs,
            })
            .map_err(|_| durable::Error::Invalid("recovery input breaks uniqueness"))?;
            let mut closed = Vec::with_capacity(plan.operations.len());
            for decision in &plan.operations {
                let record = decision
                    .record
                    .parse::<i64>()
                    .ok()
                    .and_then(|k| by_op.get(&k))
                    .ok_or(durable::Error::Invalid("unknown close-out record"))?;
                let close = match decision.to {
                    OperationClose::Interrupted => durable::Close::Interrupted,
                    OperationClose::Expired => durable::Close::Expired,
                    OperationClose::Unknown => durable::Close::Unknown,
                };
                let done = tx.close_operation(record.op, record.state, record.revision, close)?;
                unresolved_ends.retain(&done)?;
                closed.push(done);
            }
            // A move that was already unknown, or is closed so now, keeps its
            // hold until a release. Every other close-out holds nothing.
            let unknown: std::collections::HashSet<_> = closed
                .iter()
                .filter(|done| done.status() == Ok(durable::Status::Unknown))
                .map(|done| done.op.get())
                .collect();
            let mut lost = Lost::with_capacity(plan.rehold.len());
            for input in &inputs {
                let key = input.record.parse::<i64>().ok();
                let record = key
                    .and_then(|k| by_op.get(&k))
                    .ok_or(durable::Error::Invalid("unknown lost move"))?;
                if input.phase == OperationPhase::Unknown || unknown.contains(&record.op.get()) {
                    dials.lose(record, &input.original, &released, &ids, &mut lost);
                }
            }
            // A failed lookup or a later batch failure aborts the entire
            // job. Keep the Store change guard in the job until COMMIT,
            // including when the original caller stops awaiting the result.
            closeouts::append(tx, journal.as_ref(), &ids, &closed)?;
            let mut closed_effects = 0;
            for decision in &plan.effects {
                if decision.to != recovery::EffectClose::Unknown
                    || decision.from == EffectPhase::Unknown
                {
                    continue;
                }
                let effect = decision
                    .effect
                    .parse::<i64>()
                    .ok()
                    .and_then(|k| by_effect.get(&k))
                    .ok_or(durable::Error::Invalid("unknown close-out effect"))?;
                tx.close_effect_unknown(effect.effect, effect.owner_epoch)?;
                closed_effects += 1;
            }
            Ok((
                Recovered {
                    membership: Default::default(),
                    unresolved_ends: Arc::new(unresolved_ends),
                    closed,
                    effects: closed_effects,
                    rehold: plan.rehold,
                    teardown,
                    lost,
                },
                unit,
            ))
        })
        .await?;
    let (recovered, unit) = done.value;
    drop(unit);
    // Completed operations are absent from unfinished_operations. Recover
    // their lost local registrations, independently of operation settlement.
    let cost = lifetimes::retire(durable, releases).await?;
    Ok((recovered, done.cost + cost))
}

#[cfg(test)]
#[path = "replace_recovery_tests.rs"]
pub(super) mod tests;
