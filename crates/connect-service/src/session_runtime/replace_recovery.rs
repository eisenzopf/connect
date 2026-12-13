//! Start-up recovery of runtime-owned replaces (boundary entry 1).
//!
//! Before the service admits any new work, it reads what earlier processes
//! (other owner epochs) left unfinished in `connect-durable`, hands it to the
//! runtime's pure [`recovery::recover`], applies the close-outs as conditional
//! writes in one transaction, and holds again the capacity that every
//! operation ending Unknown or Interrupted still owes. Nothing is resent.
//! This is the only place durable records inform the replace path.
use super::replace::TERMINAL_RESERVE;
use connect_durable as durable;
use connect_session_runtime::recovery::{
    self, EffectPhase, OperationClose, OperationPhase, Reach, RecoveryInput, RecoveryPlan, Rehold,
    Reservation, Reserved,
};
use connect_session_runtime::{OriginalId, TenantId};

/// What recovery did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Recovered {
    /// Operations closed: Failed `interrupted`, Failed `expired` or Unknown.
    pub(crate) closed: Vec<durable::OperationRecord>,
    /// Effect attempts closed Unknown.
    pub(crate) effects: usize,
    /// Capacity entries to hold again before admission.
    pub(crate) rehold: Vec<Rehold>,
    /// Records skipped because they are not readable as runtime operations
    /// (a malformed operation ID, say). Reported, never guessed at.
    pub(crate) skipped: usize,
}

/// The terminal reserve the accepted intent recorded, if it is a native
/// command that took one.
fn reservation(record: &durable::OperationRecord) -> Option<Reservation> {
    if record.command_type != "connection.replace" {
        return None;
    }
    let intent: serde_json::Value = serde_json::from_str(record.intent_json.as_deref()?).ok()?;
    let reserve = u16::try_from(intent[TERMINAL_RESERVE].as_u64()?).ok()?;
    Some(Reservation {
        tenant: TenantId::new(&record.key.tenant_id).ok()?,
        kind: Reserved::Native { reserve },
    })
}

fn phase(state: durable::OperationState, code: Option<&str>) -> Option<OperationPhase> {
    use durable::OperationState as S;
    match state {
        S::Accepted => Some(OperationPhase::Accepted),
        S::Committing => Some(OperationPhase::Committing),
        S::Unknown => Some(OperationPhase::Unknown),
        S::Failed if code == Some(durable::INTERRUPTED) => Some(OperationPhase::Interrupted),
        S::Succeeded | S::Failed => None,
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

/// Plan and apply recovery in one durable transaction. `now_ms` is wall time
/// in Unix milliseconds, the unit of `expires_at`.
pub(crate) async fn recover_unfinished(
    durable: &durable::Durable,
    now_ms: u64,
) -> Result<Recovered, durable::Error> {
    let current = durable.owner_epoch().to_owned();
    durable
        .write(move |tx| {
            let (operations, effects) = {
                let reads = tx.reads();
                (reads.unfinished_operations()?, reads.unfinished_effects()?)
            };
            let mut skipped = 0;
            let mut inputs = Vec::with_capacity(operations.len());
            for record in &operations {
                let (Some(phase), Ok(original)) = (
                    phase(record.state, record.code.as_deref()),
                    OriginalId::new(&record.key.operation_id),
                ) else {
                    skipped += 1;
                    continue;
                };
                inputs.push(recovery::OperationRecord {
                    record: record.record_id.to_string().into(),
                    original,
                    revision: record.revision,
                    phase,
                    epoch: record.owner_epoch.as_str().into(),
                    expires_at: record.expires_at.and_then(|at| u64::try_from(at).ok()),
                    reservation: reservation(record),
                    cancel_requested: false,
                });
            }
            let effect_inputs: Vec<recovery::EffectRecord> = effects
                .iter()
                .map(|effect| recovery::EffectRecord {
                    effect: effect.id.as_str().into(),
                    attempt: effect.id.as_str().into(),
                    record: effect.operation_record_id.to_string().into(),
                    // Every recorded attempt leaves the process (results only).
                    reach: Reach::External,
                    phase: effect_phase(effect.state),
                    epoch: effect.owner_epoch.as_str().into(),
                })
                .collect();
            let plan: RecoveryPlan = recovery::recover(&RecoveryInput {
                current_epoch: &current,
                now: now_ms,
                operations: &inputs,
                effects: &effect_inputs,
            })
            .map_err(|_| durable::Error::Invalid("recovery input breaks uniqueness"))?;
            let mut closed = Vec::with_capacity(plan.operations.len());
            for decision in &plan.operations {
                let Some(record) = operations
                    .iter()
                    .find(|r| r.record_id.to_string() == *decision.record)
                else {
                    continue;
                };
                let close = match decision.to {
                    OperationClose::Interrupted => durable::Close::Interrupted,
                    OperationClose::Expired => durable::Close::Expired,
                    OperationClose::Unknown => durable::Close::Unknown,
                };
                // Interrupted rows from an earlier pass stay as they are.
                if record.state == durable::OperationState::Failed {
                    continue;
                }
                closed.push(tx.close_operation(
                    record.record_id,
                    record.state,
                    record.revision,
                    close,
                )?);
            }
            let mut closed_effects = 0;
            for decision in &plan.effects {
                if decision.to != recovery::EffectClose::Unknown
                    || decision.from == EffectPhase::Unknown
                {
                    continue;
                }
                let Some(effect) = effects.iter().find(|e| *e.id == *decision.effect) else {
                    continue;
                };
                tx.close_effect_unknown(&effect.id, &effect.owner_epoch)?;
                closed_effects += 1;
            }
            Ok(Recovered {
                closed,
                effects: closed_effects,
                rehold: plan.rehold,
                skipped,
            })
        })
        .await
        .map(|done| done.value)
}

#[cfg(test)]
#[path = "replace_recovery_tests.rs"]
mod tests;
