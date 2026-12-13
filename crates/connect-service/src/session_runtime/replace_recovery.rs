//! Start-up recovery of runtime-owned replaces (boundary entry 1).
//!
//! Before the service admits any new work, it reads what earlier processes
//! (other owner epochs) left unfinished in `connect-durable`, hands it to the
//! runtime's pure [`recovery::recover`], applies the close-outs as conditional
//! writes in one transaction, and holds again the capacity that every
//! operation ending Unknown still owes (an Interrupted close-out is a
//! finished failure and holds nothing). Nothing is resent: a telephone
//! replace whose dial began is closed Unknown and its call is handed back
//! as a [`Teardown`] by the Call-ID the dial's begin recorded (CANCEL while
//! ringing, BYE once established), never redialed.
//! This is the only place durable records inform the replace path.
use connect_durable as durable;
use connect_session_runtime::recovery::{
    self, EffectPhase, OperationClose, OperationPhase, Reach, RecoveryInput, RecoveryPlan, Rehold,
    Reservation, Reserved,
};
use connect_session_runtime::OriginalId;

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
    /// Dialed calls of unfinished telephone replaces, to tear down by their
    /// recorded Call-ID. Never redialed.
    pub(crate) teardown: Vec<Teardown>,
}

/// One begun telephone dial an earlier process left without a settled
/// outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Teardown {
    /// The replace's operation ID.
    pub(crate) operation: String,
    /// The SIP Call-ID the dial's begin recorded before the INVITE.
    pub(crate) call_id: String,
}

/// Every unsettled dial (Submitting, or Unknown from an earlier pass whose
/// teardown may not have run): the teardown is idempotent, a redial is never
/// planned.
fn teardowns(
    operations: &[durable::OperationRecord],
    effects: &[durable::EffectRecord],
) -> Vec<Teardown> {
    effects
        .iter()
        .filter(|e| e.provider == durable::Provider::SipReplace)
        .filter_map(|e| {
            let call_id = e.provider_ref.clone()?;
            let operation = operations.iter().find(|o| o.op == e.op)?;
            let operation = String::from_utf8(operation.operation_id.clone()).ok()?;
            Some(Teardown { operation, call_id })
        })
        .collect()
}

/// The terminal reserve the accept recorded, if it is a native command that
/// took one, under the capacity scope of the row's own tenant key (no
/// lookup: the replace path scopes capacity by `tenant_k`).
fn reservation(record: &durable::OperationRecord) -> Option<Reservation> {
    if record.command != durable::Command::ConnectionReplace {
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

/// Plan and apply recovery in one durable transaction. `now_ms` is wall time
/// in Unix milliseconds, the unit of `expires_at`.
pub(crate) async fn recover_unfinished(
    durable: &durable::Durable,
    now_ms: u64,
) -> Result<Recovered, durable::Error> {
    let current = durable.owner_epoch().to_string();
    let ids = durable.ids().clone();
    durable
        .write(move |tx| {
            let (operations, effects) = {
                let reads = tx.reads();
                (reads.unfinished_operations()?, reads.unfinished_effects()?)
            };
            let mut skipped = 0;
            let mut inputs = Vec::with_capacity(operations.len());
            for record in &operations {
                let original = std::str::from_utf8(&record.operation_id)
                    .ok()
                    .and_then(|id| OriginalId::new(id).ok());
                let (Some(phase), Some(original)) = (phase(record), original) else {
                    skipped += 1;
                    continue;
                };
                inputs.push(recovery::OperationRecord {
                    record: record.op.get().to_string().into(),
                    original,
                    revision: record.revision,
                    phase,
                    epoch: record.owner_epoch.to_string().into(),
                    expires_at: record.expires_at.and_then(|at| u64::try_from(at).ok()),
                    reservation: reservation(record),
                });
            }
            let effect_inputs: Vec<recovery::EffectRecord> = effects
                .iter()
                .map(|effect| recovery::EffectRecord {
                    effect: effect.effect.get().to_string().into(),
                    attempt: effect.effect.get().to_string().into(),
                    record: effect.op.get().to_string().into(),
                    // Every recorded attempt leaves the process (results only).
                    reach: Reach::External,
                    phase: effect_phase(effect.state),
                    epoch: effect.owner_epoch.to_string().into(),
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
                    .find(|r| r.op.get().to_string() == *decision.record)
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
                let done = tx.close_operation(record.op, record.state, record.revision, close)?;
                // M3: a close-out journals too, owed in the same transaction
                // and paid by `pay_owed` before admission.
                if let Some(journal) = done.journal {
                    let (recipient, conversation) = {
                        let reads = tx.reads();
                        (
                            reads.principal_id(done.owner)?,
                            reads.journal_conversation(journal)?,
                        )
                    };
                    if let (Some(recipient), Some(conversation)) = (recipient, conversation) {
                        let entry = super::durable_binding::closeout_entry(
                            &done,
                            &ids.encode(done.op),
                            &recipient,
                            &conversation,
                        );
                        tx.owe_journal(
                            done.op,
                            &super::durable_binding::encode_owed(std::slice::from_ref(&entry))?,
                        )?;
                    }
                }
                closed.push(done);
            }
            let mut closed_effects = 0;
            for decision in &plan.effects {
                if decision.to != recovery::EffectClose::Unknown
                    || decision.from == EffectPhase::Unknown
                {
                    continue;
                }
                let Some(effect) = effects
                    .iter()
                    .find(|e| e.effect.get().to_string() == *decision.effect)
                else {
                    continue;
                };
                tx.close_effect_unknown(effect.effect, effect.owner_epoch)?;
                closed_effects += 1;
            }
            Ok(Recovered {
                closed,
                effects: closed_effects,
                rehold: plan.rehold,
                skipped,
                teardown: teardowns(&operations, &effects),
            })
        })
        .await
        .map(|done| done.value)
}

#[cfg(test)]
#[path = "replace_recovery_tests.rs"]
mod tests;
