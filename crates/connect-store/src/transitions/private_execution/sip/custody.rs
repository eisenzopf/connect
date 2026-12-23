//! Ends what this installation holds for a telephone call lost in a restart.
//! The outcome never changes here. The rule is in connect-call-settlement;
//! this file binds it to the signed chain of the original call.
use super::*;
use connect_call_settlement::{self as settlement, Attestation, Call as Facts, Custody, Refused};
use connect_protocol::transitions::{CallCustody, CustodyRelease, ReconcileOutcome};

pub(crate) const COMMAND: &str = "operation.reconcile";
const DISPOSITION: &str = "custody_released";

/// One person's or service's decision, as it is signed.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Release {
    pub decision: native_control::Decision,
    /// The credential that attested the text in the decision's intent.
    credential: String,
    /// Names the attestation. The server makes it, never the caller.
    evidence: String,
    /// The runtime that took the decision. It is never the call's own.
    runtime: String,
}

/// What the decision's stored intent asks. The digest covers all of it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    action: String,
    target_operation_id: String,
    outcome: ReconcileOutcome,
    release: CustodyRelease,
}

fn seconds(at: i64) -> Option<u64> {
    u64::try_from(at).ok()
}

impl Child {
    /// This installation holds nothing more for the call.
    pub(super) fn gone(&self) -> bool {
        self.retired.is_some() || self.released.is_some()
    }

    /// None while the outcome is still open. A sent call that failed or was
    /// cancelled is always retired in the same step.
    pub(super) fn facts(&self) -> Option<Facts<'_>> {
        Some(Facts {
            runtime: &self.runtime,
            revision: u64::try_from(self.revision).ok()?,
            outcome: match self.state {
                OperationState::Unknown => settlement::Outcome::Unknown,
                OperationState::Completed => settlement::Outcome::Completed,
                _ => return None,
            },
            sent_at: self.signalled.and_then(seconds),
            ring_limit: self.start.ring_limit.map(u64::from),
            retired: self.retired.is_some(),
            released: self.released.is_some(),
        })
    }

    fn decide(
        &self,
        release: &Release,
        at: i64,
        original_may_run: bool,
    ) -> std::result::Result<(), Refused> {
        let facts = self.facts().ok_or(Refused::NotLost)?;
        let intent: Intent =
            serde_json::from_str(&release.decision.intent).map_err(|_| Refused::NotLost)?;
        let evidence = Attestation::new(&release.credential, &intent.release.attestation)
            .map_err(|_| Refused::NotLost)?;
        if intent.action != "reconcile"
            || intent.outcome != ReconcileOutcome::Unresolved
            || intent.target_operation_id != self.start.operation
            || release.decision.command != COMMAND
            || release.evidence.is_empty()
            || release.decision.result != self.receipt(&release.evidence)
        {
            return Err(Refused::NotLost);
        }
        settlement::release(
            &facts,
            &release.runtime,
            seconds(at).ok_or(Refused::NotLost)?,
            settlement::Request {
                // The writer checked current rights in this transaction. The
                // seal shows on replay that it did.
                authorized: true,
                expected_revision: intent.release.expected_revision,
                without_ring_limit: intent.release.without_ring_limit,
                original_may_run,
                evidence,
            },
        )
        .map(|_| ())
    }

    fn receipt(&self, evidence: &str) -> Value {
        json!({"target_operation_id":self.start.operation,"state_at_decision":self.state,
            "disposition":DISPOSITION,"evidence_id":evidence})
    }

    /// Apply a decision already known to have a fresh ID and a true digest.
    pub(super) fn release(&mut self, release: &Release, at: i64) -> Result<()> {
        // A decision stands in later copies too. Whether this was a copy that
        // could not decide was checked before it was signed.
        self.decide(release, at, false).map_err(err)?;
        self.released = Some(at);
        Ok(())
    }

    /// The chart's answer after a start must be what this fold holds.
    pub(super) fn check_restart(&self, runtime: &str) -> Result<()> {
        let Some(facts) = self.facts() else {
            return Ok(());
        };
        let custody = settlement::restart(&facts, runtime).map_err(err)?;
        let held = match custody {
            Some(Custody::Held) => !self.gone(),
            Some(Custody::Released) => self.released.is_some(),
            None => true,
        };
        if held {
            Ok(())
        } else {
            Err(Error::storage())
        }
    }
}

/// What a reader of the call may know about it. None unless it was lost.
pub(in crate::transitions) fn state(c: &Connection, id: &str) -> Result<Option<CallCustody>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(child) = read(c, |d| d.children.get(d.records.get(id)?).cloned())? else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    let Some(facts) = child.facts() else {
        return Ok(None);
    };
    let custody = settlement::restart(&facts, owner.runtime_epoch()).map_err(err)?;
    Ok(custody.map(|custody| match custody {
        Custody::Held => CallCustody::Held,
        Custody::Released => CallCustody::Released,
    }))
}

/// Build the decision for one lost call and say precisely why it is refused.
/// The caller has checked current rights to this exact call.
pub(in crate::transitions) fn prepare(
    c: &Connection,
    store: &Store,
    id: &str,
    credential: &str,
    mut decision: native_control::Decision,
) -> Result<Release> {
    let child =
        read(c, |d| d.children.get(d.records.get(id)?).cloned())?.ok_or_else(Error::forbidden)?;
    let evidence = format!("obs_{}", uuid::Uuid::new_v4());
    decision.result = child.receipt(&evidence);
    let release = Release {
        decision,
        credential: credential.into(),
        evidence,
        runtime: store.runtime_epoch().into(),
    };
    child
        .decide(&release, crate::now(), !store.takes_incoming_calls())
        .map_err(refusal)?;
    Ok(release)
}

/// One answer per refusal, also for a move whose journal is elsewhere.
pub fn refusal(refused: Refused) -> Error {
    match refused {
        Refused::Forbidden => Error::forbidden(),
        Refused::NotLost => Error::new(
            "reconciliation-required",
            "Only a call lost in a server restart can be released this way",
        ),
        Refused::OriginalMayRun => Error::new(
            "reconciliation-required",
            "This is a restored copy, and the original may still have the call; stop the original and take over first",
        ),
        Refused::AlreadyReleased => Error::new("conflict", "This call was already released"),
        Refused::StaleRevision => Error::new(
            "conflict",
            "The call changed; read it again before releasing it",
        ),
        Refused::RingLimitMismatch => Error::new(
            "invalid-request",
            "Say whether this call was dialled without a ring limit",
        ),
        Refused::TooEarly { until } => Error::new(
            "reconciliation-required",
            &format!("The phone may still ring; this can succeed from {until} (Unix seconds)"),
        ),
    }
}
