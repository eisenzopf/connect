//! A submitted consultation or return whose media switch is proved to have
//! changed nothing. Two facts record it: the attempt was not applied, then the
//! original ended. A reader that finds only the first one writes the second.
use super::*;
use crate::{
    runtime_membership::topology::attempts::{self, control as native_control},
    transitions::{admission, handoff_control, rows},
};
use rusqlite::TransactionBehavior;

/// The one attempt that can present the proof.
pub(crate) struct Proof<'a> {
    pub owner: &'a Weak<InstallationOwnership>,
    pub runtime: &'a str,
    pub record: &'a str,
    pub attempt: &'a str,
    pub effect: &'a str,
    pub digest: &'a str,
}

/// Why this original ended, for callers that asked for it.
pub(crate) fn problem(command: &str) -> serde_json::Value {
    let source = if command == "session.consult.return" {
        "native-consultation-return"
    } else {
        "native-consultation"
    };
    serde_json::json!({"code":format!("{source}-not-applied"),"source":source})
}

/// Why an original ended whose switch was prepared and never submitted.
fn stopped(command: &str) -> serde_json::Value {
    if command == "session.consult.return" {
        let source = "native-consultation-return";
        serde_json::json!({"code":format!("{source}-preflight-stopped"),"source":source})
    } else {
        crate::transitions::native_consultations::preflight_stopped()
    }
}

impl Store {
    /// Recording only. It never enters the media engine, and an `unknown` that
    /// was already written stays final.
    pub(crate) fn record_private_switch_not_applied(&self, proof: Proof<'_>) -> Result<()> {
        let Some(held) = self.mark_private_switch_unchanged(&proof)? else {
            return Ok(());
        };
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(err)?;
        let mut row = rows::by_record(&tx, proof.record)?;
        admission::require_row(self, &held, &row)?;
        // The provider's owner may still have to report the provider's end.
        // The original then waits for that report.
        match handoff_control::recover(&tx, self, &mut row, &held)? {
            Some(pending) => pending.commit(self, tx, || Ok(())),
            None if row.record.state.terminal() || native_control::ending(&tx, proof.record)? => {
                Ok(())
            }
            None => Err(Error::storage()),
        }
    }

    /// The begin gave no attempt back, so Core cannot have been entered. The
    /// journal, read under the writer, says whether that begin was saved. Its
    /// answer cannot change later: the lease was used up. Once an attempt was
    /// handed out this is refused, also when that attempt is gone.
    pub(crate) fn settle_private_switch_never_entered(&self, proof: Proof<'_>) -> Result<bool> {
        let held = self.private_recording_authority(&proof)?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(err)?;
        let row = rows::by_record(&tx, proof.record)?;
        admission::require_row(self, &held, &row)?;
        let attempt = control::exact(&tx, &proof)?;
        if row.record.state.terminal() || row.record.state == OperationState::Unknown {
            return Ok(false);
        }
        if attempt.handed_out.load(Ordering::Acquire)
            || attempts::reporter::present(&tx, proof.record)?
        {
            return Err(Error::forbidden());
        }
        if attempt.started {
            drop(tx);
            drop(c);
            drop(held);
            self.record_private_switch_not_applied(proof)?;
            return Ok(true);
        }
        if control::provider_ending(&tx, self, proof.record)? {
            return Ok(false);
        }
        let spent = control::physical(&tx, proof.record)?.is_some_and(|p| p.spent);
        native_control::settle(
            self,
            &tx,
            &row,
            (!spent).then(|| stopped(&row.record.command_type)),
            None,
        )?
        .commit(self, tx, || Ok(()))?;
        Ok(true)
    }

    /// `None` when the original already ended `unknown`.
    pub(crate) fn mark_private_switch_unchanged(
        &self,
        proof: &Proof<'_>,
    ) -> Result<Option<Arc<crate::AuthorityGuardSet>>> {
        let held = self.private_recording_authority(proof)?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(err)?;
        let row = rows::by_record(&tx, proof.record)?;
        admission::require_row(self, &held, &row)?;
        let attempt = control::exact(&tx, proof)?;
        if row.record.state == OperationState::Unknown {
            return Ok(None);
        }
        if attempt.submitted() {
            if attempt.applied.is_some() {
                return Err(Error::forbidden());
            }
            let pending = stage(self, &tx, proof.record, Change::NotApplied)?;
            if pending.is_none() {
                return Err(Error::storage());
            }
            commit(self, tx, pending)?;
        } else if !attempt.unchanged {
            return Err(Error::forbidden());
        }
        Ok(Some(held))
    }

    fn private_recording_authority(
        &self,
        proof: &Proof<'_>,
    ) -> Result<Arc<crate::AuthorityGuardSet>> {
        let owner = self.require_runtime_owner()?;
        if proof.runtime != self.runtime_epoch()
            || !owner.current()
            || !proof
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&p, &owner))
        {
            return Err(Error::forbidden());
        }
        // The old audience is heard again, so its readers are drained first.
        self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                admission::mutation_row_scopes(&rows::by_record(&c, proof.record)?)
            },
        )
    }
}
