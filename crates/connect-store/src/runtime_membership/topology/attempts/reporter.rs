//! Who can still report the outcome of a started movement. The submission
//! and the receipt made from it share one reporter. While it exists the exact
//! confirmation can arrive, so no deadline may write `unknown`. A restart, a
//! lost task or a dropped receipt leaves none.
use super::*;
use std::sync::Mutex;

#[derive(Default)]
pub(super) struct Reporters(Mutex<HashMap<String, Weak<Reporter>>>);

pub(crate) struct Reporter {
    owner: Weak<InstallationOwnership>,
    record: String,
}

impl Drop for Reporter {
    fn drop(&mut self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let Ok(ledger) = ledger(&owner) else { return };
        let mut held = ledger
            .reporters
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // A refused first submission may already have been followed by another.
        if held
            .get(&self.record)
            .is_some_and(|current| std::ptr::eq(current.as_ptr(), self))
        {
            held.remove(&self.record);
        }
    }
}

/// Taken before the submission commits, so no reader can find a started
/// movement without its reporter.
pub(crate) fn take(owner: &Arc<InstallationOwnership>, record: &str) -> Result<Arc<Reporter>> {
    let reporter = Arc::new(Reporter {
        owner: Arc::downgrade(owner),
        record: record.into(),
    });
    // Before activation the original has no journal to settle.
    if let Ok(ledger) = ledger(owner) {
        ledger
            .reporters
            .0
            .lock()
            .map_err(err)?
            .insert(record.into(), Arc::downgrade(&reporter));
    }
    Ok(reporter)
}

/// The exact confirmation of a started switch can still arrive. Every rule
/// that lets a deadline settle a movement asks this first, so a status read
/// and the recovery agree.
pub(crate) fn awaited(c: &Connection, record: &str) -> Result<bool> {
    // A provider reports its own end. This reporter answers for the switch.
    let switch = !crate::transitions::private_execution::physical(c, record)?
        .is_some_and(|physical| physical.provider_only);
    Ok(switch && control::reporting(c, record)? && present(c, record)?)
}

pub(crate) fn present(c: &Connection, record: &str) -> Result<bool> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(false);
    };
    crate::authority_facts::used_process_state();
    let held = ledger(&owner)?.reporters.0.lock().map_err(err)?;
    Ok(held
        .get(record)
        .is_some_and(|reporter| reporter.strong_count() > 0))
}

/// Forget who can report, while the test still holds the receipt.
#[cfg(test)]
pub(crate) fn lose_for_test(c: &Connection, record: &str) {
    let owner = crate::authority_facts::active_owner(c).unwrap();
    let held = &ledger(&owner).unwrap().reporters.0;
    assert!(held.lock().unwrap().remove(record).is_some());
}
