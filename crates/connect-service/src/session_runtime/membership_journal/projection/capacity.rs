//! A proposal holds its units through commit even if the requester goes
//! away. Returning a staged value without publishing releases both units.
//! Existing journal obligations survive a smaller limit after a restart.
use super::*;
use std::sync::Mutex;

#[derive(Default)]
pub(super) struct Budget(Mutex<Usage>);

struct Usage {
    sessions: u64,
    receipts: u64,
    session_limit: u64,
    receipt_limit: u64,
    participant_limit: usize,
}

impl Default for Usage {
    fn default() -> Self {
        let limits = connect_protocol::Limits::default();
        Self {
            sessions: 0,
            receipts: 0,
            session_limit: limits.sessions,
            receipt_limit: limits.operation_receipts,
            participant_limit: limits.participants,
        }
    }
}

pub(super) struct Reservation {
    budget: Arc<Budget>,
    opening: bool,
    retained: bool,
}

impl Reservation {
    pub(super) fn retain(mut self) {
        self.retained = true;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.retained {
            let mut usage = self.budget.0.lock().unwrap_or_else(|e| e.into_inner());
            usage.receipts -= 1;
            usage.sessions -= u64::from(self.opening);
        }
    }
}

impl Views {
    pub(crate) fn set_limits(&self, limits: &connect_protocol::Limits) {
        let mut usage = self.budget.0.lock().unwrap_or_else(|e| e.into_inner());
        usage.session_limit = limits.sessions;
        usage.receipt_limit = limits.operation_receipts;
        usage.participant_limit = limits.participants;
    }
    pub(super) fn reserve(
        &self,
        opening: bool,
        participants: usize,
    ) -> Result<Option<Reservation>, Refusal> {
        if self.restoring {
            return Ok(None);
        }
        let mut usage = self.budget.0.lock().map_err(|_| Refusal::Unavailable)?;
        if participants > usage.participant_limit
            || usage.receipts >= usage.receipt_limit
            || (opening && usage.sessions >= usage.session_limit)
        {
            return Err(Refusal::Capacity);
        }
        usage.receipts += 1;
        usage.sessions += u64::from(opening);
        Ok(Some(Reservation {
            budget: self.budget.clone(),
            opening,
            retained: false,
        }))
    }

    pub(super) fn restored(&self, sessions: u64, receipts: u64) -> Result<(), Refusal> {
        let mut usage = self.budget.0.lock().map_err(|_| Refusal::Unavailable)?;
        let sessions = usage
            .sessions
            .checked_add(sessions)
            .ok_or(Refusal::Capacity)?;
        let receipts = usage
            .receipts
            .checked_add(receipts)
            .ok_or(Refusal::Capacity)?;
        usage.sessions = sessions;
        usage.receipts = receipts;
        Ok(())
    }
}
