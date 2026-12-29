//! A proposal holds its units through commit even if the requester goes
//! away. Returning a staged value without publishing releases both units.
//! Existing journal obligations survive a smaller limit after a restart.
use super::*;
use connect_durable::{SessionCharge, SessionPromise};
use std::sync::Mutex;

/// Tells the installation's one capacity ledger about a committed batch
/// that its own transaction did not charge.
type Ledger = Box<dyn Fn(&SessionCharge) + Send + Sync>;

#[derive(Default)]
pub(super) struct Budget(Mutex<Usage>, std::sync::OnceLock<Ledger>);

impl Budget {
    pub(super) fn adjust(&self, charge: &SessionCharge) {
        if let Some(ledger) = self.1.get() {
            ledger(charge)
        }
    }
}

impl Views {
    /// A change that no command made (the call ended because its
    /// connections went away, an agent left in a handoff, a member was
    /// removed or revoked) gives back what the call no longer needs.
    pub(super) fn settle(&self, before: SessionPromise, after: SessionPromise) {
        if !self.restoring && before != after {
            self.budget.adjust(&SessionCharge {
                admission: false,
                rows: 0,
                receipts: 0,
                before,
                after,
            });
        }
    }
}

impl Live {
    /// What this Session may still write without asking: an answer and a
    /// departure for everyone invited, a departure for everyone present, and
    /// its end. Each is one receipt and at most `width` deliveries.
    pub(super) fn promised_facts(ended: bool, states: impl Iterator<Item = &'static str>) -> u64 {
        if ended {
            return 0;
        }
        states.fold(1, |facts: u64, state| {
            facts.saturating_add(match state {
                "invited" => 2,
                "present" => 1,
                _ => 0,
            })
        })
    }

    pub(super) fn promised(&self) -> SessionPromise {
        let facts = Self::promised_facts(
            terminal(&self.session.state),
            self.participants.values().map(|p| p.state),
        );
        SessionPromise {
            rows: facts.saturating_mul(self.width),
            receipts: facts,
        }
    }
}

impl Proposal {
    /// The Session fact's own audience, when it is wider than the people
    /// this command names.
    pub(crate) fn widen(&mut self, deliveries: usize) {
        self.width = self.width.max(deliveries as u64);
    }

    fn charge(&self) -> SessionCharge {
        SessionCharge {
            admission: false,
            rows: 0,
            receipts: 1,
            before: self.promised_before,
            after: SessionPromise {
                rows: self.promised_facts.saturating_mul(self.width),
                receipts: self.promised_facts,
            },
        }
    }

    /// A command that adds to a call asks for its room inside its own write:
    /// an invitation for itself, its answers and its end, a role change, an
    /// upgrade or a renegotiation for the fact it saves. An answer, a
    /// departure and an end were promised their room and only tell the ledger
    /// after their commit, so nobody is left in a call that cannot end.
    pub(crate) fn admission(&mut self) -> Option<SessionCharge> {
        if matches!(
            self.request.action,
            Action::Accept { .. }
                | Action::Reject { .. }
                | Action::Cancel { .. }
                | Action::Leave { .. }
                | Action::End { .. }
        ) {
            return None;
        }
        self.charged = true;
        Some(SessionCharge {
            admission: true,
            ..self.charge()
        })
    }

    pub(super) fn settled(&self) -> Option<SessionCharge> {
        (!self.charged).then(|| self.charge())
    }
}

struct Usage {
    sessions: u64,
    /// Openings that hold a place and are not saved yet.
    openings: u64,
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
            openings: 0,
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
    /// The command is saved: an opening's place now belongs to its Session.
    pub(super) fn retain(mut self) {
        self.retained = true;
        if self.opening {
            let mut usage = self.budget.0.lock().unwrap_or_else(|e| e.into_inner());
            usage.openings = usage.openings.saturating_sub(1);
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.retained {
            let mut usage = self.budget.0.lock().unwrap_or_else(|e| e.into_inner());
            usage.receipts -= 1;
            usage.sessions -= u64::from(self.opening);
            usage.openings -= u64::from(self.opening);
        }
    }
}

impl Views {
    /// Once, when the installation's membership owner is installed.
    pub(crate) fn set_ledger(&self, ledger: impl Fn(&SessionCharge) + Send + Sync + 'static) {
        let _ = self.budget.1.set(Box::new(ledger));
    }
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
        usage.openings += u64::from(opening);
        Ok(Some(Reservation {
            budget: self.budget.clone(),
            opening,
            retained: false,
        }))
    }

    /// A Session that was open has ended, and its end is saved: its place
    /// under the Session limit is free for the next opening.
    pub(super) fn ended(&self) {
        if self.restoring {
            return;
        }
        let mut usage = self.budget.0.lock().unwrap_or_else(|e| e.into_inner());
        usage.sessions = usage.sessions.saturating_sub(1);
    }

    /// The count of Sessions equals the open Sessions of the projection and
    /// the openings not saved yet, after every change of either, in tests.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn recount(&self, state: &State) {
        if self.restoring {
            return;
        }
        let usage = self.budget.0.lock().unwrap_or_else(|e| e.into_inner());
        let open = state
            .sessions
            .values()
            .filter(|live| !terminal(&live.session.state))
            .count() as u64;
        assert_eq!(
            usage.sessions,
            open + usage.openings,
            "Sessions counted against the limit"
        );
    }

    /// Sessions that a recovery found open, less those it found ended that
    /// this process had counted as open, and the receipts it found.
    pub(super) fn restored(&self, opened: u64, ended: u64, receipts: u64) -> Result<(), Refusal> {
        let mut usage = self.budget.0.lock().map_err(|_| Refusal::Unavailable)?;
        let sessions = usage
            .sessions
            .checked_add(opened)
            .ok_or(Refusal::Capacity)?
            .saturating_sub(ended);
        let receipts = usage
            .receipts
            .checked_add(receipts)
            .ok_or(Refusal::Capacity)?;
        usage.sessions = sessions;
        usage.receipts = receipts;
        Ok(())
    }
}
