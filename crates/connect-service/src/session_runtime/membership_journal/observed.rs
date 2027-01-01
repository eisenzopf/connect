//! Where the start-up scan saw the lifecycle and device facts of each
//! Session. They are keyed by other subjects, so finding them again for one
//! Session means reading its whole Conversation. Replay reads the listed
//! facts from the journal and verifies each one. Facts after the scan are
//! looked up as before.
use super::*;
use connect_durable::session_journal::{Entry, SUBJECT_MOVEMENT};

type Key = (i64, i64, i64);

#[derive(Clone, Debug, Default)]
pub(super) struct Observed {
    through: i64,
    rows: HashMap<Key, Vec<i64>>,
}

/// A later fact of another subject moves only the end of the scan.
impl PartialEq for Observed {
    fn eq(&self, other: &Self) -> bool {
        self.rows == other.rows
    }
}
impl Eq for Observed {}

impl Observed {
    /// The same facts as `Reads::session_observations`.
    pub(super) fn note(&mut self, entry: &Entry) {
        let f = &entry.fact;
        let observed = match f.subject_kind {
            delivery::SUBJECT_LIFECYCLE => true,
            SUBJECT_MOVEMENT => matches!(
                f.phase,
                Phase::Settlement { terminal: true, .. } | Phase::Unknown { .. }
            ),
            _ => false,
        };
        if let (true, Some(conversation), Some(session)) = (observed, f.conversation_k, f.session_k)
        {
            self.rows
                .entry((f.tenant_k, conversation, session))
                .or_default()
                .push(entry.seq);
        }
    }

    pub(super) fn scanned(&mut self, through: i64) {
        self.through = through;
    }

    pub(super) fn replay(&self, key: Key) -> delivery::Replay {
        delivery::Replay::listed(
            self.rows.get(&key).cloned().unwrap_or_default(),
            self.through,
        )
    }

    #[cfg(test)]
    pub(super) fn rows(&self, key: Key) -> Vec<i64> {
        self.rows.get(&key).cloned().unwrap_or_default()
    }
}
