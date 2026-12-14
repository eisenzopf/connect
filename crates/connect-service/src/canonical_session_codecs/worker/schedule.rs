//! The installation cursor outlives individual waits. Only work outstanding
//! in the legacy journal needs the commit and lease clocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Schedule {
    Scan,
    Busy,
    Idle,
}

impl Schedule {
    pub(super) fn startup(pending: bool) -> Self {
        if pending {
            Self::Scan
        } else {
            Self::Idle
        }
    }

    /// A failed scan leaves Scan armed. A changed generation covers a
    /// missed wake, including when the last scan found an empty queue.
    pub(super) fn due(self, changed: bool, committed: bool, clock: bool) -> bool {
        changed || self == Self::Scan || (self == Self::Busy && (committed || clock))
    }

    pub(super) fn observed(busy: bool) -> Self {
        if busy {
            Self::Busy
        } else {
            Self::Idle
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unrelated_commits_do_not_restart_legacy_work_and_missed_hints_still_recover() {
        let start = Schedule::startup(true);
        assert!(!Schedule::startup(false).due(false, false, true));
        assert!(start.due(false, false, false));
        let idle = Schedule::observed(false);
        for _ in 0..1000 {
            assert!(!idle.due(false, true, false));
            assert!(!idle.due(false, false, true));
            assert!(!idle.due(false, true, true));
        }
        // No hint or further SQL commit is needed to discover the change.
        assert!(idle.due(true, false, false));
        let busy = Schedule::observed(true);
        assert!(busy.due(false, true, false));
        assert!(busy.due(false, false, true));
        assert!(busy.due(true, false, false));
        assert!(!busy.due(false, false, false));
        assert!(Schedule::Scan.due(false, false, false));
    }
}
