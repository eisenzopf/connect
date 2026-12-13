//! Owner-held lease generations: what the Store's `.current()` lease
//! objects (`NativeReplacementStartRead`, `ReplacementPreparationSnapshot::admit`,
//! `SceneSnapshotLease`, `TargetLease`) become. Issued and revoked by the
//! owner; checked against live state. No Store is involved.
use std::collections::BTreeMap;

/// Which lease a generation protects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LeaseKind {
    /// Was `NativeReplacementStartRead::current()`.
    Start,
    /// Was `ReplacementPreparationSnapshot::admit`.
    Preparation,
    /// Was `SceneSnapshotLease`.
    SceneSnapshot,
    /// Was `TargetLease._read` (`NativeReplacementAllocationRead`).
    Target,
}

/// An owner-issued lease: valid while the owner's generation for
/// `(kind, original)` is still `generation`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Lease {
    pub kind: LeaseKind,
    /// The replace's original operation ID.
    pub original: String,
    pub generation: u64,
}

/// The owner's lease generations (owner state, never the Store).
#[derive(Debug, Default)]
pub struct LiveGenerations {
    current: BTreeMap<(LeaseKind, String), u64>,
}

impl LiveGenerations {
    /// Issue (or re-issue) a lease: the generation advances, so every
    /// earlier lease of the same kind for `original` stops being current.
    pub fn issue(&mut self, kind: LeaseKind, original: &str) -> Lease {
        let slot = self.current.entry((kind, original.to_owned())).or_insert(0);
        *slot += 1;
        Lease {
            kind,
            original: original.to_owned(),
            generation: *slot,
        }
    }

    /// Revoke every lease of `kind` for `original`.
    pub fn revoke(&mut self, kind: LeaseKind, original: &str) {
        if let Some(slot) = self.current.get_mut(&(kind, original.to_owned())) {
            *slot += 1;
        }
    }

    pub fn current(&self, lease: &Lease) -> bool {
        self.current
            .get(&(lease.kind, lease.original.clone()))
            .is_some_and(|g| *g == lease.generation)
    }

    /// The generations a snapshot carries.
    pub fn snapshot(&self) -> BTreeMap<(LeaseKind, String), u64> {
        self.current.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replace::ReplaceLive;

    #[test]
    fn a_lease_stops_being_current_when_the_owner_reissues_or_revokes_it() {
        let mut owner = LiveGenerations::default();
        let first = owner.issue(LeaseKind::SceneSnapshot, "op-1");
        let live = ReplaceLive {
            original: "op-1".into(),
            leases: owner.snapshot(),
            ..ReplaceLive::default()
        };
        assert!(live.current(&first));
        let second = owner.issue(LeaseKind::SceneSnapshot, "op-1");
        assert!(!owner.current(&first));
        assert!(owner.current(&second));
        owner.revoke(LeaseKind::SceneSnapshot, "op-1");
        assert!(!owner.current(&second));
        let later = ReplaceLive {
            original: "op-1".into(),
            leases: owner.snapshot(),
            ..ReplaceLive::default()
        };
        assert!(!later.current(&first));
        // Counter: another replace's lease never matches.
        let other = Lease {
            original: "op-2".into(),
            ..first
        };
        assert!(!live.current(&other));
    }
}
