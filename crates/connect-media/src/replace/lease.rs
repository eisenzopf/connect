//! Owner-held lease generations: what the Store's `.current()` lease
//! objects (`NativeReplacementStartRead`, `ReplacementPreparationSnapshot::admit`,
//! `SceneSnapshotLease`, `TargetLease`) become. Issued and revoked by the
//! owner; checked against live state. No Store is involved.
use std::collections::{BTreeMap, HashMap};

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
    current: HashMap<(LeaseKind, String), u64>,
    issued: u64,
}

impl LiveGenerations {
    /// Issue (or re-issue) a lease: the generation advances, so every
    /// earlier lease of the same kind for `original` stops being current.
    pub fn issue(&mut self, kind: LeaseKind, original: &str) -> Lease {
        // Unique across removals, including a later re-admission of this ID.
        self.issued = self
            .issued
            .checked_add(1)
            .expect("lease generation exhausted");
        self.current
            .insert((kind, original.to_owned()), self.issued);
        Lease {
            kind,
            original: original.to_owned(),
            generation: self.issued,
        }
    }

    /// Revoke every lease of `kind` for `original`.
    pub fn revoke(&mut self, kind: LeaseKind, original: &str) {
        self.current.remove(&(kind, original.to_owned()));
    }

    pub fn current(&self, lease: &Lease) -> bool {
        self.current
            .get(&(lease.kind, lease.original.clone()))
            .is_some_and(|g| *g == lease.generation)
    }

    /// Copy the four possible leases for one original in bounded work.
    pub fn for_original(&self, original: &str) -> BTreeMap<(LeaseKind, String), u64> {
        use LeaseKind::*;
        [Start, Preparation, SceneSnapshot, Target]
            .into_iter()
            .filter_map(|kind| {
                let key = (kind, original.to_owned());
                let generation = *self.current.get(&key)?;
                Some((key, generation))
            })
            .collect()
    }

    /// The generations a snapshot carries.
    pub fn snapshot(&self) -> BTreeMap<(LeaseKind, String), u64> {
        self.current.iter().map(|(k, v)| (k.clone(), *v)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replace::ReplaceLive;

    #[test]
    fn snapshots_exclude_unrelated_originals_and_reuse_cannot_revive_a_lease() {
        let mut generations = LiveGenerations::default();
        let first = generations.issue(LeaseKind::Target, "focus");
        for i in 0..10_000 {
            generations.issue(LeaseKind::Start, &format!("op-{i}"));
        }
        assert_eq!(generations.for_original("focus").len(), 1);
        generations.revoke(LeaseKind::Target, "focus");
        assert!(generations.for_original("focus").is_empty());
        let next = generations.issue(LeaseKind::Target, "focus");
        assert!(!generations.current(&first));
        assert!(generations.current(&next));
    }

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
