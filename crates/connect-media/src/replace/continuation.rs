//! The continuation read (C1 ruling: owned by this crate). It replaces
//! `continuation_read`, `continuation_read_once`,
//! `continuation_read_for_commit_preparation` and
//! `continuation_read_with_custody` (canonical_replacement/preparation.rs):
//! the three scene reads come from the snapshot.
use crate::replace::live::{LiveRefusal, ReplaceLive, Scene};
use std::sync::Arc;

/// Which custody a continuation read takes (was the `mutation` and
/// `commit_entry` flags of `continuation_read_with_custody`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Custody {
    Readers,
    Write,
    Commit,
}

impl Custody {
    /// The rule of `continuation_read_once`: Activate (unless a muted
    /// endpoint preparation) and Commit mutate; Commit takes commit custody;
    /// FreezeVideo and the rest read only.
    pub fn of(mutation: bool, commit: bool) -> Self {
        match (mutation, commit) {
            (true, true) => Custody::Commit,
            (true, false) => Custody::Write,
            (false, _) => Custody::Readers,
        }
    }
}

/// What a continuation step proceeds on.
#[derive(Clone)]
pub struct Continuation {
    pub scene: Arc<Scene>,
    pub custody: Custody,
    /// Source expiry, Unix seconds (the continuation deadline).
    pub expires_at: i64,
    /// Owner revision the step was planned at; the owner refuses its
    /// effects once the revision moved.
    pub revision: u64,
}

/// The continuation read, from the snapshot (C1 ruling: owned here).
pub fn continuation(live: &ReplaceLive, custody: Custody) -> Result<Continuation, LiveRefusal> {
    let (read, field) = match custody {
        Custody::Readers => (&live.scene.plain, "scene.plain"),
        Custody::Write => (&live.scene.write, "scene.write"),
        Custody::Commit => (&live.scene.commit, "scene.commit"),
    };
    let scene = ReplaceLive::need(read, field)?.clone();
    Ok(Continuation {
        expires_at: scene.expires_at,
        scene,
        custody,
        revision: live.revision,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_continuation_needs_the_scene_read_of_its_custody() {
        let live = ReplaceLive::default();
        assert_eq!(
            continuation(&live, Custody::Commit).err(),
            Some(LiveRefusal::Missing("scene.commit"))
        );
        assert_eq!(Custody::of(true, true), Custody::Commit);
        assert_eq!(Custody::of(true, false), Custody::Write);
        assert_eq!(Custody::of(false, true), Custody::Readers);
    }
}
