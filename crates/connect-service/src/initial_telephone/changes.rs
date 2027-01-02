//! What the watcher of an established call waits for between two turns.
//!
//! Arm before a turn reads anything: a change made during the turn then ends
//! the wait that follows it. Every wake only invites a fresh read; none of
//! them is authority, readiness or evidence that the call ended.
use super::*;
use crate::{canonical_consultation::MovementWait, store_commits::CommitWaiter};
use rvoip_core::staged_streams::subscription_plan::SelectionChangeSignal;
use std::{future::Future, pin::Pin};

type Wake = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What one turn left open.
#[derive(Default)]
pub(super) struct Open {
    /// Something refused or was not ready: wait for the lock that refused it.
    pub busy: bool,
    /// A Store call on another thread failed and is still owed. This is the
    /// scope that exact attempt ran in.
    pub recording: Option<connect_store::ReleaseScope>,
    /// That recording lost its BEGIN to this Session journal turn.
    pub journal_turn: Option<connect_store::NativeRecoveryWait>,
    /// A receive route this turn needs has not been published yet.
    pub publication: Option<Wake>,
    /// Somebody beside this phone is being switched to another device.
    pub switch: Option<Wake>,
    /// Earliest known expiry (Unix seconds) of what the turn relied on.
    pub expires: Option<i64>,
}
impl Open {
    pub(super) fn until(&mut self, expires: i64) {
        self.expires = Some(self.expires.map_or(expires, |known| known.min(expires)));
    }
}

pub(super) struct CallChanges<'a> {
    runtime: &'a Runtime,
    refused: MovementWait<'a>,
    recorded: MovementWait<'a>,
    commits: CommitWaiter,
    selection: Option<(Arc<SelectionChangeSignal>, u64)>,
    ended: Wake,
}
impl<'a> CallChanges<'a> {
    /// `ended` resolves when the call's own dialog is over, however it ended.
    pub(super) fn new(
        runtime: &'a Runtime,
        session: &SessionId,
        ended: impl Future<Output = ()> + Send + 'static,
    ) -> Self {
        let store = &runtime.media.store;
        Self {
            runtime,
            refused: MovementWait::new(store),
            recorded: MovementWait::new(store),
            commits: runtime.media.commits(),
            selection: runtime
                .core
                .staged_media_selection_clock(session)
                .ok()
                .map(|clock| (clock, 0)),
            ended: Box::pin(ended),
        }
    }
    pub(super) fn arm(&mut self) -> Result<()> {
        self.refused.arm()?;
        self.recorded.arm()?;
        if !self.commits.registered() {
            // The Store's list of listeners was full. Ask again each turn.
            self.commits = self.runtime.media.commits();
        }
        self.commits.arm();
        if let Some((clock, seen)) = self.selection.as_mut() {
            *seen = clock.generation();
        }
        Ok(())
    }
    /// Run the turn so that the exact locks refusing it are remembered.
    pub(super) async fn turn<F: Future>(&mut self, call: F) -> F::Output {
        self.refused.turn(call).await
    }
    pub(super) async fn changed(&mut self, open: Open) {
        let Open {
            busy,
            recording,
            mut journal_turn,
            publication,
            switch,
            expires,
        } = open;
        let owed = recording.is_some();
        if let Some(scope) = recording {
            self.recorded.refused_in(scope);
        }
        let now = tokio::time::Instant::now();
        // An expiry already reached was seen by the turn itself.
        let expires = expires.map(deadline).filter(|at| *at > now);
        let selected = self.selection.clone();
        tokio::select! { biased;
            _ = &mut self.ended => {}
            _ = self.commits.committed() => {}
            _ = selection(selected) => {}
            _ = async { publication.expect("guarded").await }, if publication.is_some() => {}
            _ = async { switch.expect("guarded").await }, if switch.is_some() => {}
            _ = async { journal_turn.as_mut().expect("guarded").released().await },
                if journal_turn.as_ref().is_some_and(|turn| turn.blocked()) => {}
            _ = self.recorded.changed(true), if owed => {}
            _ = self.refused.changed(true), if busy => {}
            _ = tokio::time::sleep_until(expires.unwrap_or(now)), if expires.is_some() => {}
        }
    }
}

async fn selection(seen: Option<(Arc<SelectionChangeSignal>, u64)>) {
    match seen {
        Some((clock, seen)) => crate::store_commits::selection_changed(&clock, seen).await,
        None => std::future::pending().await,
    }
}

fn deadline(expires: i64) -> tokio::time::Instant {
    let remaining = expires
        .saturating_mul(1000)
        .saturating_sub(chrono::Utc::now().timestamp_millis());
    tokio::time::Instant::now() + Duration::from_millis(remaining.max(0) as u64)
}

#[cfg(test)]
mod tests;
