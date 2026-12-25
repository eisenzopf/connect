//! One final admission at a time for the phones of one Session.
//!
//! A final admission names the Core participant revision it read, and Core
//! refuses it when another admission moved that revision first. The answered
//! call cannot be offered again: a refused final admission ends it. Two phones
//! rung by one invitation that answer together would so hang one of them up.
//! Each phone therefore reads its revision and commits inside its Session's
//! turn. The turn orders admissions only; it holds no media and no storage,
//! and an admitted phone never takes it again.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{Mutex as Turn, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Turns(Mutex<BTreeMap<String, Weak<Turn<()>>>>);

impl Turns {
    fn of(&self, session: &str) -> Arc<Turn<()>> {
        let mut turns = self.0.lock().unwrap_or_else(|p| p.into_inner());
        turns.retain(|_, turn| turn.strong_count() != 0);
        if let Some(turn) = turns.get(session).and_then(Weak::upgrade) {
            return turn;
        }
        let turn = Arc::new(Turn::new(()));
        turns.insert(session.to_owned(), Arc::downgrade(&turn));
        turn
    }
    /// Wait for this Session's turn. `None` when the call stopped or its
    /// deadline arrived first.
    pub(super) async fn take(
        &self,
        session: &str,
        stops: [&CancellationToken; 2],
        deadline: tokio::time::Instant,
    ) -> Option<OwnedMutexGuard<()>> {
        let turn = self.of(session);
        tokio::select! { biased;
            _ = stops[0].cancelled() => None,
            _ = stops[1].cancelled() => None,
            _ = tokio::time::sleep_until(deadline) => None,
            held = turn.lock_owned() => Some(held),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn soon() -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_secs(5)
    }

    #[tokio::test]
    async fn the_second_phone_of_a_session_waits_for_the_first() {
        let turns = Arc::new(Turns::default());
        let stop = CancellationToken::new();
        let first = turns.take("call", [&stop, &stop], soon()).await.unwrap();
        let waiting = {
            let (turns, stop) = (turns.clone(), stop.clone());
            tokio::spawn(async move { turns.take("call", [&stop, &stop], soon()).await.is_some() })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished());
        // Another Session is not held up.
        assert!(turns.take("other", [&stop, &stop], soon()).await.is_some());
        drop(first);
        assert!(waiting.await.unwrap());
    }

    #[tokio::test]
    async fn a_stopped_or_late_phone_does_not_get_the_turn() {
        let turns = Turns::default();
        let (stop, cancelled) = (CancellationToken::new(), CancellationToken::new());
        let _first = turns.take("call", [&stop, &stop], soon()).await.unwrap();
        let late = tokio::time::Instant::now() + Duration::from_millis(20);
        assert!(turns.take("call", [&stop, &stop], late).await.is_none());
        cancelled.cancel();
        assert!(turns
            .take("call", [&stop, &cancelled], soon())
            .await
            .is_none());
    }

    #[tokio::test]
    async fn a_finished_session_leaves_nothing_behind() {
        let turns = Turns::default();
        let stop = CancellationToken::new();
        drop(turns.take("call", [&stop, &stop], soon()).await);
        drop(turns.take("other", [&stop, &stop], soon()).await);
        assert_eq!(turns.0.lock().unwrap().len(), 1);
    }
}
