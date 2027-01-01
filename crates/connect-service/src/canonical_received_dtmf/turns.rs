//! The keys of one phone are delivered one after the other. Core serves one
//! tone per recipient at a time and refuses a second one, and keys that waited
//! for the same lock are all ready at once.
use crate::canonical_native_dtmf::wait;
use std::sync::Arc;
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};

/// Kept beside the one subscription whose tones it orders.
#[derive(Default)]
pub(crate) struct Turns(Option<CancellationToken>);
impl Turns {
    pub(super) fn next(&mut self) -> Turn {
        let over = CancellationToken::new();
        Turn {
            previous: self.0.replace(over.clone()),
            over: Arc::new(over.drop_guard()),
        }
    }
}
pub(super) struct Turn {
    previous: Option<CancellationToken>,
    over: Arc<DropGuard>,
}
impl Turn {
    /// False when the earlier tone is still being delivered at the deadline.
    pub(super) async fn begins(&self, stop: &CancellationToken, deadline: Instant) -> bool {
        match &self.previous {
            Some(previous) => wait::before_deadline(previous.cancelled(), stop, deadline).await,
            None => true,
        }
    }
    /// The next tone may go once every holder of this is gone, however it ended.
    pub(super) fn over(self) -> Arc<DropGuard> {
        self.over
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn a_tone_waits_until_every_delivery_of_the_one_before_it_has_ended() {
        let stop = CancellationToken::new();
        let soon = || Instant::now() + Duration::from_secs(1);
        let mut turns = Turns::default();
        let (first, second, third) = (turns.next(), turns.next(), turns.next());
        assert!(first.begins(&stop, soon()).await);
        let deliveries = [first.over(), second.over.clone()];
        let [one, _two] = deliveries;
        let other = one.clone();
        drop(one);
        assert!(!second.begins(&stop, soon()).await);
        drop(other);
        assert!(second.begins(&stop, soon()).await);
        assert!(!third.begins(&stop, soon()).await);
        // A phone's first tone waits for nobody else's.
        assert!(Turns::default().next().begins(&stop, soon()).await);
    }
}
