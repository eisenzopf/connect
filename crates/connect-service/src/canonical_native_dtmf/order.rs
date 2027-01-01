//! One recipient hears its tones one after the other. Core serves one tone per
//! recipient at a time and a bounded number in all, and refuses the next one.
//! A tone therefore takes its place at each recipient when it arrives, whoever
//! sent it, and a slow recipient delays nobody else.
use rvoip_core::dtmf::DtmfWriteError;
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use tokio::{
    sync::{AcquireError, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

type Permit = Result<OwnedSemaphorePermit, AcquireError>;

/// Kept with the recipient, and across a renewal of its registration.
#[derive(Clone)]
pub(crate) struct Order(Arc<Semaphore>);
impl Default for Order {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(1)))
    }
}
/// As many deliveries as Core takes at once, over all calls.
pub(crate) struct Deliveries(Arc<Semaphore>);
impl Default for Deliveries {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(
            rvoip_core::orchestrator::dtmf_routing::MAX_ACTIVE_DTMF_SEQUENCES,
        )))
    }
}
/// Dropping it gives the place to the next tone, before or after its turn.
pub(crate) enum Place {
    First(Permit),
    Waiting(Pin<Box<dyn Future<Output = Permit> + Send>>),
}
impl Order {
    /// Places are served in the order of these calls: the first poll queues.
    pub(crate) fn place(&self) -> Place {
        // Without this the task's own budget could answer before the queue does.
        let mut waiting = Box::pin(tokio::task::unconstrained(self.0.clone().acquire_owned()));
        match waiting
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(permit) => Place::First(permit),
            Poll::Pending => Place::Waiting(waiting),
        }
    }
}
/// Held until every physical write of this delivery has ended.
pub(crate) struct Turn {
    _place: OwnedSemaphorePermit,
    _delivery: OwnedSemaphorePermit,
}
impl Place {
    pub(crate) async fn begins(
        self,
        deliveries: &Deliveries,
        stops: [&CancellationToken; 2],
        deadline: Instant,
    ) -> Result<Turn, DtmfWriteError> {
        let turn = async {
            let place = match self {
                Self::First(permit) => permit,
                Self::Waiting(waiting) => waiting.await,
            };
            Ok::<_, AcquireError>(Turn {
                _place: place?,
                _delivery: deliveries.0.clone().acquire_owned().await?,
            })
        };
        tokio::select! {
            biased;
            _ = stops[0].cancelled() => Err(DtmfWriteError::Refused),
            _ = stops[1].cancelled() => Err(DtmfWriteError::Refused),
            _ = tokio::time::sleep_until(deadline) => Err(DtmfWriteError::DeadlineBeforeWrite),
            turn = turn => turn.map_err(|_| DtmfWriteError::Refused),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn a_recipient_hears_one_tone_at_a_time_in_the_order_of_arrival() {
        let all = Deliveries::default();
        let [stop, gone] = [CancellationToken::new(), CancellationToken::new()];
        let soon = || Instant::now() + Duration::from_secs(1);
        let (slow, free) = (Order::default(), Order::default());
        let [first, second, third, fourth] = std::array::from_fn(|_| slow.place());
        let first = first.begins(&all, [&stop, &gone], soon()).await.unwrap();

        // The slow recipient holds its own tones only.
        for _ in 0..3 {
            let turn = free.place().begins(&all, [&stop, &gone], soon()).await;
            assert!(turn.is_ok());
        }
        let waited = Instant::now();
        assert_eq!(
            second.begins(&all, [&stop, &gone], soon()).await.err(),
            Some(DtmfWriteError::DeadlineBeforeWrite)
        );
        assert_eq!(waited.elapsed(), Duration::from_secs(1));

        // One that gave up leaves the queue and does not let the next one in
        // beside the tone that still runs.
        let later = fourth.begins(&all, [&stop, &gone], soon());
        tokio::pin!(later);
        let mut third = Box::pin(third.begins(&all, [&stop, &gone], soon()));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(later.as_mut().poll(&mut cx).is_pending());
        assert!(third.as_mut().poll(&mut cx).is_pending());
        drop(first);
        assert!(
            later.as_mut().poll(&mut cx).is_pending(),
            "the later overtook"
        );
        drop(third.await.unwrap());
        assert!(later.await.is_ok());

        let held = slow.place();
        let refused = slow.place();
        gone.cancel();
        assert_eq!(
            refused.begins(&all, [&stop, &gone], soon()).await.err(),
            Some(DtmfWriteError::Refused)
        );
        drop(held);
    }

    #[tokio::test(start_paused = true)]
    async fn a_tone_waits_while_core_serves_as_many_as_it_takes() {
        let all = Deliveries::default();
        let [stop, gone] = [CancellationToken::new(), CancellationToken::new()];
        let soon = || Instant::now() + Duration::from_secs(1);
        let mut running = Vec::new();
        for _ in 0..rvoip_core::orchestrator::dtmf_routing::MAX_ACTIVE_DTMF_SEQUENCES {
            let place = Order::default().place();
            running.push(place.begins(&all, [&stop, &gone], soon()).await.unwrap());
        }
        let next = Order::default()
            .place()
            .begins(&all, [&stop, &gone], soon());
        tokio::pin!(next);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(next.as_mut().poll(&mut cx).is_pending());
        running.pop();
        assert!(next.await.is_ok());
    }
}
