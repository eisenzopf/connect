//! One bounded notice queue on the original authenticated WSS control peer.
//! Each notice keeps its own installed media authority through actual IO.
use rvoip_uctp::v2::auth_dispatch::{DispatchError, ReceiverVideoDelivery};
use tokio::sync::{mpsc, Mutex};
use tokio_util::sync::CancellationToken;

const CAPACITY: usize = 16;

pub(crate) struct Queue {
    sender: mpsc::Sender<ReceiverVideoDelivery>,
    receiver: Mutex<mpsc::Receiver<ReceiverVideoDelivery>>,
}

pub(crate) struct Reservation(Mutex<Option<mpsc::OwnedPermit<ReceiverVideoDelivery>>>);

impl Reservation {
    pub(crate) fn publish(&self, delivery: ReceiverVideoDelivery) -> Result<(), DispatchError> {
        let permit = self
            .0
            .try_lock()
            .map_err(|_| DispatchError::Closed)?
            .take()
            .ok_or(DispatchError::Closed)?;
        // The slot was reserved before Core could install the replacement.
        permit.send(delivery);
        Ok(())
    }
}

impl Default for Queue {
    fn default() -> Self {
        let (sender, receiver) = mpsc::channel(CAPACITY);
        Self {
            sender,
            receiver: Mutex::new(receiver),
        }
    }
}

impl Queue {
    pub(crate) fn reserve(&self) -> Result<Reservation, DispatchError> {
        self.sender
            .clone()
            .try_reserve_owned()
            .map(|permit| Reservation(Mutex::new(Some(permit))))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => DispatchError::Capacity,
                mpsc::error::TrySendError::Closed(_) => DispatchError::Closed,
            })
    }

    pub(crate) async fn next(
        &self,
        physical: &CancellationToken,
        stop: &CancellationToken,
    ) -> Result<ReceiverVideoDelivery, DispatchError> {
        let mut receiver = self.receiver.lock().await;
        tokio::select! { biased;
            _ = physical.cancelled() => Err(DispatchError::Closed),
            _ = stop.cancelled() => Err(DispatchError::Closed),
            delivery = receiver.recv() => delivery.ok_or(DispatchError::Closed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Queue, CAPACITY};
    use rvoip_uctp::v2::auth_dispatch::DispatchError;

    #[test]
    fn saturation_refuses_preparation_and_dropping_one_reservation_releases_capacity() {
        let physical = Queue::default();
        let mut pending: Vec<_> = (0..CAPACITY).map(|_| physical.reserve().unwrap()).collect();
        assert!(matches!(physical.reserve(), Err(DispatchError::Capacity)));
        assert!(Queue::default().reserve().is_ok());
        drop(pending.pop());
        assert!(physical.reserve().is_ok());
    }
}
