//! One bounded notice queue on the original authenticated WSS control peer.
//! Each notice keeps its own installed media authority through actual IO.
use rvoip_uctp::v2::auth_dispatch::{DispatchError, HandlerDelivery};
use tokio::sync::{mpsc, Mutex};
use tokio_util::sync::CancellationToken;

pub(crate) struct Queue {
    sender: mpsc::Sender<HandlerDelivery>,
    receiver: Mutex<mpsc::Receiver<HandlerDelivery>>,
}

impl Default for Queue {
    fn default() -> Self {
        let (sender, receiver) = mpsc::channel(16);
        Self {
            sender,
            receiver: Mutex::new(receiver),
        }
    }
}

impl Queue {
    pub(crate) fn enqueue(&self, delivery: HandlerDelivery) -> Result<(), DispatchError> {
        self.sender.try_send(delivery).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => DispatchError::Capacity,
            mpsc::error::TrySendError::Closed(_) => DispatchError::Closed,
        })
    }

    pub(crate) async fn next(
        &self,
        physical: &CancellationToken,
        stop: &CancellationToken,
    ) -> Result<HandlerDelivery, DispatchError> {
        let mut receiver = self.receiver.lock().await;
        tokio::select! { biased;
            _ = physical.cancelled() => Err(DispatchError::Closed),
            _ = stop.cancelled() => Err(DispatchError::Closed),
            delivery = receiver.recv() => delivery.ok_or(DispatchError::Closed),
        }
    }
}
