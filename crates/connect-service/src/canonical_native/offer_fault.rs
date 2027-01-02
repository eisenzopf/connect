//! Stop one original exchange once its answer is written: end it there with a
//! chosen failure, or go on later. Neither gives a right.
use super::{Arc, AuthorizedEnvelope, Runtime};
use connect_protocol::{Error, Result};
use rvoip_uctp::v2::{native::PreparedNativeOffer, native_negotiation::NativeOfferError};
use std::{future::Future, sync::Mutex, task::Poll};
use tokio_util::sync::CancellationToken;

/// Operation, the failure or none to go on, and when.
pub(crate) type Slot = Mutex<Vec<(String, Option<NativeOfferError>, CancellationToken)>>;

pub(super) async fn after_answer(
    host: &Runtime,
    operation: &str,
    offer: &Arc<AuthorizedEnvelope>,
    exchange: impl Future<Output = std::result::Result<PreparedNativeOffer, NativeOfferError>>,
) -> std::result::Result<PreparedNativeOffer, NativeOfferError> {
    let fault = {
        let mut faults = host.offer_faults.lock().unwrap();
        faults
            .iter()
            .position(|(name, ..)| name == operation)
            .map(|at| faults.swap_remove(at))
    };
    let Some((_, fault, when)) = fault else {
        return exchange.await;
    };
    let Some(fault) = fault else {
        return slowly(exchange, when).await;
    };
    let when = when.cancelled();
    tokio::pin!(exchange, when);
    std::future::poll_fn(|cx| {
        if let Poll::Ready(result) = exchange.as_mut().poll(cx) {
            return Poll::Ready(result);
        }
        if when.as_mut().poll(cx).is_ready() && offer.finish_answered_offer().is_ok() {
            return Poll::Ready(Err(fault));
        }
        Poll::Pending
    })
    .await
}

/// Look at the exchange only now and then until the chosen moment. Its answer
/// leaves through the connection's own writer, so the client has it long before
/// the exchange notices and sends its own request.
async fn slowly<T>(exchange: impl Future<Output = T>, until: CancellationToken) -> T {
    tokio::pin!(exchange);
    while !until.is_cancelled() {
        let look = std::future::poll_fn(|cx| Poll::Ready(exchange.as_mut().poll(cx)));
        if let Poll::Ready(done) = look.await {
            return done;
        }
        tokio::select! {
            _ = until.cancelled() => {},
            _ = tokio::time::sleep(LOOK) => {},
        }
    }
    exchange.await
}

/// Long enough for other people to connect or to start the call.
const LOOK: std::time::Duration = std::time::Duration::from_secs(4);

impl crate::Service {
    /// The offer `operation` is answered, and then, once `when` is cancelled,
    /// its exchange ends this way.
    pub fn fail_answered_offer_for_test(
        &self,
        operation: &str,
        error: NativeOfferError,
        when: CancellationToken,
    ) -> Result<()> {
        self.stop_answered_offer(operation, Some(error), when)
    }

    /// The offer `operation` is answered, and the server asks for the client's
    /// parameters only once `until` is cancelled, or some seconds later.
    pub fn hold_answered_offer_for_test(
        &self,
        operation: &str,
        until: CancellationToken,
    ) -> Result<()> {
        self.stop_answered_offer(operation, None, until)
    }

    fn stop_answered_offer(
        &self,
        operation: &str,
        error: Option<NativeOfferError>,
        when: CancellationToken,
    ) -> Result<()> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        host.offer_faults
            .lock()
            .map_err(|_| Error::storage())?
            .push((operation.into(), error, when));
        Ok(())
    }
}
