//! One fixed child services the original media queues beside signed control.
use super::*;
use std::any::Any;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Preserve the original future while observing its panic; cleanup still runs.
pub(super) async fn catch_work<T>(
    work: impl Future<Output = T>,
) -> std::result::Result<T, Box<dyn Any + Send>> {
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(std::task::Poll::Ready(value)) => std::task::Poll::Ready(Ok(value)),
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Err(panic) => std::task::Poll::Ready(Err(panic)),
        },
    )
    .await
}

async fn admit<'io>(
    pending: &mut Option<media_admission::Pending<crate::canonical::NativeSubmission<'io>>>,
    io: &'io crate::canonical::OwnedNativeIo,
    stop: &CancellationToken,
) -> Result<LocalMediaSubmission> {
    match pending {
        Some(original) => match original.admit(stop, |bytes| io.submission(bytes)).await {
            Err(error) if error.kind == ErrorKind::TransportUncertain => {
                // Nothing was queued; only the reason may still be arriving.
                let cause = io.settled(crate::ClientError::Transport).await;
                Err(Error::media(Error::transport(cause, None).kind, false))
            }
            result => result,
        },
        None => std::future::pending().await,
    }
}

pub(super) async fn run(
    io: crate::canonical::OwnedNativeIo,
    inbox: Arc<media::Inbox>,
    mut requests: mpsc::Receiver<MediaCommand>,
    stop: CancellationToken,
    lifetime: Arc<Lifetime>,
) -> ErrorKind {
    // At most one original waits for local queue capacity. It parks on the
    // transport's capacity notice, route retirement, its caller's
    // cancellation or deadline, or stop; there is no retry interval.
    let mut pending: Option<media_admission::Pending<crate::canonical::NativeSubmission<'_>>> =
        None;
    let work = catch_work(async { loop {
        tokio::select! {
            _ = stop.cancelled() => break ErrorKind::Cancelled,
            result = inbox.service_route_changes() => {
                if let Err(error)=result {break error.kind;}
            },
            packet = io.receive() => match packet {
                Ok(bytes) => if let Err(error) = inbox.push(bytes) { break error.kind; },
                Err(crate::ClientError::Protocol) => {
                    if let Some(cause) = io.terminal_error() { break Error::transport(cause, None).kind; }
                    if let Err(error) = inbox.malformed() { break error.kind; }
                },
                Err(error) => break Error::transport(error, None).kind,
            },
            result = admit(&mut pending, &io, &stop), if pending.is_some() => {
                pending.take().expect("one original pending media owner").finish(result);
            },
            command = requests.recv(), if pending.is_none() => {
                let Some(command) = command else { break ErrorKind::Cancelled; };
                if command.reply.is_closed() || command.signal.is_cancelled() || stop.is_cancelled()
                    || tokio::time::Instant::now() >= command.expires {
                    let kind = if tokio::time::Instant::now() >= command.expires { ErrorKind::Deadline } else { ErrorKind::Cancelled };
                    let _ = command.reply.send(Err(Error::media(kind, false)));
                    continue;
                }
                match &command.packet {
                    // The next turn attempts it at once; capacity loss parks it.
                    MediaSend::Packet(_) => pending = Some(media_admission::Pending::new(command)),
                    MediaSend::Keyframe{route,target} => {
                        // Exactly one feedback serial. No retry of an entered callback.
                        let result = route.deliver(||
                            inbox.send_keyframe(&route.binding, target, |bytes|
                                io.send_feedback(bytes).map_err(|error|
                                    Error::media(Error::transport(error, None).kind, false))));
                        let _ = command.reply.send(result);
                    },
                }
            },
        }
        tokio::task::consume_budget().await;
    }}).await;
    let failure = match &work {
        Ok(kind) => *kind,
        Err(_) => ErrorKind::Protocol,
    };
    // Readers of this inbox see its end before the parent reports a cause.
    if failure != ErrorKind::Cancelled {
        lifetime.record(failure);
    }
    // Wake a parent currently inside any original signed write. The parent owns
    // and joins this exact child before it completes canonical shutdown.
    stop.cancel();
    inbox.end();
    if let Some(original) = pending.take() {
        original.finish(Err(Error::media(failure, false)));
    }
    requests.close();
    while let Some(command) = requests.recv().await {
        let _ = command.reply.send(Err(Error::media(failure, false)));
    }
    if let Err(panic) = work {
        std::panic::resume_unwind(panic);
    }
    failure
}
