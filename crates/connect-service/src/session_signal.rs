//! Private receipt facts never populate the Session delivery catalog. The
//! installation validates their keyed provenance and ordering at writer bind.
pub(crate) fn replay(
    entry: &connect_durable::session_journal::Entry,
) -> connect_durable::Result<()> {
    connect_store::session_signal::replay(entry)
}

use tokio::sync::{watch, Notify};

// Registration follows a failed write, so an older failure may arrive
// after a newer one. Preserve the oldest outstanding transaction marker.
fn arm(pending: &watch::Sender<Option<u64>>, before: u64) {
    pending.send_if_modified(|earliest| {
        if earliest.is_some_and(|n| n <= before) {
            return false;
        }
        *earliest = Some(before);
        true
    });
}

/// Only failed signal settlements arm this task. Each confirmed transaction
/// can release one coalesced retry. Fencing requires a new installation.
pub(crate) fn listen(
    runtime: &std::sync::Arc<crate::canonical_runtime::Runtime>,
) -> connect_protocol::Result<()> {
    let (pending, mut work) = watch::channel(None);
    let trigger = pending.clone();
    let queue = std::sync::Arc::new(Notify::new());
    let wake = queue.clone();
    if !runtime.media.store.bind_signal_recovery(
        &runtime.durable,
        move |before| arm(&trigger, before),
        move || wake.notify_one(),
    )? {
        return Ok(());
    }
    // Queue capacity can return without a single commit. Reserve the slot
    // outside all receipt locks and transfer it to the original capture.
    let writer = std::sync::Arc::downgrade(&runtime.durable);
    let queued_store = std::sync::Arc::downgrade(&runtime.media.store);
    let shutdown = runtime.stop.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = queue.notified() => {}
            }
            let Some(writer) = writer.upgrade() else {
                return;
            };
            let slot = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                result = writer.wait_for_queue_space() => match result {
                    Ok(slot) => slot,
                    Err(_) => return,
                },
            };
            let Some(store) = queued_store.upgrade() else {
                return;
            };
            match tokio::task::spawn_blocking(move || store.signal_queue_space(slot)).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => tracing::debug!("Queued signal receipt remains pending"),
                Err(_) => {
                    tracing::error!("Signal queue worker stopped unexpectedly");
                    return;
                }
            }
        }
    });
    let progress = runtime.durable.write_progress();
    let store = std::sync::Arc::downgrade(&runtime.media.store);
    let stop = runtime.stop.clone();
    tokio::spawn(async move {
        loop {
            let marker = *work.borrow_and_update();
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                _ = work.changed() => continue,
                _ = async {
                    if let Some(before) = marker {
                        progress.after(before).await;
                    } else {
                        std::future::pending().await
                    }
                } => {}
            }
            // The receipt is entered before its wake. Anything registered
            // before this reset will be included in the next snapshot.
            pending.send_replace(None);
            let Some(store) = store.upgrade() else {
                return;
            };
            match tokio::task::spawn_blocking(move || store.signal_writer_restored()).await {
                Ok(Ok(_)) => {}
                Ok(Err(_)) => tracing::debug!("Signal receipt remains pending"),
                Err(_) => {
                    tracing::error!("Signal journal recovery worker stopped unexpectedly");
                    return;
                }
            }
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn delayed_failure_can_advance_an_existing_wait_without_reissuing_io() {
        let (pending, mut work) = watch::channel(None);
        arm(&pending, 7);
        assert_eq!(*work.borrow_and_update(), Some(7));
        arm(&pending, 9);
        assert!(!work.has_changed().unwrap());
        arm(&pending, 6);
        work.changed().await.unwrap();
        assert_eq!(*work.borrow_and_update(), Some(6));
        pending.send_replace(None);
        assert_eq!(*work.borrow_and_update(), None);
        arm(&pending, 9);
        assert_eq!(*work.borrow(), Some(9));
    }
}
