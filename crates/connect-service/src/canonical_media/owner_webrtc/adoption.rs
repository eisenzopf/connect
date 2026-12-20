//! Resolve an initiating lifetime signal against the installed entry itself.
//! There can be a delay between installation and the adopter's notification.
use crate::back_reference::BackRef;
use std::sync::{Arc, OnceLock};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(super) async fn resolve<T: std::any::Any + Send + Sync>(
    installed: &OnceLock<BackRef<T>>,
    adopted: &CancellationToken,
    cancelled: &CancellationToken,
    deadline: Instant,
) -> Option<Arc<T>> {
    tokio::select! { biased;
        _ = adopted.cancelled() => {},
        _ = cancelled.cancelled() => {},
        _ = tokio::time::sleep_until(deadline) => {},
    }
    // The winner either installed the exact entry, or sealed the inbox
    // before activation. Never reevaluate the initiating deadline afterward.
    installed.get_or_init(Default::default).upgrade()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn installation_decides_before_notification_for_both_lifetime_signals() {
        for cancelled in [true, false] {
            for install_first in [true, false] {
                let original = Arc::new(());
                let installed = OnceLock::new();
                let adopted = CancellationToken::new();
                let stop = CancellationToken::new();
                let until = Instant::now() + Duration::from_secs(1);
                if install_first {
                    assert!(installed.set(Arc::downgrade(&original).into()).is_ok());
                }
                if cancelled {
                    stop.cancel();
                }
                let entry = resolve(&installed, &adopted, &stop, until).await;
                assert!(!adopted.is_cancelled());
                assert_eq!(
                    entry.is_some_and(|e| Arc::ptr_eq(&e, &original)),
                    install_first
                );
                assert!(installed.set(Arc::downgrade(&original).into()).is_err());
                adopted.cancel();
                assert_eq!(
                    resolve(&installed, &adopted, &stop, until).await.is_some(),
                    install_first
                );
            }
        }
    }
}
