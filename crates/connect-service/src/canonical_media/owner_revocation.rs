//! A pending move subscribes only to the dependencies of its two signed
//! admissions. Listener installation and invalidation are race-safe, and
//! the owner's original preparation deadline remains authoritative.
use super::owner_move::NativeMove;
use connect_store::RuntimeCredentialWitness;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Watch {
    allocation: Arc<Notify>,
    done: CancellationToken,
}

impl Watch {
    pub(super) fn allocated(&self) {
        self.allocation.notify_one();
    }

    pub(super) fn finish(&self) {
        self.done.cancel();
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.finish();
    }
}

pub(super) async fn withdrawn(grant: &RuntimeCredentialWitness) {
    let millis = grant
        .deadline()
        .saturating_mul(1000)
        .saturating_sub(chrono::Utc::now().timestamp_millis());
    if millis <= 0 || !grant.current() {
        return;
    }
    tokio::select! {
        _ = grant.invalidated() => {}
        _ = tokio::time::sleep(std::time::Duration::from_millis(millis as u64)) => {}
    }
}

impl NativeMove {
    pub(crate) fn watch_authority(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let controller = self.controller.clone();
        let membership = self.membership.clone();
        let endpoint = self.endpoint.clone();
        let allocated = self.watch.allocation.clone();
        let done = self.watch.done.clone();
        let cancel = self.cancel.clone();
        tokio::spawn(async move {
            let target = async {
                allocated.notified().await;
                let Some(grant) = weak
                    .upgrade()
                    .and_then(|root| root.allocated.get().map(|a| a.credentials.clone()))
                else {
                    return;
                };
                withdrawn(&grant).await;
            };
            tokio::select! {
                biased;
                _ = done.cancelled() => return,
                _ = cancel.cancelled() => return,
                _ = withdrawn(&controller) => {}
                _ = membership.invalidated() => {}
                _ = endpoint.invalidated() => {}
                _ = target => {}
            }
            let Some(root) = weak.upgrade() else { return };
            if done.is_cancelled() || cancel.is_cancelled() {
                return;
            }
            let Some(runtime) = root.runtime.upgrade() else {
                return;
            };
            let Some(replacer) = runtime.replacer.get() else {
                return;
            };
            let Some(prepared) = root.prepared.get() else {
                return;
            };
            if prepared.is_committed()
                || !replacer
                    .native_plan(&prepared.intent().operation_id)
                    .is_some_and(|plan| Arc::ptr_eq(&plan, &root))
            {
                return;
            }
            let _ = replacer
                .owner()
                .turn(root.slot, |s| ((), s.revoke_preparation(&root.original)));
        });
    }
}
