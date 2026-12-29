//! A pending move subscribes only to the dependencies of its two signed
//! admissions. Listener installation and invalidation are race-safe, and
//! the owner's original preparation deadline remains authoritative.
use super::owner_move::NativeMove;
use connect_session_runtime::{Effect, MovePhase, OriginalId, Session};
use connect_store::RuntimeCredentialWitness;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Watch {
    prepared: Arc<Notify>,
    allocation: Arc<Notify>,
    // Only serializes the loss observation with this candidate's Start.
    // No Session shard or credential reader is held by the waiting watcher.
    start: tokio::sync::Mutex<()>,
    refused: CancellationToken,
    target: std::sync::Mutex<Option<Target>>,
    done: CancellationToken,
}

impl Watch {
    pub(super) async fn start_observation(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.start.lock().await
    }

    pub(super) fn target_refused(&self) -> &CancellationToken {
        &self.refused
    }

    async fn before_refusal(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.refused.cancel();
        self.start.lock().await
    }

    /// Arm the exact adapter route before publishing allocation. A removal
    /// during receipt recording is still observable by a late first poll.
    pub(super) fn allocated(
        &self,
        grant: RuntimeCredentialWitness,
        physical: CancellationToken,
        removed: Option<impl Future<Output = ()> + Send + 'static>,
    ) {
        let target = Target {
            grant,
            physical,
            removed: removed.map(|f| Box::pin(f) as Removal),
        };
        *self.target.lock().unwrap_or_else(|p| p.into_inner()) = Some(target);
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

type Removal = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;
struct Target {
    grant: RuntimeCredentialWitness,
    physical: CancellationToken,
    removed: Option<Removal>,
}

#[derive(Debug, PartialEq, Eq)]
enum Loss {
    Withdrawn,
    TargetWithdrawn,
    Refused,
}

impl Loss {
    fn effects(
        self,
        session: &mut Session,
        original: &OriginalId,
        target: &connect_session_runtime::ConnectionId,
    ) -> Vec<Effect> {
        if self == Self::TargetWithdrawn {
            return crate::session_runtime::replace::withdraw_target(session, original, target);
        }
        // A cut that has left the owner needs its original outcome. Neither
        // physical loss nor revocation can establish non-publication then.
        if !matches!(session.phase(original), Some(MovePhase::Preparing)) {
            return Vec::new();
        }
        match self {
            Self::Withdrawn => session.revoke_preparation(original),
            Self::Refused => session.prepare_refused(original),
            Self::TargetWithdrawn => unreachable!(),
        }
    }
}

async fn target_loss(
    authority: impl Future<Output = ()>,
    physical: CancellationToken,
    removed: Option<Removal>,
) -> Loss {
    tokio::select! { biased;
        _ = authority => Loss::TargetWithdrawn,
        _ = physical.cancelled() => Loss::Refused,
        _ = async {
            // WebRTC has no native route. Its original driver observes
            // terminal closure in owner_webrtc::lifecycle::Custody.
            match removed {
                Some(removed) => removed.await,
                None => std::future::pending().await,
            }
        } => Loss::Refused,
    }
}

#[cfg(feature = "test-support")]
impl crate::Service {
    /// Order the two real route losses for the queued-departure witness.
    /// before_refusal still latches loss immediately. Only its preparation
    /// outcome waits, on the same per-move gate used by Start.
    pub async fn while_native_refusal_held_for_test<T>(
        &self,
        record: &str,
        observe: impl Future<Output = T>,
    ) -> T {
        let runtime = self.canonical_runtime.get().unwrap();
        let plan = runtime.replacer.get().unwrap().native_plan(record).unwrap();
        assert!(plan.native_setup() && plan.started.get().is_none());
        let _guard = plan.watch.start_observation().await;
        observe.await
    }
}

impl NativeMove {
    pub(crate) fn authority_prepared(&self) {
        self.watch.prepared.notify_one();
    }

    pub(crate) fn watch_authority(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        let prepared = self.watch.prepared.clone();
        let weak = Arc::downgrade(self);
        let controller = self.controller.clone();
        let membership = self.membership.clone();
        let private = self.private.as_ref().map(|p| p.grant.clone());
        let endpoint = self.endpoint.clone();
        let allocated = self.watch.allocation.clone();
        let done = self.watch.done.clone();
        let cancel = self.cancel.clone();
        handle.spawn(async move {
            // The verified destination belongs to the admitted original even
            // while the writer is reserving. Later allocation adds the exact
            // device credential. Neither stage infers loss from a timeout.
            let after_preparation = async {
                prepared.notified().await;
                let Some(candidate) = weak.upgrade()
                    .and_then(|root| root.prepared.get().map(|p| p.cancellation()))
                else {
                    return Loss::Refused;
                };
                let target = async {
                    allocated.notified().await;
                    let Some(target) = weak.upgrade().and_then(|root| {
                        root.watch
                            .target
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .take()
                    }) else {
                        return Loss::Refused;
                    };
                    target_loss(withdrawn(&target.grant), target.physical, target.removed).await
                };
                let private_loss = async {
                    let Some(held) = private else {
                        return std::future::pending::<()>().await;
                    };
                    let remaining = held
                        .expires_at()
                        .saturating_mul(1000)
                        .saturating_sub(chrono::Utc::now().timestamp_millis());
                    if remaining > 0 && held.custody_current() {
                        tokio::select! {
                            _ = held.custody_invalidated() => {}
                            _ = tokio::time::sleep(std::time::Duration::from_millis(remaining as u64)) => {}
                        }
                    }
                };
                tokio::select! {
                    biased;
                    _ = withdrawn(&controller) => Loss::Withdrawn,
                    _ = membership.invalidated() => Loss::Withdrawn,
                    _ = private_loss => Loss::Withdrawn,
                    loss = target => loss,
                    _ = candidate.cancelled() => Loss::Refused,
                }
            };
            let loss = tokio::select! {
                biased;
                _ = done.cancelled() => return,
                _ = cancel.cancelled() => return,
                _ = endpoint.invalidated() => Loss::TargetWithdrawn,
                loss = after_preparation => loss,
            };
            let Some(root) = weak.upgrade() else { return };
            // Notify Start immediately. If its ticket is already issued,
            // let it record the exact outcome before the owner's refusal.
            // Revocation remains immediate, even while the writer is blocked.
            let _observe = if loss == Loss::Refused && root.native_setup() {
                Some(root.watch.before_refusal().await)
            } else {
                None
            };
            if done.is_cancelled() || cancel.is_cancelled() {
                return;
            }
            let Some(runtime) = root.runtime.upgrade() else {
                return;
            };
            let Some(replacer) = runtime.replacer.get() else {
                return;
            };
            if loss == Loss::TargetWithdrawn {
                if !replacer.holds_native_binding(&root) {
                    return;
                }
            } else {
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
            }
            let Ok(target) = connect_session_runtime::ConnectionId::new(root.candidate.as_str())
            else {
                return;
            };
            let _ = replacer.owner().turn(root.slot, |s| {
                ((), loss.effects(s, &root.original, &target))
            });
        });
    }
}

#[cfg(test)]
mod tests;
