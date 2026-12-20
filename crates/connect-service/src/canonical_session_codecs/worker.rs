//! Only native stream leases, control completions and observer retirement
//! use this worker. Committed Session decisions issue codec jobs directly.
use super::*;
mod schedule;
use crate::runtime_retention::{spawn_blocking, Kind};
use schedule::Schedule;
pub(super) async fn run(
    runtime: crate::back_reference::BackRef<Runtime>,
    store: Arc<Store>,
    stop: CancellationToken,
    mut work: connect_store::NativeWorkCursor,
) {
    let mut retirement = std::pin::pin!(store.packet_observers_retiring());
    let mut schedule = Schedule::default();
    let mut recovery = connect_store::NativeRecoveryWait::default();
    let Some((completed, mut commits)) = runtime
        .upgrade()
        .map(|host| (host.control_completions(), host.media.commits()))
    else {
        return;
    };
    loop {
        tokio::select! { biased;
            _ = stop.cancelled() => break,
            _ = completed.notified() => {
                let Some(host) = runtime.upgrade() else { break };
                if !host.reap_control_polls() {
                    let result = spawn_blocking(Kind::NativeRecovery, move || host.finish_control_reap()).await;
                    if result.is_err() {
                        if let Some(host) = runtime.upgrade() {
                            host.retirement_failed.store(true, std::sync::atomic::Ordering::Release);
                        }
                    }
                }
                continue;
            }
            _ = &mut retirement => {
                let db = store.clone();
                let result = spawn_blocking(Kind::NativeRecovery, move || {
                    db.finish_retiring_packet_observers()
                }).await;
                if !matches!(result, Ok(Ok(()))) {
                    if let Some(host) = runtime.upgrade() {
                        host.retirement_failed.store(true, std::sync::atomic::Ordering::Release);
                    }
                    break;
                }
                retirement.set(store.packet_observers_retiring());
                continue;
            }
            _ = work.changed() => {}
            _ = schedule.deadline() => {}
            _ = recovery.released(), if schedule.failed => {}
            _ = commits.committed(), if schedule.failed => {}
        }
        // Observe before the first read. A later commit, even during a
        // failed scan, cannot be consumed by the snapshot we just took.
        work.begin_scan();
        commits.arm();
        let db = store.clone();
        let result = spawn_blocking(Kind::NativeRecovery, move || {
            let began = chrono::Utc::now().timestamp();
            let mut blocked = connect_store::NativeRecoveryWait::default();
            let result = db.recover_native_streams_waiting(64, &mut blocked);
            (began, result, db.next_native_recovery_deadline(), blocked)
        })
        .await;
        let Ok((began, result, deadline, blocked)) = result else {
            if let Some(host) = runtime.upgrade() {
                host.retirement_failed
                    .store(true, std::sync::atomic::Ordering::Release);
            }
            break;
        };
        recovery = blocked;
        schedule = Schedule::observed(began, deadline, result.is_err());
    }
}
