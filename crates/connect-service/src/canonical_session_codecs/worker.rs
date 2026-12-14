//! Owned Session codec work, original stream expiry and observer retirement.
//! Only unswitched codec batches and native attempts need the legacy scan.
use super::*;
mod schedule;
use crate::runtime_retention::{spawn_blocking, Kind};
use schedule::Schedule;
use std::collections::HashMap;

struct Installed(Arc<Store>);
impl Drop for Installed {
    fn drop(&mut self) {
        self.0.uninstall_session_codec_coordinator();
    }
}
pub(super) async fn run(
    runtime: Weak<Runtime>,
    store: Arc<Store>,
    stop: CancellationToken,
    mut work: connect_store::NativeWorkCursor,
) {
    let _installed = Installed(store.clone());
    let mut jobs = tokio::task::JoinSet::new();
    let mut active = HashMap::new();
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
            result = jobs.join_next_with_id(), if !jobs.is_empty() => {
                if let Some(result) = result {
                    let id = match result {
                        Ok((id, ())) => id,
                        Err(error) => {
                            if let Some(host) = runtime.upgrade() {
                                host.retirement_failed.store(true, std::sync::atomic::Ordering::Release);
                            }
                            error.id()
                        }
                    };
                    active.remove(&id);
                }
                // The released execution slot can now take queued work.
            }
            _ = completed.notified() => {
                let Some(host) = runtime.upgrade() else { break };
                if !host.reap_control_polls() {
                    let result = spawn_blocking(Kind::CodecScan, move || host.finish_control_reap()).await;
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
                let result = spawn_blocking(Kind::CodecScan, move || {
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
        let result = spawn_blocking(Kind::CodecScan, move || {
            let began = chrono::Utc::now().timestamp();
            let mut blocked = connect_store::NativeRecoveryWait::default();
            let result = scan(&db, &mut blocked);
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
        let Ok(targets) = result else {
            continue;
        };
        for target in targets {
            // Only reconciliation can close an expired target. An already
            // expired task would complete immediately and rearm itself.
            if target.expires_at <= chrono::Utc::now().timestamp() {
                continue;
            }
            if active.len() >= 16 {
                break;
            }
            let key = (target.batch_record_id.clone(), target.connection_id.clone());
            if active.values().any(|v| v == &key) {
                continue;
            }
            let job = jobs.spawn(execute(
                runtime.clone(),
                store.clone(),
                stop.child_token(),
                target,
            ));
            active.insert(job.id(), key);
        }
    }
    // Stop each original execution, then join its pending admission and captured
    // outcome. Runtime drain retains the same outer deadline; a timeout remains
    // an incomplete drain, never permission to claim natural closure.
    stop.cancel();
    while let Some(result) = jobs.join_next().await {
        if result.is_err() {
            if let Some(host) = runtime.upgrade() {
                host.retirement_failed
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
    }
}

fn scan(
    store: &Store,
    blocked: &mut connect_store::NativeRecoveryWait,
) -> connect_protocol::Result<Vec<SessionCodecTarget>> {
    store.recover_native_streams_waiting(64, blocked)?;
    let limit = store.limits().connections.min(64);
    store.reconcile_session_codec_jobs_waiting(limit, blocked)?;
    store.pending_session_codec_targets(limit.min(32))
}
