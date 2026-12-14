//! Owned Session codec work, original stream expiry and observer retirement.
//! Only unswitched codec batches and native attempts need the legacy scan.
use super::*;
mod schedule;
use crate::runtime_retention::{spawn_blocking, Kind};
use schedule::{Schedule, Work};
use std::collections::HashMap;

async fn retirement_hint(store: &Store, retry: bool) {
    if retry {
        // A busy slot or concurrent custodian can delay the exact close.
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    store.packet_observers_retiring().await;
}

struct Installed(Arc<Store>);
impl Drop for Installed {
    fn drop(&mut self) {
        self.0.uninstall_session_codec_coordinator();
    }
}
pub(super) async fn run(runtime: Weak<Runtime>, store: Arc<Store>, stop: CancellationToken) {
    let _installed = Installed(store.clone());
    let mut jobs = tokio::task::JoinSet::new();
    let mut active = HashMap::new();
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut retirement = std::pin::pin!(retirement_hint(&store, false));
    let mut schedule = Schedule::listen(&store);
    let mut recovery = tokio::time::Instant::now();
    let Some(mut commits) = runtime.upgrade().map(|host| host.media.commits()) else {
        return;
    };
    // Startup and a failed read require a scan even without a commit.
    let mut again = true;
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
                    again = true;
                }
            }
            _ = &mut retirement => {
                let db = store.clone();
                let result = spawn_blocking(Kind::CodecScan, move || {
                    db.reap_idle_packet_observers()
                }).await;
                retirement.set(retirement_hint(&store, !matches!(result, Ok(Ok(true)))));
            }
            _ = interval.tick() => {
                let Some(host) = runtime.upgrade() else { break };
                host.reap_control_polls();
                drop(host);
                let recover = recovery.elapsed() >= Duration::from_secs(1);
                if recover { recovery = tokio::time::Instant::now(); }
                // Finishing the last idle control is bounded housekeeping.
                // It must never start a SQL reader or enqueue a blocking job.
                let Some(work) = schedule.next(again, commits.due(), recover) else { continue };
                let db = store.clone();
                again = true;
                let scan = spawn_blocking(Kind::CodecScan, move || {
                    if work == Work::CheckIdle && !db.native_media_work_pending()? {
                        return connect_protocol::Result::Ok((Vec::new(), false));
                    }
                    if recover { db.recover_native_streams(64)?; }
                    let limit = db.limits().connections.min(64);
                    let processed = db.reconcile_session_codec_jobs(limit)?;
                    let targets = db.pending_session_codec_targets(db.limits().connections.min(32))?;
                    let busy = !targets.is_empty() || processed >= limit || db.native_media_work_pending()?;
                    Ok((targets, busy))
                }).await;
                let Ok(Ok((targets, busy))) = scan else { continue };
                schedule.observed(busy || !active.is_empty());
                // Running jobs own their individual probes. Fresh commits,
                // available capacity after join and expiry drive further reads.
                again = false;
                for target in targets {
                    if active.len() >= 16 { break; }
                    let key = (target.batch_record_id.clone(), target.connection_id.clone());
                    if active.values().any(|v| v == &key) { continue; }
                    let job = jobs.spawn(execute(runtime.clone(), store.clone(), stop.child_token(), target));
                    active.insert(job.id(), key);
                }
            }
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
