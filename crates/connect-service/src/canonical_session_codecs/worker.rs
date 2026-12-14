//! Owned Session codec work, original stream expiry and observer retirement.
//! Only unswitched codec batches and native attempts need the legacy scan.
use super::*;
mod schedule;
use crate::runtime_retention::{spawn_blocking, Kind};
use schedule::Schedule;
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
pub(super) async fn run(
    runtime: Weak<Runtime>,
    store: Arc<Store>,
    stop: CancellationToken,
    mut work: connect_store::NativeWorkCursor,
) {
    let _installed = Installed(store.clone());
    let mut jobs = tokio::task::JoinSet::new();
    let mut active = HashMap::new();
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut retirement = std::pin::pin!(retirement_hint(&store, false));
    let mut schedule = Schedule::startup(work.pending());
    let mut recovery = tokio::time::Instant::now();
    let Some(mut commits) = runtime.upgrade().map(|host| host.media.commits()) else {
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
                    schedule = Schedule::Scan;
                }
                continue;
            }
            _ = &mut retirement => {
                let db = store.clone();
                let result = spawn_blocking(Kind::CodecScan, move || {
                    db.reap_idle_packet_observers()
                }).await;
                retirement.set(retirement_hint(&store, !matches!(result, Ok(Ok(true)))));
                continue;
            }
            _ = interval.tick() => {
                let Some(host) = runtime.upgrade() else { break };
                host.reap_control_polls();
                drop(host);
                // This timer still reaps original control handles. A quiet
                // journal costs one in-memory generation comparison, even
                // if the generic Store notification registry is saturated.
                let committed = schedule == Schedule::Busy && commits.due();
                if !schedule.due(work.pending(), committed, recovery.elapsed() >= RECOVERY) {
                    continue;
                }
            }
            _ = work.changed(), if schedule == Schedule::Idle => {}
        }
        // Observe before the first read. No successful or failed scan
        // consumes a commit made while its SQL was in flight.
        work.begin_scan();
        let recover = recovery.elapsed() >= RECOVERY;
        schedule = Schedule::Scan;
        let db = store.clone();
        let result = spawn_blocking(Kind::CodecScan, move || scan(&db, recover)).await;
        let Ok(Ok((targets, busy))) = result else {
            continue;
        };
        if recover {
            recovery = tokio::time::Instant::now();
        }
        schedule = Schedule::observed(busy || !active.is_empty());
        for target in targets {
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

const RECOVERY: Duration = Duration::from_secs(1);

fn scan(store: &Store, recover: bool) -> connect_protocol::Result<(Vec<SessionCodecTarget>, bool)> {
    if recover {
        store.recover_native_streams(64)?;
    }
    let limit = store.limits().connections.min(64);
    let processed = store.reconcile_session_codec_jobs(limit)?;
    let targets = store.pending_session_codec_targets(limit.min(32))?;
    let busy = !targets.is_empty() || processed >= limit || store.native_media_work_pending()?;
    Ok((targets, busy))
}
