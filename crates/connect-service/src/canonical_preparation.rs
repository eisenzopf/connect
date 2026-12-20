//! Owned target preparation: actual decode-only input and guarded local output.
use crate::{canonical_consultation::MovementWait, store_commits::CommitWaiter};
use crate::{canonical_media::Connection, canonical_runtime::Runtime};
use rvoip_core::staged_streams::subscription_plan::SelectionChangeSignal;
use rvoip_core::{
    ids::{ConnectionId, SessionId},
    staged_streams::local_audio::LocalAudioPurpose,
    stream_lifecycle::{MediaFormat, Medium},
};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

/// What can make a refused endpoint ready, besides a Store commit and the
/// release of the lock that refused it.
#[derive(Default)]
struct Waiting {
    /// Core moves this clock when the endpoint joins the scene, when its
    /// stream changes or when its closed audience is installed.
    selection: Option<(Arc<SelectionChangeSignal>, u64)>,
    /// Its own media route was published, refused or revoked.
    publication: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

/// Attempt again only when something it depends on has changed. `ended` is
/// the endpoint's own end or deadline. `None` means it came first.
async fn prepared<T>(
    store: &connect_store::Store,
    mut commits: CommitWaiter,
    ended: impl Future<Output = ()>,
    mut attempt: impl FnMut() -> Result<T, Waiting>,
) -> Option<T> {
    let mut events = MovementWait::new(store);
    tokio::pin!(ended);
    loop {
        events.arm().ok()?;
        commits.arm();
        let Waiting {
            selection,
            publication,
        } = match events.turn_sync(&mut attempt) {
            Ok(value) => return Some(value),
            Err(waiting) => waiting,
        };
        tokio::select! {biased;
            _=&mut ended=>return None,
            _=commits.committed()=>{},
            _=async {
                match &selection {
                    Some((clock, seen)) => {
                        crate::store_commits::selection_changed(clock, *seen).await
                    }
                    None => std::future::pending().await,
                }
            }=>{},
            _=async { publication.expect("guarded").await }, if publication.is_some()=>{},
            _=events.changed(true)=>{},
        }
    }
}
impl Runtime {
    pub(crate) fn queue_handoff_preparation(
        self: &Arc<Self>,
        entry: Arc<Connection>,
        physical: CancellationToken,
    ) {
        let Ok(mut work) = self.work.lock() else {
            return;
        };
        self.reap_control_work(&mut work);
        let runtime = self.clone();
        // This worker owns no peer/Store authority reader between its ticks.
        // EOF/Session/server retirement cancels it and drops its actual decoder.
        work.spawn(async move {
            let sid = SessionId::from_string(entry.origin.session_id().to_owned());
            let id = ConnectionId::from_string(entry.origin.runtime_connection_id().to_owned());
            let until = tokio::time::Instant::now() + Duration::from_secs(30);
            let ended = async {
                tokio::select! {biased;
                    _=runtime.stop.cancelled()=>{},
                    _=physical.cancelled()=>{},
                    _=tokio::time::sleep_until(until)=>{},
                }
            };
            let commits = runtime.media.commits();
            let prepared = prepared(&runtime.media.store, commits, ended, || {
                // Every cause is captured before the attempt reads it.
                let mut waiting = Waiting::default();
                let clock = match runtime.core.staged_media_selection_clock(&sid) {
                    Ok(clock) => clock,
                    Err(_) => return Err(waiting),
                };
                let seen = clock.generation();
                waiting.selection = Some((clock, seen));
                let _ = runtime.try_enroll_selected_media_routes(&sid, &id, &entry.enrollment);
                waiting.publication = entry
                    .own_snapshot_changes()
                    .map(|changed| Box::pin(changed) as _);
                runtime
                    .core
                    .prepare_staged_audio_endpoint(&sid, &id, entry.origin.offer_record_id())
                    .map_err(|_| waiting)
            });
            let Some(preparation) = prepared.await else {
                return;
            };
            if entry.set_preparation(preparation).is_err() {
                return;
            }
            let Ok(preparation) = entry.preparation() else {
                return;
            };
            let Ok(controller) = runtime.connection_media_controller(&id) else {
                return;
            };
            let bindings = controller.active_bindings();
            let Some(binding) = bindings
                .iter()
                .find(|b| b.negotiated.requested.medium == Medium::Audio)
            else {
                return;
            };
            let MediaFormat::Encoded { clock_rate_hz, .. } = &binding.negotiated.format else {
                return;
            };
            let rate = *clock_rate_hz;
            let logical = binding.negotiated.requested.logical_id.clone();
            let start = tokio::time::Instant::now();
            // Not a retry: each tick sends the next silence frame of a probe
            // whose timestamps follow this clock, for at most `until`.
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased;
                    _=runtime.stop.cancelled()=>return,
                    _=physical.cancelled()=>return,
                    _=tick.tick()=>{}
                }
                if tokio::time::Instant::now() >= until {
                    return;
                }
                // A different audience commit may invalidate old IO stamps
                // without consuming this independent closed preparation. Keep
                // its bounded owner available to obtain fresh actual output.
                // The local writer independently rechecks the exact raw group,
                // port and current permission; consumed preparations fail shut.
                if preparation.has_duplex_io() {
                    continue;
                }
                // Actual writer completion, separately from this enqueue, mints
                // the output stamp. Missing/contended/current-denied IO remains
                // unready; it cannot steal the original call's speaking route.
                let timestamp = (start.elapsed().as_micros() * u128::from(rate) / 1_000_000) as u32;
                let _ = controller.try_queue_local_silence(
                    &logical,
                    LocalAudioPurpose::EndpointPreparation {
                        operation_id: entry.origin.offer_record_id().into(),
                    },
                    timestamp,
                );
            }
        });
    }
}

#[cfg(test)]
mod tests;
