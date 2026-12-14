//! C1's neutral preparation probe: host-generated silence on the
//! replacement's negotiated audio binding while the endpoint has shown no
//! duplex media and no real remote audio arrived. It is a media stream on a
//! 20 ms sample clock, switched on and off by C1's events; it re-asks
//! nothing, and preparation never waits on it.
// Wired when the replace media path is assembled (RvoipReplaceMedia).
#![cfg_attr(not(test), allow(dead_code))]
use rvoip_core::staged_streams::local_audio::LocalAudioPurpose;
use rvoip_core::staged_streams::StreamController;
use rvoip_core::stream_lifecycle::{MediaFormat, Medium};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const QUANTUM: Duration = Duration::from_millis(20);

/// Samples per 20 ms frame, if the rate has an exact 20 ms quantum.
pub(crate) fn samples_per_frame(rate: u32) -> Option<u32> {
    (rate != 0 && rate.is_multiple_of(50)).then_some(rate / 50)
}

/// Sends silence until `stop`. Missed frames stay gaps; the RTP timestamp
/// follows the real clock and wraps.
pub(crate) async fn silence(
    controller: Arc<StreamController>,
    operation: String,
    stop: CancellationToken,
) {
    let Some(binding) = controller
        .active_bindings()
        .into_iter()
        .find(|b| b.negotiated.requested.medium == Medium::Audio)
    else {
        return;
    };
    let MediaFormat::Encoded { clock_rate_hz, .. } = &binding.negotiated.format else {
        return;
    };
    let Some(samples) = samples_per_frame(*clock_rate_hz) else {
        return;
    };
    let logical = binding.negotiated.requested.logical_id.clone();
    let mut clock = tokio::time::interval(QUANTUM);
    clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let start = tokio::time::Instant::now();
    loop {
        tokio::select! { biased;
            _ = stop.cancelled() => return,
            tick = clock.tick() => {
                let slot = tick.duration_since(start).as_nanos() / QUANTUM.as_nanos();
                let _ = controller.try_queue_local_silence(
                    &logical,
                    LocalAudioPurpose::EndpointPreparation { operation_id: operation.clone() },
                    (slot as u64).wrapping_mul(u64::from(samples)) as u32,
                );
            }
        }
    }
}
