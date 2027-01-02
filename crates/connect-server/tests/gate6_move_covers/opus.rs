//! Copied unchanged from support/canonical_websocket_control/webrtc/opus.rs at b7a35efb, see call.rs.
use super::*;
use ::opus::{Application, Bitrate, Channels, Decoder, Encoder};

pub(super) fn producer(
    peer: &Arc<RvoipPeerConnection>,
    hz: f32,
) -> (CancellationToken, tokio::task::JoinHandle<u64>) {
    let track = peer.local_audio_track().unwrap();
    let ssrc = peer.local_audio_ssrc().unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        let mut encoder = Encoder::new(48000, Channels::Mono, Application::Voip).unwrap();
        encoder.set_bitrate(Bitrate::Bits(32000)).unwrap();
        let mut sequence = u16::MAX - 5;
        let mut sent = 0u64;
        let mut before = tokio::time::Instant::now();
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { biased; _=cancel.cancelled()=>break, _=tick.tick()=>{} }
            let pcm: Vec<i16> = (0..960)
                .map(|n| {
                    let phase = ((sent * 960 + n) as f32 * hz * std::f32::consts::TAU) / 48000.0;
                    (phase.sin() * 12000.0) as i16
                })
                .collect();
            let mut bytes = [0u8; 1276];
            let count = encoder.encode(&pcm, &mut bytes).unwrap();
            assert_eq!(
                ::opus::packet::get_nb_samples(&bytes[..count], 48000).unwrap(),
                960
            );
            let mut packet = rvoip_webrtc::media::opus_rtp_packet_for_ssrc(
                ssrc,
                sequence,
                (sent as u32).wrapping_mul(960),
            );
            packet.payload = bytes[..count].to_vec().into();
            let begun = tokio::time::Instant::now();
            let since = begun - std::mem::replace(&mut before, begun);
            let result = tokio::time::timeout(
                Duration::from_millis(500),
                track.write_rtp_with_extensions(packet, &[]),
            )
            .await;
            let took = begun.elapsed();
            if since.max(took) > Duration::from_millis(100) {
                tracing::warn!(?since, ?took, sent, ssrc, "Synthetic Opus source is late");
            }
            if !matches!(result, Ok(Ok(()))) {
                tracing::warn!(
                    ?result,
                    sent,
                    ssrc,
                    "Synthetic Opus source stopped on its original write result"
                );
                break;
            }
            sequence = sequence.wrapping_add(1);
            sent += 1;
        }
        sent
    });
    (stop, task)
}
