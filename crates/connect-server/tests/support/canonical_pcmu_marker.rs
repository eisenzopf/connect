//! Repeating 8 kHz PCMU markers and an independent G.711 decoder for public transport tests.
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};

// Independent G.711 decoder: do not count upstream packet parsing alone as
// decoded output. Both signs of the injected square wave must survive mixing.
pub(crate) fn decode_ulaw(byte: u8) -> i32 {
    let value = !byte;
    let magnitude = (((value & 15) as i32 * 8 + 132) << ((value >> 4) & 7)) - 132;
    if value & 128 != 0 {
        -magnitude
    } else {
        magnitude
    }
}
pub(crate) fn tone_packet(source: u16, seq: u32, period: usize) -> Vec<u8> {
    let payload = (0..160)
        .map(|n| if n % period < period / 2 { 0x80 } else { 0x00 })
        .collect::<Vec<_>>();
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: source,
        seq,
        rtp: RtpMediaPayload {
            payload: payload.into(),
            payload_type: 0,
            sequence_number: seq as u16,
            timestamp: seq * 160,
            ssrc: 0x4736_0049,
        },
    })
    .unwrap()
    .to_vec()
}
pub(crate) fn tone_decoded(bytes: &[u8], target: u16, period: usize) -> bool {
    let frame = unpack_rtp_datagram(bytes).unwrap();
    assert_eq!(frame.stream_local_id, target);
    assert_eq!(frame.rtp.payload_type, 0);
    payload_has_tone(&frame.rtp.payload, period)
}
pub(crate) fn payload_has_tone(payload: &[u8], period: usize) -> bool {
    let pcm = payload.iter().map(|b| decode_ulaw(*b)).collect::<Vec<_>>();
    decoded_has_tone(&pcm, period)
}

pub(crate) fn pcma_payload_has_tone(payload: &[u8], period: usize) -> bool {
    let pcm = payload
        .iter()
        .map(|byte| {
            let sample = *byte ^ 0x55;
            let segment = (sample >> 4) & 7;
            let quantized = i32::from(sample & 15) << 4;
            let magnitude = match segment {
                0 => quantized + 8,
                _ => (quantized + 264) << (segment - 1),
            };
            if sample & 0x80 == 0 {
                -magnitude
            } else {
                magnitude
            }
        })
        .collect::<Vec<_>>();
    decoded_has_tone(&pcm, period)
}

fn decoded_has_tone(pcm: &[i32], period: usize) -> bool {
    let energetic = pcm
        .iter()
        .filter(|sample| sample.abs() > 500)
        .copied()
        .collect::<Vec<_>>();
    let changes = energetic
        .windows(2)
        .filter(|p| p[0].is_positive() != p[1].is_positive())
        .count();
    let rate = changes as f64 / energetic.len().max(1) as f64;
    let expected = 2.0 / period as f64;
    pcm.iter().any(|s| *s > 1000)
        && pcm.iter().any(|s| *s < -1000)
        && energetic.len() as f64 >= pcm.len() as f64 * 0.85
        && rate >= expected * 0.8
        && rate <= expected * 1.2
}

#[test]
fn captured_marker_rejects_another_frequency_and_silence() {
    for period in [16, 8, 32] {
        let bytes = tone_packet(7, 8000, period);
        for requested in [16, 8, 32] {
            assert_eq!(tone_decoded(&bytes, 7, requested), requested == period);
        }
        let mut silent = unpack_rtp_datagram(&bytes).unwrap();
        silent.rtp.payload = vec![0xff; 160].into();
        assert!(!tone_decoded(
            &pack_rtp_datagram(&silent).unwrap(),
            7,
            period
        ));
    }
}

#[test]
fn alaw_transport_markers_reject_the_other_speakers_and_both_silences() {
    for period in [4, 8, 32] {
        let frame =
            std::array::from_fn::<u8, 160, _>(
                |i| if i % period < period / 2 { 0xaa } else { 0x2a },
            );
        for requested in [4, 8, 32] {
            assert_eq!(
                pcma_payload_has_tone(&frame, requested),
                requested == period
            );
        }
        assert!(!pcma_payload_has_tone(&[0xd5; 160], period));
        assert!(!pcma_payload_has_tone(&[0x55; 160], period));
    }
}
