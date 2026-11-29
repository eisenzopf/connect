//! Repeating 8 kHz PCMU markers and an independent G.711 decoder for public transport tests.
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};

// Independent G.711 decoder: do not count upstream packet parsing alone as
// decoded output. Both signs of the injected square wave must survive mixing.
fn decode_ulaw(byte: u8) -> i32 {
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
    let pcm = frame
        .rtp
        .payload
        .iter()
        .map(|b| decode_ulaw(*b))
        .collect::<Vec<_>>();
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
