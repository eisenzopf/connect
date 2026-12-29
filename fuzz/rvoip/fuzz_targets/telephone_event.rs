#![no_main]
//! RFC 4733 key tone payloads at any clock rate.
use libfuzzer_sys::fuzz_target;
use rvoip_rtp_core::telephone_event::decode_telephone_event_payload_at_clock_rate;

fuzz_target!(|data: &[u8]| {
    if data.len() < 4 || data.len() > 1500 {
        return;
    }
    let rate = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
    if let Some(frame) = decode_telephone_event_payload_at_clock_rate(&data[4..], rate) {
        assert!(rate != 0 && data.len() == 8);
        assert_eq!(frame.event, data[4]);
    }
});
