#![no_main]
//! A SIP message the parser accepts must serialize to bytes the parser
//! accepts again, and the second serialization must equal the first.
use libfuzzer_sys::fuzz_target;
use rvoip_sip_core::parse_message;

fuzz_target!(|data: &[u8]| {
    if data.len() > 16_384 {
        return;
    }
    let Ok(message) = parse_message(data) else {
        return;
    };
    let bytes = message.to_bytes();
    let again = parse_message(&bytes).expect("a serialized message parses again");
    assert_eq!(bytes, again.to_bytes(), "serialization is not stable");
});
