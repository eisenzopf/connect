#![no_main]
//! Signed protocol envelope: any bytes may be refused, none may panic, and an
//! accepted envelope must be accepted again from its own retained original.
use libfuzzer_sys::fuzz_target;
use rvoip_uctp::v2::Envelope;

fuzz_target!(|data: &[u8]| {
    let Ok(envelope) = Envelope::parse(data) else {
        return;
    };
    let again = serde_json::to_vec(envelope.original()).expect("original is JSON");
    let second = Envelope::parse(&again).expect("an accepted envelope parses again");
    assert_eq!(envelope.kind(), second.kind());
    assert_eq!(envelope.original(), second.original());
});
