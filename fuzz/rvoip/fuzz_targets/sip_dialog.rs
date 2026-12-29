#![no_main]
//! Dialog state from untrusted messages: the input is a request and a
//! response separated by one 0xFF byte. Creating a dialog from them, as
//! caller and as callee, and feeding it further requests must never panic.
use libfuzzer_sys::fuzz_target;
use rvoip_sip_core::{parse_message, Message};
use rvoip_sip_dialog::dialog::Dialog;

fuzz_target!(|data: &[u8]| {
    if data.len() > 16_384 {
        return;
    }
    let mut parts = data.split(|byte| *byte == 0xFF);
    let (Some(first), Some(second)) = (parts.next(), parts.next()) else {
        return;
    };
    let (Ok(Message::Request(request)), Ok(Message::Response(response))) =
        (parse_message(first), parse_message(second))
    else {
        return;
    };
    for initiator in [true, false] {
        let made = Dialog::from_2xx_response(&request, &response, initiator)
            .or_else(|| Dialog::from_provisional_response(&request, &response, initiator));
        let Some(mut dialog) = made else {
            continue;
        };
        let _ = dialog.update_from_2xx(&response);
        let _ = dialog.update_remote_sequence(&request);
        let _ = dialog.dialog_id_tuple();
        for later in parts.clone().take(4) {
            if let Ok(Message::Request(next)) = parse_message(later) {
                let _ = dialog.update_remote_sequence(&next);
            }
        }
        dialog.terminate();
        assert!(dialog.is_terminated());
    }
});
