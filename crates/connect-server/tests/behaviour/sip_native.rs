//! DTMF, consultation, transfer and media continuity on a phone call, with
//! the caller's own native audio Connection beside the phone leg. Public
//! client, provisioning and a real SIP phone only; no SQL.
//!
//! Connect-to-phone DTMF uses RFC 4733: the rvoip StreamPeer phone forwards a
//! SIP INFO to its session layer without answering it (501 after the
//! transaction times out), so INFO delivery correctly settles `unknown`
//! against this peer. That is a property of the test peer, not of Connect.

use crate::sip_phone::{Line, Phone, INVITE, NATIVE};
use rvoip_uctp::v2::payloads::OperationState;
use std::time::Duration;

#[tokio::test]
async fn dtmf_crosses_an_outbound_call_both_ways_beside_a_native_audio_connection() {
    let mut phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    let call = phone.next_answered().await;
    assert_eq!(line.settled(INVITE).await, OperationState::Completed);
    line.native_audio().await;
    // Connect to the phone.
    let sent = line
        .client
        .send_native_dtmf(
            line.scope(Some(NATIVE), "behaviour-dtmf-out"),
            "58#",
            100,
            "rfc4733",
        )
        .await
        .unwrap();
    assert_ne!(sent.state, OperationState::Failed);
    let mut heard = String::new();
    while heard.len() < 3 {
        match tokio::time::timeout(Duration::from_secs(10), phone.next_digit()).await {
            Ok(Some(digit)) => heard.push(digit),
            _ => break,
        }
    }
    assert_eq!(heard, "58#");
    assert_eq!(
        line.settled("behaviour-dtmf-out").await,
        OperationState::Completed
    );
    // The phone to Connect.
    call.send_dtmf('7').await.unwrap();
    let end = tokio::time::Instant::now() + Duration::from_secs(10);
    let received = loop {
        let frame = tokio::time::timeout_at(end, line.client.receive())
            .await
            .expect("the phone's digit reaches the caller")
            .unwrap();
        if frame.kind() == "dtmf.received" {
            break frame;
        }
    };
    assert!(
        received.original()["payload"].to_string().contains('7'),
        "{:?}",
        received.original()
    );
    let _ = call.hangup().await;
    line.shutdown().await;
}
