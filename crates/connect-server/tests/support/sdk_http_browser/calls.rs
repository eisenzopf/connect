//! Calls and phone legs: read what became of one, and release one that a
//! restored copy holds. The run's server starts on such a copy, because only
//! there a release succeeds.
use super::*;
#[path = "../copied_calls.rs"]
mod copied_calls;
use std::sync::{Arc, Mutex};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_calls_functions_match_http() {
    let held = Arc::new(Mutex::new(None));
    let stage = Stage::start_on(Some(Box::new({
        let held = held.clone();
        move |stopped| {
            Box::pin(async move {
                let scene = copied_calls::hold_legs_and_calls_on_a_copy(
                    stopped.config.clone(),
                    copied_calls::People {
                        member: &stopped.owner.credential,
                        peer: &stopped.peer.identity_id,
                        operator: stopped.administrator,
                    },
                    // A release can be shown once: one leg and one call for
                    // each transport.
                    2,
                )
                .await;
                *held.lock().unwrap() = Some(scene);
            })
        }
    })))
    .await;
    let held = held.lock().unwrap().take().unwrap();
    stage
        .group(
            "calls",
            &[
                "Conversation.calls.status",
                "Conversation.phoneLegs.status",
                "Conversation.calls.release",
                "Conversation.phoneLegs.release",
            ],
            // A release is a statement about a call of a stopped original:
            // the Store asks for these two rights besides the operation's own.
            &[
                "call_status",
                "call_release",
                "sip_status",
                "sip_release",
                "operation.reconcile",
                "operation.observe",
            ],
            json!({
                "webtransport": scene(&held[0]),
                "wss-webrtc": scene(&held[1]),
                // The owner under a sign-in that has the two release operations
                // but not the two rights the Store asks of whoever releases
                // ("history" is what every application sign-in of a page has).
                "callers": {"unentitled": ["history", "call_status", "call_release", "sip_status", "sip_release"]},
            }),
        )
        .await;
    stage.close().await;
}

fn scene(held: &copied_calls::Held) -> Value {
    json!({
        "conversation": held.conversation_id,
        "call": held.call_id,
        "leg": held.sip_leg_id,
    })
}
