//! Calls and phone legs: the status of one, and the caller's own statement
//! that one is over. This test server has no provider and no telephone
//! route, so no call exists here: every function is checked on what the
//! server answers for a call that is not there, for a caller without the
//! right and for wrong input, each against the same request over HTTP.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_calls_functions_match_http() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-call-room", &["peer"]).await;
    let release = json!({"attestation":"the caller hung up","call_over":true});
    for (status, free, field, id, status_op, release_op) in [
        ("Conversation.calls.status", "Conversation.calls.release", "call_id", "call_none", "call_status", "call_release"),
        (
            "Conversation.phone_legs.status",
            "Conversation.phone_legs.release",
            "sip_leg_id",
            "sip_none",
            "sip_status",
            "sip_release",
        ),
    ] {
        for who in ["member", "narrow", "outsider"] {
            s.refused_as_http(
                who,
                status,
                json!({"conversation_id":cid,field:id}),
                json!({"op":status_op,"conversation_id":cid,field:id}),
                "forbidden",
            )
            .await;
            let operation_id = format!("py-{release_op}-{who}");
            let refusal = s
                .refused_as_http(
                    who,
                    free,
                    json!({"conversation_id":cid,"operation_id":operation_id,field:id,"release":release}),
                    json!({"op":release_op,"request_id":operation_id,"conversation_id":cid,field:id,"release":release}),
                    "forbidden",
                )
                .await;
            assert_eq!(refusal.certainty, "refused");
        }
        s.not_sent(status, json!({"conversation_id":cid,field:""})).await;
        s.not_sent(
            free,
            json!({"conversation_id":cid,"operation_id":"py-release-wrong",field:id,"release":{"call_over":true}}),
        )
        .await;
        s.not_sent(
            free,
            json!({"conversation_id":cid,"operation_id":"py-release-wrong",field:id,"release":{"attestation":"x","call_over":"yes"}}),
        )
        .await;
    }
    s.finish(&[
        "Conversation.calls.status",
        "Conversation.calls.release",
        "Conversation.phone_legs.status",
        "Conversation.phone_legs.release",
    ])
    .await;
}
