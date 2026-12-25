//! Whoever invites somebody over a signed connection hears the answer there,
//! also when the answer did not come from an app that got the invitation.
use super::*;

async fn invite(caller: &mut CanonicalClient, call: &Call, sid: &str) -> String {
    let sent = caller
        .request_value(
            "session.invite",
            json!({
                "from":call.source_pid,"to":[call.peer_pid],"medium":"voice",
                "intent":"conference","capabilities_offer":{"audio":["g.711-mu"]}
            }),
            CommandScope {
                conversation_id: Some(call.cid.clone()),
                session_id: Some(sid.into()),
                operation_id: Some(format!("{sid}-invite")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    sent.ack().unwrap();
    sent.request_id
}

async fn hears(caller: &mut CanonicalClient, sid: &str, request: &str, payload: &Value) {
    let answer = control(caller).await;
    let wire = answer.original();
    let accepted = payload.get("capabilities_answer").is_some();
    let kind = if accepted {
        "session.accept"
    } else {
        "session.reject"
    };
    assert_eq!(answer.kind(), kind, "{wire:?}");
    assert_eq!(wire["in_reply_to"], request);
    assert_eq!(wire["operation_id"], format!("{sid}-invite"));
    assert_eq!(wire["sid"], sid);
    assert_eq!(&wire["payload"], payload);
}

/// Nothing but background hints came before the reply to this request.
async fn silent(client: &mut CanonicalClient) {
    let request = client.keepalive().await.unwrap();
    let reply = control(client).await;
    assert_eq!(reply.kind(), "ack", "{:?}", reply.original());
    assert_eq!(reply.original()["in_reply_to"], request);
}

#[tokio::test]
async fn an_answer_over_http_reaches_the_app_that_invited() {
    let f = start(30).await;
    let token = peer_token(&f);
    let call = accepted_call(&f, &token).await;
    // The invited person has no app connected anywhere.
    let mut peer = CanonicalHttpClient::open(http_as(&f, &token))
        .await
        .unwrap();
    let mut caller = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut other = CanonicalClient::open(f.client.clone()).await.unwrap();
    let capabilities = json!({"audio":["g.711-mu"]});
    for (sid, action, payload) in [
        (
            "answered-yes",
            Action::Accept {
                capabilities: capabilities.clone(),
            },
            json!({"by":call.peer_pid,"capabilities_answer":capabilities}),
        ),
        (
            "answered-no",
            Action::Reject {
                reason_code: 603,
                reason: "not now".into(),
            },
            json!({"by":call.peer_pid,"reason_code":603,"reason":"not now"}),
        ),
    ] {
        let request = invite(&mut caller, &call, sid).await;
        let answer = Request {
            operation_id: format!("{sid}-answer"),
            conversation_id: call.cid.clone(),
            session_id: sid.into(),
            by_participant: None,
            expected_revision: Some(0),
            action,
        };
        peer.session_command(answer.clone()).await.unwrap();
        hears(&mut caller, sid, &request, &payload).await;
        // The same answer again is no news, and only the inviting app hears it.
        peer.session_command(answer).await.unwrap();
        silent(&mut caller).await;
        silent(&mut other).await;
        // Whoever asks again gets the recorded answer for the new request.
        let request = invite(&mut caller, &call, sid).await;
        hears(&mut caller, sid, &request, &payload).await;
        silent(&mut caller).await;
    }
    caller.close();
    other.close();
    f.server.shutdown().await.unwrap();
}
