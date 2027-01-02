//! Nobody can say what a command did. The person can still hang up: their
//! connection ends, and nobody hears them any more.
use super::*;

const CHOICE: &str = "choice-that-is-lost";

/// Ask, and read up to the last word on it: a state, or the code of a refusal.
async fn ask(
    client: &mut CanonicalClient,
    kind: &str,
    payload: Value,
    scope: CommandScope,
) -> String {
    let request = client.send_value(kind, payload, scope).await.unwrap();
    let until = Instant::now() + Duration::from_secs(8);
    while Instant::now() < until {
        let frame = receive_control(client).await.unwrap();
        if frame.scope(rvoip_uctp::v2::Scope::Reply) != Some(request.as_str()) {
            continue;
        }
        let body = &frame.original()["payload"];
        match frame.kind() {
            "error" => return format!("refused {}", body["code"]),
            "operation.updated" => match body["state"].as_str().unwrap() {
                "accepted" | "preparing" | "ready" | "committing" => {}
                state => return state.to_owned(),
            },
            other => panic!("{other}: {body}"),
        }
    }
    panic!("{kind} has no last word")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_hangs_up_after_a_command_whose_outcome_is_unknown() {
    let host = Host::start("EdDSA").await;
    let mut call = negotiate_call_for(&host, &[], &["connection.update"]).await;
    activate_call(&mut call).await;
    let (cid, reader) = (call.cid.clone(), host.owner.clone());
    assert!(hears(&mut call.remote, &mut call.old).await, "before");
    assert!(hears(&mut call.old, &mut call.remote).await, "before");
    let _lost = host
        .server()
        .service
        .lose_selection_result_for_test(&host.peer.identity_id, CHOICE)
        .unwrap();
    let at = |operation: &str, revision: Option<u64>| CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some(operation.into()),
        expected_revision: revision,
    };
    let revision = listening_revision(&reader, &cid, REMOTE).await;
    let choice = json!({"subscriptions":[{"strm_id":"old-voice"}]});
    let client = &mut call.remote.client;
    let told = ask(
        client,
        "stream.subscribe",
        choice,
        at(CHOICE, Some(revision)),
    )
    .await;
    assert_eq!(told, "unknown");
    let state = connection_state(&reader, &cid, REMOTE).await;
    assert_eq!(state.map(|s| s.0).as_deref(), Some("ready"));
    assert!(hears(&mut call.remote, &mut call.old).await, "still there");

    let end = json!({"reason_code":1000,"reason":"finished"});
    let client = &mut call.remote.client;
    let told = ask(client, "connection.end", end, at("hangs-up", None)).await;
    assert_eq!(told, "completed");
    let state = connection_state(&reader, &cid, REMOTE).await;
    assert_eq!(state.map(|s| s.0).as_deref(), Some("retired"));
    assert!(!hears(&mut call.remote, &mut call.old).await, "still heard");
    assert!(!hears(&mut call.old, &mut call.remote).await, "still hears");

    // The other person's own connection was not touched.
    let state = connection_state(&reader, &cid, OLD).await;
    assert_eq!(state.map(|s| s.0).as_deref(), Some("ready"));
    let _ = call.remote.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    host.finish().await;
}
