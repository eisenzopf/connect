//! Directory: who an address is and what it can take, where a participant
//! can be reached, what a Session has seen, and how the server is.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_directory_functions_match_http() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-directory-room", &["peer"]).await;
    let snapshot = s
        .http("member", json!({"op":"membership_snapshot","conversation_id":cid}))
        .await
        .unwrap();
    let peer_participant = snapshot["data"]["participants"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["identity_id"] == s.identities["peer"].as_str())
        .unwrap()["participant_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let friend = s.f.server.store.create_identity("py-friend").unwrap();
    let address = "connect:py-friend@local";

    // resolve
    let resolve = |address: &str| (json!({"address":address}), json!({"op":"resolve","address":address}));
    let (arguments, operation) = resolve(address);
    let found = s
        .reads_as_http("member", "Client.resolve", arguments, operation, "identity")
        .await;
    assert_eq!(found["id"], friend.id.as_str());
    let (arguments, operation) = resolve(address);
    s.refused_as_http("narrow", "Client.resolve", arguments, operation, "forbidden").await;
    let (arguments, operation) = resolve("connect:py-nobody@local");
    s.refused_as_http("member", "Client.resolve", arguments, operation, "forbidden").await;
    let (arguments, operation) = resolve("py-friend");
    s.refused_as_http("member", "Client.resolve", arguments, operation, "invalid-request").await;
    s.not_sent("Client.resolve", json!({"address":7})).await;

    // capabilities_of
    let capabilities = |address: &str, room: Option<&str>| {
        (
            json!({"address":address,"conversation_id":room}),
            json!({"op":"capabilities","address":address,"conversation_id":room}),
        )
    };
    let (arguments, operation) = capabilities(address, None);
    s.reads_as_http("member", "Client.capabilities_of", arguments, operation, "capabilities")
        .await;
    // Inside a conversation the answer is given only about one of its members.
    let mut with_friend = CreateRequest::persistent(vec![friend.id.clone()]);
    with_friend.tenant_id = Some("tnt_default".to_owned());
    let shared = s
        .control("member")
        .await
        .create_conversation("python-directory-friend", with_friend)
        .await
        .unwrap()
        .id;
    let (arguments, operation) = capabilities(address, Some(&shared));
    let inside = s
        .reads_as_http("member", "Client.capabilities_of", arguments, operation, "capabilities")
        .await;
    assert_eq!(inside["conversation_id"], shared.as_str());
    let (arguments, operation) = capabilities(address, Some(&cid));
    s.refused_as_http("member", "Client.capabilities_of", arguments, operation, "forbidden")
        .await;
    let (arguments, operation) = capabilities(address, None);
    s.refused_as_http("narrow", "Client.capabilities_of", arguments, operation, "forbidden")
        .await;
    let (arguments, operation) = capabilities("connect:py-nobody@local", None);
    s.refused_as_http("member", "Client.capabilities_of", arguments, operation, "forbidden")
        .await;
    s.not_sent("Client.capabilities_of", json!({"address":address,"conversation_id":""})).await;

    // health
    s.reads_as_http("member", "Client.health", json!({}), json!({"op":"health"}), "health")
        .await;
    s.refused_as_http("narrow", "Client.health", json!({}), json!({"op":"health"}), "forbidden")
        .await;
    s.not_sent("Client.health", json!({"no_options":true})).await;

    // provider_status
    let status = json!({"op":"provider_status","conversation_id":cid});
    let providers = s
        .reads_as_http(
            "member",
            "Conversation.provider_status",
            json!({"conversation_id":cid}),
            status.clone(),
            "provider_status",
        )
        .await;
    assert_eq!(providers["deliveries"], json!([]));
    for who in ["narrow", "outsider"] {
        s.refused_as_http(who, "Conversation.provider_status", json!({"conversation_id":cid}), status.clone(), "forbidden")
            .await;
    }
    s.not_sent("Conversation.provider_status", json!({"conversation_id":cid,"no_options":true}))
        .await;

    // browser_binding: this server has no browser voice, and says so the
    // same way on both paths; a positive answer needs a configured browser
    // listener, which this test server does not have.
    for (arguments, operation) in [
        (json!({"input":{}}), json!({"op":"browser_binding"})),
        (json!({"input":{"conversation_id":cid}}), json!({"op":"browser_binding","conversation_id":cid})),
    ] {
        let refusal = s
            .refused_as_http("member", "Client.browser_binding", arguments, operation, "unsupported-operation")
            .await;
        assert_eq!(refusal.kind, "unsupported");
    }
    s.refused_as_http(
        "narrow",
        "Client.browser_binding",
        json!({"input":{}}),
        json!({"op":"browser_binding"}),
        "forbidden",
    )
    .await;
    s.not_sent("Client.browser_binding", json!({"input":{"session_id":""}})).await;
    s.not_sent("Client.browser_binding", json!({"input":{"room":cid}})).await;

    // Participant.route
    let route = |participant: &str, failover: &str| {
        let input = json!({"purpose":"session","direction":"outgoing","media":["audio"],"transports":["quic"],"failover":failover});
        let mut request = input.clone();
        request["conversation_id"] = json!(cid);
        request["participant_id"] = json!(participant);
        request["preferred_device_id"] = Value::Null;
        (
            json!({"conversation_id":cid,"participant_id":participant,"input":input}),
            json!({"op":"participant_route","request":request}),
        )
    };
    let (arguments, operation) = route(&peer_participant, "none");
    let routed = s
        .reads_as_http("member", "Participant.route", arguments, operation, "participant_route")
        .await;
    assert_eq!(routed["participant_id"], peer_participant.as_str());
    let (arguments, operation) = route(&peer_participant, "other_available_device");
    s.reads_as_http("member", "Participant.route", arguments, operation, "participant_route")
        .await;
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = route(&peer_participant, "none");
        s.refused_as_http(who, "Participant.route", arguments, operation, "forbidden").await;
    }
    let (arguments, operation) = route("part_none", "none");
    s.refused_as_http("member", "Participant.route", arguments, operation, "forbidden").await;
    // No failover policy is wrong input: the package never chooses one.
    let (mut wrong, _) = route(&peer_participant, "none");
    wrong["input"].as_object_mut().unwrap().remove("failover");
    s.not_sent("Participant.route", wrong).await;
    let (mut wrong, _) = route(&peer_participant, "none");
    wrong["input"]["failover"] = json!("whatever works");
    s.not_sent("Participant.route", wrong).await;

    // Session.observations: a Session that was just begun
    let session = "ses_py_directory";
    s.control("member")
        .await
        .session_command(connect_protocol::session_control::Request {
            operation_id: "py-directory-session".into(),
            conversation_id: cid.clone(),
            session_id: session.into(),
            by_participant: None,
            expected_revision: None,
            action: connect_protocol::session_control::Action::Invite {
                participants: vec![peer_participant.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    let observations = |session: &str, query: Value| {
        let mut sent = json!({"after":query.get("after").cloned().unwrap_or(Value::Null),"limit":query.get("limit").cloned().unwrap_or(Value::Null)});
        if let Some(wait) = query.get("wait_ms") {
            sent["wait_ms"] = wait.clone();
        }
        (
            json!({"conversation_id":cid,"session_id":session,"query":query}),
            json!({"op":"session_observations","conversation_id":cid,"session_id":session,"query":sent}),
        )
    };
    // The page carries a cursor that the server seals anew for every answer,
    // so the two answers are compared without it.
    let (arguments, operation) = observations(session, json!({"limit":5}));
    let mut page = s.call("member", "Session.observations", arguments).await.unwrap();
    let mut http = s.http("member", operation).await.unwrap();
    assert_eq!(http["kind"], "session_observations");
    let cursor = page["cursor"].as_str().unwrap().to_owned();
    assert!(cursor.len() > 512, "a real cursor is long: {}", cursor.len());
    page.as_object_mut().unwrap().remove("cursor");
    http["data"].as_object_mut().unwrap().remove("cursor");
    assert_eq!(page, http["data"]);
    // The real cursor is taken back as `after`, with a wait of nothing.
    let (arguments, _) = observations(session, json!({"after":cursor,"limit":5,"wait_ms":0}));
    let next = s.call("member", "Session.observations", arguments).await.unwrap();
    assert_eq!(next["conversation_id"], cid.as_str());
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = observations(session, json!({"limit":5}));
        s.refused_as_http(who, "Session.observations", arguments, operation, "forbidden").await;
    }
    let (arguments, operation) = observations("ses_none", json!({"limit":5}));
    s.refused_as_http("member", "Session.observations", arguments, operation, "forbidden").await;
    let (arguments, _) = observations(session, json!({"limit":"five"}));
    s.not_sent("Session.observations", arguments).await;
    s.finish(&[
        "Session.observations",
        "Participant.route",
        "Client.resolve",
        "Client.capabilities_of",
        "Client.browser_binding",
        "Conversation.provider_status",
        "Client.health",
    ])
    .await;
}
