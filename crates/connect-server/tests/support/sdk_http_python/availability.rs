//! Availability: say whether one can be reached, and read it of somebody.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_availability_functions_match_http() {
    let mut s = Stage::start().await;
    let me = s.identities["member"].clone();
    let peer = s.identities["peer"].clone();
    let until = chrono::Utc::now().timestamp() + 300;
    let set = |id: &str, state: &str| {
        (
            json!({"operation_id":id,"input":{"state":state,"expires_at":until}}),
            json!({"op":"availability_set","request_id":id,"state":state,"preferred_route":null,"expires_at":until}),
        )
    };
    let get = |identity: &str| json!({"op":"availability_get","identity_id":identity});

    // set
    let (arguments, _) = set("py-available", "available");
    let stored = s
        .call("member", "Client.availability.set", arguments.clone())
        .await
        .unwrap();
    assert_eq!(
        (stored["identity_id"].as_str(), stored["state"].as_str(), stored["expires_at"].as_i64()),
        (Some(me.as_str()), Some("available"), Some(until))
    );
    assert_eq!(s.http("peer", get(&me)).await.unwrap()["data"], stored);
    assert_eq!(
        s.call("member", "Client.availability.set", arguments).await.unwrap(),
        stored
    );
    let (changed, operation) = set("py-available", "unavailable");
    s.refused_as_http("member", "Client.availability.set", changed, operation, "idempotency-conflict")
        .await;
    assert_eq!(s.http("peer", get(&me)).await.unwrap()["data"], stored);
    let (arguments, operation) = set("py-available-narrow", "unavailable");
    let refusal = s
        .refused_as_http("narrow", "Client.availability.set", arguments, operation, "forbidden")
        .await;
    assert_eq!(refusal.kind, "authentication");
    // A state the server does not know is refused before anything is sent.
    let (arguments, _) = set("py-available-wrong", "asleep");
    s.not_sent("Client.availability.set", arguments).await;
    let (mut arguments, _) = set("py-available-wrong", "available");
    arguments["input"]["until"] = json!(1);
    s.not_sent("Client.availability.set", arguments).await;
    assert_eq!(s.http("peer", get(&me)).await.unwrap()["data"], stored);

    // get
    s.reads_as_http(
        "peer",
        "Client.availability.get",
        json!({"identity_id":me}),
        get(&me),
        "availability",
    )
    .await;
    s.reads_as_http(
        "member",
        "Client.availability.get",
        json!({"identity_id":peer}),
        get(&peer),
        "availability",
    )
    .await;
    s.refused_as_http(
        "narrow",
        "Client.availability.get",
        json!({"identity_id":peer}),
        get(&peer),
        "forbidden",
    )
    .await;
    s.refused_as_http(
        "member",
        "Client.availability.get",
        json!({"identity_id":"idn_nobody"}),
        get("idn_nobody"),
        "not-found",
    )
    .await;
    s.not_sent("Client.availability.get", json!({"identity_id":""})).await;
    s.finish(&["Client.availability.set", "Client.availability.get"]).await;
}
