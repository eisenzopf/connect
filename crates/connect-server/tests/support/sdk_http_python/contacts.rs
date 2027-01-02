//! Contacts: pair with a person, read the state, revoke.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_contacts_functions_match_http() {
    let mut s = Stage::start().await;
    let peer = s.identities["peer"].clone();
    let me = s.identities["member"].clone();
    let until = chrono::Utc::now().timestamp() + 300;
    let state = |identity: &str| json!({"op":"contact_state","peer_identity_id":identity});
    let start = |id: &str, until: i64| {
        (
            json!({"operation_id":id,"peer_identity_id":peer,"expires_at":until}),
            json!({"op":"contact_pairing_start","request_id":id,"peer_identity_id":peer,"expires_at":until}),
        )
    };

    // start_pairing
    let (arguments, operation) = start("py-pair-narrow", until);
    s.refused_as_http("narrow", "Client.contacts.start_pairing", arguments, operation, "forbidden")
        .await;
    let (arguments, _) = start("py-pair", until);
    let pending = s
        .call("member", "Client.contacts.start_pairing", arguments.clone())
        .await
        .unwrap();
    let pairing = pending["id"].as_str().unwrap().to_owned();
    let challenge = pending["challenge"].as_str().unwrap().to_owned();
    assert_eq!(
        (pending["state"].as_str(), pending["peer_identity_id"].as_str(), pending["owner_identity_id"].as_str()),
        (Some("pending"), Some(peer.as_str()), Some(me.as_str()))
    );
    let seen = s.http("member", state(&peer)).await.unwrap()["data"].clone();
    assert_eq!(
        (seen["ownership"].as_str(), seen["pairing_id"].as_str()),
        (Some("pending"), Some(pairing.as_str()))
    );
    assert_eq!(
        s.call("member", "Client.contacts.start_pairing", arguments).await.unwrap()["id"],
        pairing.as_str(),
        "an exact repeat starts no second pairing"
    );
    let (changed, operation) = start("py-pair", until + 1);
    s.refused_as_http("member", "Client.contacts.start_pairing", changed, operation, "conflict")
        .await;
    let (mut wrong, _) = start("py-pair-wrong", until);
    wrong["expires_at"] = json!("soon");
    s.not_sent("Client.contacts.start_pairing", wrong).await;

    // state
    s.reads_as_http(
        "member",
        "Client.contacts.state",
        json!({"peer_identity_id":peer}),
        state(&peer),
        "contact",
    )
    .await;
    s.refused_as_http(
        "narrow",
        "Client.contacts.state",
        json!({"peer_identity_id":peer}),
        state(&peer),
        "forbidden",
    )
    .await;
    s.not_sent("Client.contacts.state", json!({"peer_identity_id":7})).await;

    // complete_pairing: only the invited person, with the one-use challenge
    let complete = |id: &str, challenge: &str| {
        (
            json!({"operation_id":id,"pairing_id":pairing,"challenge":challenge}),
            json!({"op":"contact_pairing_complete","request_id":id,"pairing_id":pairing,"challenge":challenge}),
        )
    };
    let (arguments, operation) = complete("py-complete-narrow", &challenge);
    let refusal = s
        .refused_as_http("narrow", "Client.contacts.complete_pairing", arguments, operation, "forbidden")
        .await;
    assert!(!refusal.text.contains(&challenge), "a challenge never enters an error text");
    let (arguments, _) = complete("py-complete", &challenge);
    let verified = s
        .call("peer", "Client.contacts.complete_pairing", arguments.clone())
        .await
        .unwrap();
    assert_eq!(
        (verified["state"].as_str(), verified["id"].as_str()),
        (Some("verified_native"), Some(pairing.as_str()))
    );
    assert_eq!(
        s.http("member", state(&peer)).await.unwrap()["data"]["ownership"],
        "verified_native"
    );
    assert_eq!(
        s.call("peer", "Client.contacts.complete_pairing", arguments).await.unwrap(),
        verified
    );
    let (changed, operation) = complete("py-complete", "another-challenge");
    s.refused_as_http("peer", "Client.contacts.complete_pairing", changed, operation, "conflict")
        .await;
    let (mut wrong, _) = complete("py-complete-wrong", &challenge);
    wrong["challenge"] = json!("");
    s.not_sent("Client.contacts.complete_pairing", wrong).await;

    // revoke_pairing
    let revoke = |id: &str, pairing: &str| {
        (
            json!({"operation_id":id,"pairing_id":pairing}),
            json!({"op":"contact_pairing_revoke","request_id":id,"pairing_id":pairing}),
        )
    };
    let (arguments, operation) = revoke("py-revoke-narrow", &pairing);
    s.refused_as_http("narrow", "Client.contacts.revoke_pairing", arguments, operation, "forbidden")
        .await;
    let (arguments, operation) = revoke("py-revoke-none", "pair_none");
    s.refused_as_http("member", "Client.contacts.revoke_pairing", arguments, operation, "forbidden")
        .await;
    let (arguments, _) = revoke("py-revoke", &pairing);
    let revoked = s
        .call("member", "Client.contacts.revoke_pairing", arguments.clone())
        .await
        .unwrap();
    assert_eq!(revoked["state"], "revoked");
    assert_eq!(s.http("member", state(&peer)).await.unwrap()["data"]["ownership"], "revoked");
    assert_eq!(
        s.call("member", "Client.contacts.revoke_pairing", arguments).await.unwrap(),
        revoked
    );
    let (changed, operation) = revoke("py-revoke", "pair_none");
    // The server looks for the pairing before it compares the repeat: the
    // same refusal over HTTP and through the function.
    s.refused_as_http("member", "Client.contacts.revoke_pairing", changed, operation, "forbidden")
        .await;
    let (mut wrong, _) = revoke("py-revoke-wrong", &pairing);
    wrong["pairing_id"] = json!(null);
    s.not_sent("Client.contacts.revoke_pairing", wrong).await;
    s.finish(&[
        "Client.contacts.start_pairing",
        "Client.contacts.complete_pairing",
        "Client.contacts.revoke_pairing",
        "Client.contacts.state",
    ])
    .await;
}
