//! Calls and phone legs that exist: a restored copy of an installation holds
//! one phone leg and one provider call that nobody may send any more. There
//! the status reads something, and the statement that it is over succeeds.
//! The scene is the shared `copied_calls.rs`; nothing is dialled.
use super::*;
#[path = "../copied_calls.rs"]
mod copied_calls;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_calls_release_of_a_held_call_matches_http() {
    let mut f = Fixture::with_native_end_scope("EdDSA", 16).await;
    f.config.bind = f.server.address;
    f.config.http_bind = f.server.http_address;
    f.server.shutdown().await.unwrap();
    let held = copied_calls::hold_a_leg_and_a_call_on_a_copy(
        f.config.clone(),
        copied_calls::People {
            member: &f.admin,
            peer: &f.peer.identity_id,
            operator: &f.admin,
        },
    )
    .await;
    f.server = RunningCanonicalServer::start(f.config.clone()).await.unwrap();
    let root = f.server.store.authenticate(&f.admin).unwrap().identity_id;
    // `operator` is a member with the rights to settle what a copy holds;
    // `peer` is a member with an ordinary sign-in.
    // `releaser` is a member who may use the release operations and may NOT
    // settle what a copy holds (no operation.reconcile, no operation.observe).
    let peer = f.peer.identity_id.clone();
    let only_release = Scope {
        operations: ["call_status", "call_release", "sip_status", "sip_release"].map(String::from).to_vec(),
        recipients: vec![],
    };
    let mut s = Stage::on(
        f,
        vec![("operator", root, Scope::operator()), ("releaser", peer, only_release)],
        &[],
    )
    .await;
    let cid = held.conversation_id.clone();
    let release = json!({"attestation":"the line is dead, checked by hand","original_stopped":true,"call_over":true});
    for (status, free, field, id, status_op, release_op, kind) in [
        ("Conversation.calls.status", "Conversation.calls.release", "call_id", &held.call_id, "call_status", "call_release", "call"),
        (
            "Conversation.phone_legs.status",
            "Conversation.phone_legs.release",
            "sip_leg_id",
            &held.sip_leg_id,
            "sip_status",
            "sip_release",
            "sip_leg",
        ),
    ] {
        // status: what the copy holds, for both members.
        for who in ["operator", "peer"] {
            let read = s
                .reads_as_http(
                    who,
                    status,
                    json!({"conversation_id":cid,field:id}),
                    json!({"op":status_op,"conversation_id":cid,field:id}),
                    kind,
                )
                .await;
            assert_eq!((read["id"].as_str(), read["state"].as_str(), read["custody"].as_str()), (Some(id.as_str()), Some("uncertain"), Some("held")));
        }
        // release without the right to settle a copy: refused on both paths,
        // for the ordinary sign-in and for the one that has the release
        // operations themselves.
        for who in ["peer", "releaser"] {
            let plain = format!("py-held-{release_op}-{who}");
            s.refused_as_http(
                who,
                free,
                json!({"conversation_id":cid,"operation_id":plain,field:id,"release":release}),
                json!({"op":release_op,"request_id":plain,"conversation_id":cid,field:id,"release":release}),
                "forbidden",
            )
            .await;
        }
        // A statement that does not say the call is over settles nothing.
        let open = json!({"attestation":"not sure","original_stopped":true,"call_over":false});
        let unsure = format!("py-held-{release_op}-unsure");
        let over_http = s
            .http("operator", json!({"op":release_op,"request_id":unsure,"conversation_id":cid,field:id,"release":open}))
            .await
            .unwrap_err();
        assert_eq!(over_http.0, "reconciliation-required");
        let told = s
            .call("operator", free, json!({"conversation_id":cid,"operation_id":unsure,field:id,"release":open}))
            .await
            .expect_err("a statement that settles nothing");
        // The server's own word for it: what became of the call is not known.
        assert_eq!(
            (told.kind.as_str(), told.certainty.as_str(), told.problem.clone()),
            ("conflict", "uncertain", Some((409, "state".to_owned(), "reconciliation_required".to_owned()))),
            "{told:?}"
        );
        assert_eq!(told.operation["id"], unsure.as_str());
        let still = s
            .reads_as_http(
                "releaser",
                status,
                json!({"conversation_id":cid,field:id}),
                json!({"op":status_op,"conversation_id":cid,field:id}),
                kind,
            )
            .await;
        assert_eq!(still["custody"], "held", "the refusals changed nothing");
        // release: the result, and the same over HTTP under the same id,
        // which is the repeat.
        let operation_id = format!("py-held-{release_op}");
        let arguments = json!({"conversation_id":cid,"operation_id":operation_id,field:id,"release":release});
        let operation = json!({"op":release_op,"request_id":operation_id,"conversation_id":cid,field:id,"release":release});
        let released = s.reads_as_http("operator", free, arguments.clone(), operation, kind).await;
        assert_eq!((released["id"].as_str(), released["state"].as_str()), (Some(id.as_str()), Some("uncertain")));
        assert!(released["custody"].is_null(), "nobody holds it any more: {released}");
        assert_eq!(s.call("operator", free, arguments).await.unwrap(), released, "the repeat answers the same");
        // The status now reads what the release left.
        let after = s
            .reads_as_http(
                "operator",
                status,
                json!({"conversation_id":cid,field:id}),
                json!({"op":status_op,"conversation_id":cid,field:id}),
                kind,
            )
            .await;
        assert_eq!((after["state"].as_str(), after["custody"].as_str()), (Some("uncertain"), Some("released")), "{after}");
        // Another statement under the same id.
        let other = json!({"attestation":"somebody else said so","original_stopped":true,"call_over":true});
        s.refused_as_http(
            "operator",
            free,
            json!({"conversation_id":cid,"operation_id":operation_id,field:id,"release":other}),
            json!({"op":release_op,"request_id":operation_id,"conversation_id":cid,field:id,"release":other}),
            "conflict",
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
