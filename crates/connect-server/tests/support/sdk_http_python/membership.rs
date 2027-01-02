//! Membership: invitations, joining, leaving and shared history.
use super::*;

const SNAPSHOT: &str = "Conversation.membership.snapshot";

fn change(cid: &str, id: &str, revision: u64, action: Value) -> Value {
    json!({"op":"membership","request":{"operation_id":id,"conversation_id":cid,"expected_revision":revision,"change":action}})
}

async fn revision(s: &Stage, cid: &str) -> u64 {
    s.http("member", json!({"op":"membership_snapshot","conversation_id":cid}))
        .await
        .unwrap()["data"]["revision"]
        .as_u64()
        .unwrap()
}

/// One accepted change: the result, then the exact repeat, which changes
/// nothing more, then another body under the same id, refused as over HTTP
/// (an unknown invitation is refused as forbidden before the repeat is compared).
async fn changed(
    s: &mut Stage,
    who: &str,
    function: &str,
    cid: &str,
    id: &str,
    mut arguments: Value,
    action: Value,
    other: (Value, Value, &str),
) -> Value {
    let at = revision(s, cid).await;
    arguments["conversation_id"] = json!(cid);
    arguments["operation_id"] = json!(id);
    arguments["expected_revision"] = json!(at);
    let done = s.call(who, function, arguments.clone()).await.unwrap();
    assert_eq!(done["receipt"]["operation_id"], id, "{function}");
    let after = revision(s, cid).await;
    assert_eq!(after, at + 1, "{function}: one change");
    // The same request over HTTP is the same repeat and gives the same answer.
    assert_eq!(
        s.http(who, change(cid, id, at, action)).await.unwrap()["data"],
        done,
        "{function}"
    );
    assert_eq!(s.call(who, function, arguments.clone()).await.unwrap(), done, "{function}");
    assert_eq!(revision(s, cid).await, after, "{function}: a repeat changes nothing");
    let (other_arguments, other_action, code) = other;
    let mut different = arguments;
    for (key, value) in other_arguments.as_object().unwrap() {
        different[key] = value.clone();
    }
    s.refused_as_http(who, function, different, change(cid, id, at, other_action), code)
        .await;
    assert_eq!(revision(s, cid).await, after, "{function}");
    done
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_membership_functions_match_http() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-member-room", &["peer"]).await;
    let message = s.message("peer", &cid, "py-member-one", "first line").await;
    let guest = s.identities["outsider"].clone();
    let until = chrono::Utc::now().timestamp() + 300;
    let invitation = |role: &str| json!({"identity_id":guest,"kind":"human","role":role,"expires_at":until});
    let invite = |role: &str| {
        let mut action = invitation(role);
        action["action"] = json!("invite");
        action
    };
    let named = |action: &str, invitation_id: &str| json!({"action":action,"invitation_id":invitation_id});

    // snapshot
    let snapshot = json!({"op":"membership_snapshot","conversation_id":cid});
    let seen = s
        .reads_as_http("member", SNAPSHOT, json!({"conversation_id":cid}), snapshot.clone(), "membership_snapshot")
        .await;
    assert_eq!(seen["participants"].as_array().unwrap().len(), 2);
    // Reading a conversation covers its members, so only somebody outside is refused.
    s.refused_as_http("outsider", SNAPSHOT, json!({"conversation_id":cid}), snapshot.clone(), "forbidden")
        .await;
    s.not_sent(SNAPSHOT, json!({"conversation_id":cid,"no_options":true})).await;

    // invite: refusals first, then the first invitation
    let at = revision(&s, &cid).await;
    for who in ["narrow", "outsider"] {
        let id = format!("py-invite-{who}");
        s.refused_as_http(
            who,
            "Conversation.membership.invite",
            json!({"conversation_id":cid,"operation_id":id,"input":invitation("participant"),"expected_revision":at}),
            change(&cid, &id, at, invite("participant")),
            "forbidden",
        )
        .await;
    }
    s.refused_as_http(
        "member",
        "Conversation.membership.invite",
        json!({"conversation_id":cid,"operation_id":"py-invite-stale","input":invitation("participant"),"expected_revision":at + 7}),
        change(&cid, "py-invite-stale", at + 7, invite("participant")),
        "conflict",
    )
    .await;
    let mut wrong = invitation("participant");
    wrong["until"] = json!(1);
    s.not_sent(
        "Conversation.membership.invite",
        json!({"conversation_id":cid,"operation_id":"py-invite-wrong","input":wrong,"expected_revision":at}),
    )
    .await;
    let first = changed(
        &mut s,
        "member",
        "Conversation.membership.invite",
        &cid,
        "py-invite-one",
        json!({"input":invitation("participant")}),
        invite("participant"),
        (json!({"input":invitation("observer")}), invite("observer"), "conflict"),
    )
    .await;
    assert_eq!(first["kind"], "invitation");
    let first_id = first["invitation"]["invitation_id"].as_str().unwrap().to_owned();

    // membership_invitations: the invited person sees it
    let page = |limit: u64| {
        (
            json!({"input":{"limit":limit}}),
            json!({"op":"membership_invitations","after":null,"limit":limit}),
        )
    };
    let (arguments, operation) = page(10);
    let waiting = s
        .reads_as_http("outsider", "Client.membership_invitations", arguments, operation, "membership_invitations")
        .await;
    assert_eq!(waiting["invitations"][0]["invitation_id"], first_id.as_str());
    let (arguments, operation) = page(10);
    s.refused_as_http("narrow", "Client.membership_invitations", arguments, operation, "forbidden")
        .await;
    // The server's bound for a page is 1 to 100. The package holds the same
    // bound: the largest page is served, and neither 0 nor 101 is sent.
    let (arguments, operation) = page(100);
    s.reads_as_http("outsider", "Client.membership_invitations", arguments, operation, "membership_invitations")
        .await;
    for limit in [0, 101] {
        let (arguments, operation) = page(limit);
        assert_eq!(
            s.http("outsider", operation).await.unwrap_err().0,
            "invalid-request",
            "the server's own bound, limit {limit}"
        );
        s.not_sent("Client.membership_invitations", arguments).await;
    }
    s.not_sent("Client.membership_invitations", json!({"input":{"limit":"ten"}})).await;

    // decline: only the invited person may; then it is gone
    let at = revision(&s, &cid).await;
    s.refused_as_http(
        "peer",
        "Conversation.membership.decline",
        json!({"conversation_id":cid,"operation_id":"py-decline-peer","invitation_id":first_id,"expected_revision":at}),
        change(&cid, "py-decline-peer", at, named("decline", &first_id)),
        "forbidden",
    )
    .await;
    s.not_sent(
        "Conversation.membership.decline",
        json!({"conversation_id":cid,"operation_id":"py-decline-wrong","invitation_id":"","expected_revision":at}),
    )
    .await;
    let declined = changed(
        &mut s,
        "outsider",
        "Conversation.membership.decline",
        &cid,
        "py-decline",
        json!({"invitation_id":first_id}),
        named("decline", &first_id),
        (json!({"invitation_id":"inv_none"}), named("decline", "inv_none"), "forbidden"),
    )
    .await;
    assert_eq!(declined["invitation"]["state"], "declined");

    // cancel_invitation: a second invitation, taken back by the inviter
    let second = changed(
        &mut s,
        "member",
        "Conversation.membership.invite",
        &cid,
        "py-invite-two",
        json!({"input":invitation("participant")}),
        invite("participant"),
        (json!({"input":invitation("observer")}), invite("observer"), "conflict"),
    )
    .await;
    let second_id = second["invitation"]["invitation_id"].as_str().unwrap().to_owned();
    let at = revision(&s, &cid).await;
    for who in ["narrow", "outsider"] {
        let id = format!("py-cancel-{who}");
        s.refused_as_http(
            who,
            "Conversation.membership.cancel_invitation",
            json!({"conversation_id":cid,"operation_id":id,"invitation_id":second_id,"expected_revision":at}),
            change(&cid, &id, at, named("cancel_invitation", &second_id)),
            "forbidden",
        )
        .await;
    }
    s.not_sent(
        "Conversation.membership.cancel_invitation",
        json!({"conversation_id":cid,"operation_id":"py-cancel-wrong","invitation_id":second_id,"expected_revision":-1}),
    )
    .await;
    let cancelled = changed(
        &mut s,
        "member",
        "Conversation.membership.cancel_invitation",
        &cid,
        "py-cancel",
        json!({"invitation_id":second_id}),
        named("cancel_invitation", &second_id),
        (json!({"invitation_id":"inv_none"}), named("cancel_invitation", "inv_none"), "forbidden"),
    )
    .await;
    assert_eq!(cancelled["invitation"]["state"], "cancelled");

    // join: a third invitation, accepted
    let third = changed(
        &mut s,
        "member",
        "Conversation.membership.invite",
        &cid,
        "py-invite-three",
        json!({"input":invitation("participant")}),
        invite("participant"),
        (json!({"input":invitation("observer")}), invite("observer"), "conflict"),
    )
    .await;
    let third_id = third["invitation"]["invitation_id"].as_str().unwrap().to_owned();
    let at = revision(&s, &cid).await;
    s.refused_as_http(
        "peer",
        "Conversation.membership.join",
        json!({"conversation_id":cid,"operation_id":"py-join-peer","invitation_id":third_id,"expected_revision":at}),
        change(&cid, "py-join-peer", at, named("join", &third_id)),
        "forbidden",
    )
    .await;
    s.not_sent(
        "Conversation.membership.join",
        json!({"conversation_id":cid,"operation_id":"py-join-wrong","invitation_id":null,"expected_revision":at}),
    )
    .await;
    let joined = changed(
        &mut s,
        "outsider",
        "Conversation.membership.join",
        &cid,
        "py-join",
        json!({"invitation_id":third_id}),
        named("join", &third_id),
        (json!({"invitation_id":"inv_none"}), named("join", "inv_none"), "forbidden"),
    )
    .await;
    let after = s.http("member", snapshot.clone()).await.unwrap()["data"].clone();
    let people = after["participants"].as_array().unwrap();
    assert_eq!(people.iter().filter(|p| p["active"] == true).count(), 3, "{joined}");
    let guest_participant = people
        .iter()
        .find(|p| p["identity_id"] == guest.as_str())
        .unwrap()["participant_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // share_history: what was said before the guest came
    let share = |provenance: &str| json!({"resources":[{"kind":"message","id":message}],"participants":[guest_participant],"provenance":provenance});
    let sharing = |provenance: &str| {
        let mut action = share(provenance);
        action["action"] = json!("share_history");
        action
    };
    let at = revision(&s, &cid).await;
    s.refused_as_http(
        "narrow",
        "Conversation.membership.share_history",
        json!({"conversation_id":cid,"operation_id":"py-share-narrow","input":share("asked"),"expected_revision":at}),
        change(&cid, "py-share-narrow", at, sharing("asked")),
        "forbidden",
    )
    .await;
    let mut wrong = share("asked");
    wrong["resources"] = json!("all");
    s.not_sent(
        "Conversation.membership.share_history",
        json!({"conversation_id":cid,"operation_id":"py-share-wrong","input":wrong,"expected_revision":at}),
    )
    .await;
    let shared = changed(
        &mut s,
        "member",
        "Conversation.membership.share_history",
        &cid,
        "py-share",
        json!({"input":share("asked")}),
        sharing("asked"),
        (json!({"input":share("told")}), sharing("told"), "conflict"),
    )
    .await;
    let sharing_id = shared["sharing_id"].as_str().unwrap_or_else(|| panic!("{shared}")).to_owned();

    // revoke_history_share
    let revoke = |id: &str| json!({"action":"revoke_history_share","sharing_id":id});
    let at = revision(&s, &cid).await;
    s.refused_as_http(
        "narrow",
        "Conversation.membership.revoke_history_share",
        json!({"conversation_id":cid,"operation_id":"py-unshare-narrow","sharing_id":sharing_id,"expected_revision":at}),
        change(&cid, "py-unshare-narrow", at, revoke(&sharing_id)),
        "forbidden",
    )
    .await;
    s.not_sent(
        "Conversation.membership.revoke_history_share",
        json!({"conversation_id":cid,"operation_id":"py-unshare-wrong","sharing_id":"","expected_revision":at}),
    )
    .await;
    changed(
        &mut s,
        "member",
        "Conversation.membership.revoke_history_share",
        &cid,
        "py-unshare",
        json!({"sharing_id":sharing_id}),
        revoke(&sharing_id),
        (json!({"sharing_id":"shr_none"}), revoke("shr_none"), "forbidden"),
    )
    .await;

    // leave: the guest goes; somebody who is not a member cannot
    let at = revision(&s, &cid).await;
    s.refused_as_http(
        "narrow",
        "Conversation.membership.leave",
        json!({"conversation_id":cid,"operation_id":"py-leave-narrow","expected_revision":at}),
        change(&cid, "py-leave-narrow", at, json!({"action":"leave"})),
        "forbidden",
    )
    .await;
    s.not_sent(
        "Conversation.membership.leave",
        json!({"conversation_id":cid,"operation_id":"py-leave-wrong","expected_revision":"now"}),
    )
    .await;
    let arguments = json!({"conversation_id":cid,"operation_id":"py-leave","expected_revision":at});
    let left = s
        .call("outsider", "Conversation.membership.leave", arguments.clone())
        .await
        .unwrap();
    assert_eq!(left["receipt"]["operation_id"], "py-leave");
    let after = s.http("member", snapshot).await.unwrap()["data"].clone();
    assert_eq!(
        after["participants"].as_array().unwrap().iter().filter(|p| p["active"] == true).count(),
        2
    );
    assert_eq!(
        s.call("outsider", "Conversation.membership.leave", arguments).await.unwrap(),
        left,
        "an exact repeat gives the same answer"
    );
    s.refused_as_http(
        "outsider",
        "Conversation.membership.leave",
        json!({"conversation_id":cid,"operation_id":"py-leave","expected_revision":at + 1}),
        change(&cid, "py-leave", at + 1, json!({"action":"leave"})),
        "conflict",
    )
    .await;
    s.finish(&[
        "Conversation.membership.invite",
        "Conversation.membership.join",
        "Conversation.membership.decline",
        "Conversation.membership.cancel_invitation",
        "Conversation.membership.leave",
        "Conversation.membership.share_history",
        "Conversation.membership.revoke_history_share",
        SNAPSHOT,
        "Client.membership_invitations",
    ])
    .await;
}
