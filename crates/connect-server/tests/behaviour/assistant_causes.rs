//! Each cause that keeps a hosted assistant from answering has its own word,
//! and two things that an application had to work around are not causes any
//! more: who sent the assistant's acceptance, and a reachability setting.
//!
//! No route for the Conversation is `assistant-not-assigned` (its test is in
//! `assistant_stop_reason.rs`). The others are here.
use super::*;
use connect_protocol::routing::ReachabilityPolicy;

fn field<'a>(line: &'a logs::Line, name: &str) -> &'a str {
    line.get(name).map(String::as_str).unwrap_or("")
}

fn lines(cid: &str, message: &str) -> Vec<logs::Line> {
    logs::of(cid)
        .into_iter()
        .filter(|line| field(line, "message") == message)
        .collect()
}

async fn close(r: Room, ai: CanonicalClient) {
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// An Endpoint that this server does not host itself, with nothing observed
/// about it, under the setting that asks for a fresh observation. The word is
/// not the one of a missing route.
#[tokio::test]
async fn reachability_that_does_not_allow_the_endpoint_has_its_own_word() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant_with(&r.f, &a, ReachabilityPolicy::RequireFresh, false);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let status = join(&mut r, &a, &mut ai, &host).await;
    assert_eq!(
        status,
        AssistantVapiStatus::Stopped {
            problem: Some("reachability-refused".into())
        }
    );
    assert_eq!(a.provider.creates(), 0, "the provider was never asked");
    let failed = lines(&r.cid, "Hosted assistant step failed");
    assert_eq!(failed.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&failed[0], "step"), "selection");
    assert_eq!(field(&failed[0], "reason"), "reachability-refused");
    let told = lines(&r.cid, "Hosted assistant stopped");
    assert_eq!(told.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&told[0], "reason"), "reachability-refused");
    close(r, ai).await;
}

/// The Endpoint this server hosts needs no reachability setting: its binding
/// to the host stands for the observation nobody outside can make.
#[tokio::test]
async fn the_hosted_endpoint_answers_without_a_reachability_setting() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant_with(&r.f, &a, ReachabilityPolicy::RequireFresh, true);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let status = join(&mut r, &a, &mut ai, &host).await;
    assert_eq!(
        status,
        AssistantVapiStatus::ContextReady,
        "{:?}",
        logs::of(&r.cid)
    );
    a.provider.created(1).await;
    assert!(lines(&r.cid, "Hosted assistant step failed").is_empty());
    close(r, ai).await;
}

/// The binding names one Endpoint. Without a route for the Conversation the
/// bound Endpoint is still not assigned: the binding replaces the observation
/// and nothing else.
#[tokio::test]
async fn the_binding_does_not_stand_for_a_route() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_unrouted_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant_with(&r.f, &a, ReachabilityPolicy::RequireFresh, true);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let status = join(&mut r, &a, &mut ai, &host).await;
    assert_eq!(
        status,
        AssistantVapiStatus::Stopped {
            problem: Some("assistant-not-assigned".into())
        }
    );
    assert_eq!(a.provider.creates(), 0);
    close(r, ai).await;
}

/// An application accepts for the assistant with a credential of its own,
/// which may accept and little else. The server's job reads with the
/// credential the host was configured with, and the call starts.
#[tokio::test]
async fn an_application_accepts_with_its_own_credential_and_the_call_starts() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    // The application's credential: the same assistant, another device, and
    // none of the rights the host's reading needs.
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations = vec![
        "session.accept".into(),
        "session_accept".into(),
        "session.reject".into(),
        "inbox".into(),
        "conversation.get".into(),
        "health".into(),
    ];
    let app = identities::party_with_scope(&r.f, &a.identity, 302, vec!["audio".into()], scope);
    assert_ne!(app.credential, a.config.credential);
    let mut application = CanonicalClient::open(app).await.unwrap();
    let status = join(&mut r, &a, &mut application, &host).await;
    assert_eq!(
        status,
        AssistantVapiStatus::ContextReady,
        "{:?}",
        logs::of(&r.cid)
    );
    a.provider.created(1).await;
    assert!(lines(&r.cid, "Hosted assistant step failed").is_empty());
    close(r, application).await;
}

/// What a member's application reads today about a call that failed at the
/// provider: the delivery receipt of the Session. It is never told as
/// delivered, and it carries a problem. The receipt's own closed list has no
/// word for the cause, and a creation that got no answer is `uncertain`,
/// because the provider may have made the call.
async fn undelivered_receipt(r: &Room) -> ContextDelivery {
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    let receipt = public_session(&all)
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no receipt for the failed call: {all:?}"))
        .clone();
    assert!(
        matches!(receipt.state.as_str(), "failed" | "uncertain"),
        "{receipt:?}"
    );
    assert_eq!(
        receipt.problem,
        Some(connect_protocol::ContextDeliveryProblem::Unknown),
        "{receipt:?}"
    );
    assert!(
        !receipt.lifecycle.as_ref().unwrap().delivery_confirmed,
        "{receipt:?}"
    );
    receipt
}

/// A call whose end the provider never confirmed leaves the host's cleanup
/// unconfirmed, and the server says so when it stops.
async fn close_unconfirmed(r: Room, ai: CanonicalClient) {
    ai.close();
    r.host.close();
    r.guest.close();
    let error =
        r.f.server
            .shutdown()
            .await
            .expect_err("an unconfirmed provider call was forgotten");
    assert!(
        format!("{error:#}").contains("public-provider-unconfirmed"),
        "{error:#}"
    );
}

async fn stopped_with_a_problem(
    r: &mut Room,
    a: &Assistant,
    ai: &mut CanonicalClient,
    host: &connect_server::assistant_vapi::PublicVapiCoordinator,
) -> String {
    let status = join(r, a, ai, host).await;
    let AssistantVapiStatus::Stopped {
        problem: Some(problem),
    } = status
    else {
        panic!("the assistant did not stop with a problem: {status:?}")
    };
    let told = lines(&r.cid, "Hosted assistant stopped");
    assert_eq!(told.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&told[0], "reason"), problem);
    assert_ne!(problem, "other");
    problem
}

/// The provider cannot be reached at all. A member's application sees in the
/// receipt it can already read that nothing was delivered.
#[tokio::test]
async fn a_provider_that_cannot_be_reached_is_shown_to_a_members_application() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    a.provider_task.abort();
    let address = a.provider.base.trim_start_matches("http://").to_owned();
    while tokio::net::TcpStream::connect(&address).await.is_ok() {
        tokio::task::yield_now().await;
    }
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let problem = stopped_with_a_problem(&mut r, &a, &mut ai, &host).await;
    let receipt = undelivered_receipt(&r).await;
    assert_eq!(problem, "provider-create-unconfirmed");
    assert_eq!(receipt.state, "uncertain", "{receipt:?}");
    let life = receipt.lifecycle.as_ref().unwrap();
    assert!(
        life.creation_admitted && !life.creation_confirmed && !life.delivery_confirmed,
        "{receipt:?}"
    );
    assert_eq!(receipt.provider_ref, None, "{receipt:?}");
    close_unconfirmed(r, ai).await;
}

/// The provider takes the call and closes its socket during set-up.
#[tokio::test]
async fn a_provider_that_closes_during_set_up_is_shown_to_a_members_application() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    a.provider
        .hang_up
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let problem = stopped_with_a_problem(&mut r, &a, &mut ai, &host).await;
    assert_eq!(a.provider.creates(), 1);
    let receipt = undelivered_receipt(&r).await;
    assert_eq!(problem, "provider-context-unconfirmed");
    assert_eq!(receipt.state, "uncertain", "{receipt:?}");
    // The provider did make this call and named it; only the delivery of
    // the context was never confirmed.
    let life = receipt.lifecycle.as_ref().unwrap();
    assert!(
        life.creation_confirmed && !life.delivery_confirmed,
        "{receipt:?}"
    );
    assert!(receipt.provider_ref.is_some(), "{receipt:?}");
    close_unconfirmed(r, ai).await;
}

/// What the call itself tells a member's application about one participant:
/// the states of that participant's connections and streams.
async fn seen_by_a_member(r: &Room, participant: &str) -> (Vec<String>, Vec<String>) {
    let mut client = http(&r.f, &r.guest_config.credential).await;
    let page = serde_json::to_value(
        client
            .conversation_snapshot(&r.cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    let states = |kind: &str| {
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["kind"] == kind && item["data"]["participant_id"] == participant)
            .map(|item| item["data"]["state"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    (states("connection"), states("stream"))
}

/// An application is not left waiting on a receipt alone. When the provider
/// failed, the call's own records tell every member that the assistant is not
/// in the call: its one connection is retired and its one stream has ended,
/// while the people's connections stay ready.
#[tokio::test]
async fn the_call_tells_a_member_that_the_assistant_whose_provider_failed_is_not_in_it() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    a.provider_task.abort();
    let address = a.provider.base.trim_start_matches("http://").to_owned();
    while tokio::net::TcpStream::connect(&address).await.is_ok() {
        tokio::task::yield_now().await;
    }
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let _ = stopped_with_a_problem(&mut r, &a, &mut ai, &host).await;
    let (connections, streams) = seen_by_a_member(&r, &a.participant).await;
    assert_eq!(connections, ["retired"]);
    assert_eq!(streams, ["ended"]);
    close_unconfirmed(r, ai).await;
}

/// The provider loses a running call and never says that it ended. The call
/// may still be up on the provider's side, so the same assistant, invited and
/// accepted again, must not get a second one from this server.
#[tokio::test]
async fn an_assistant_lost_with_an_unknown_end_gets_no_second_provider_call() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    a.provider.vanish.notify_one();
    let problem = stopped(&host, &r.cid, &a, Duration::from_secs(20)).await;
    println!("the lost assistant stopped with {problem:?}");
    assert!(problem.is_some(), "a lost call is not a clean stop");
    assert_eq!(a.provider.ends(), 0, "nobody confirmed the end");
    let (connections, _) = seen_by_a_member(&r, &a.participant).await;
    assert_eq!(connections, ["retired"], "it did not leave, it was lost");

    // It did not leave, so it cannot be invited a second time yet.
    let early = r
        .host
        .session_command(invite_request(
            &r.cid,
            "assistant-invite-early",
            &a.participant,
            topology(&r.f, &r.cid).await,
        ))
        .await
        .unwrap_err();
    assert!(format!("{early:?}").contains("conflict"), "{early:?}");
    ai.session_command(leave_request(
        &r.cid,
        "assistant-leave",
        &a.participant,
        topology(&r.f, &r.cid).await,
    ))
    .await
    .unwrap();
    r.host
        .session_command(invite_request(
            &r.cid,
            "assistant-invite-2",
            &a.participant,
            topology(&r.f, &r.cid).await,
        ))
        .await
        .unwrap();
    ai.session_command(accept_request(
        &r.cid,
        "assistant-accept-2",
        &a.participant,
        topology(&r.f, &r.cid).await,
    ))
    .await
    .unwrap();
    // The people talk on meanwhile. A second call would be asked for within
    // the first moments, as every other test here sees.
    with_audio(&r.host, call.host_handle, &mut r.guest, 90_000, async {
        tokio::time::sleep(Duration::from_secs(6)).await
    })
    .await;
    assert_eq!(
        a.provider.creates(),
        1,
        "a second provider call was started"
    );
    assert_eq!(a.provider.exports(), 1, "the call was exported again");
    // What the person who invited it is told: it accepted. No notice follows,
    // and nobody writes a log line. Only the call's records show that it has
    // no connection and no sound.
    let mut told = vec![];
    while let Ok(event) = tokio::time::timeout(Duration::from_millis(500), r.host.receive()).await {
        let event = serde_json::to_value(event.unwrap()).unwrap();
        if event["type"] != "connection.quality" && event["operation_id"] != "assistant-invite" {
            told.push((event["type"].clone(), event["operation_id"].clone()));
        }
    }
    println!("the person who invited it was told {told:?}");
    println!("the log says {:?}", logs::of(&r.cid));
    assert_eq!(
        told,
        [(json!("session.accept"), json!("assistant-invite-2"))]
    );
    let (connections, streams) = seen_by_a_member(&r, &a.participant).await;
    assert_eq!(connections, ["retired"]);
    assert_eq!(streams, ["ended"]);
    close_unconfirmed(r, ai).await;
}
