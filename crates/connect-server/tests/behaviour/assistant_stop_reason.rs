//! When the server gives up on a hosted assistant, its log says why.
//!
//! The contract: "Connect reports session lifecycle and provider failures."
//! An operator who sees an assistant's connection retired reads one line with
//! a closed reason word and the step that stopped. The line never carries
//! what the provider said, an address or a key.
use super::*;

fn field<'a>(line: &'a logs::Line, name: &str) -> &'a str {
    line.get(name).map(String::as_str).unwrap_or("")
}

/// The lines with this message, for this conversation.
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

/// No operator gave this conversation the assistant. The assistant's
/// acceptance is taken, its connection opens and is retired at once, and the
/// provider is never asked. The log names the step and the reason.
#[tokio::test]
async fn an_assistant_without_a_route_stops_at_selection_and_the_log_says_so() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_unrouted_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let status = join(&mut r, &a, &mut ai, &host).await;
    assert_eq!(
        status,
        AssistantVapiStatus::Stopped {
            problem: Some("assistant-not-assigned".into())
        }
    );
    assert_eq!(a.provider.creates(), 0, "the provider was never asked");

    let failed = lines(&r.cid, "Hosted assistant step failed");
    assert_eq!(failed.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&failed[0], "step"), "selection");
    assert_eq!(field(&failed[0], "reason"), "assistant-not-assigned");
    assert_eq!(field(&failed[0], "session"), SESSION);
    assert_eq!(field(&failed[0], "level"), "WARN");
    let told = lines(&r.cid, "Hosted assistant stopped");
    assert_eq!(told.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&told[0], "reason"), "assistant-not-assigned");
    assert_eq!(field(&told[0], "level"), "WARN");

    let heard = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    assert!(heard.packets > 20, "call audio after the stop: {heard:?}");
    close(r, ai).await;
}

/// The provider refuses to create the call. The log names the provider's
/// refusal by its closed word and nothing of what the provider answered.
#[tokio::test]
async fn a_provider_that_refuses_the_call_is_named_in_the_log() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    a.provider
        .refuse
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let status = join(&mut r, &a, &mut ai, &host).await;
    let AssistantVapiStatus::Stopped {
        problem: Some(problem),
    } = status
    else {
        panic!("the assistant did not stop with a problem: {status:?}")
    };
    assert_eq!(problem, "provider-create-rejected");
    assert_eq!(a.provider.creates(), 1);

    let told = lines(&r.cid, "Hosted assistant stopped");
    assert_eq!(told.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&told[0], "reason"), "provider-create-rejected");
    let failed = lines(&r.cid, "Hosted assistant step failed");
    assert_eq!(failed.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&failed[0], "step"), "provider-context");
    assert_eq!(field(&failed[0], "reason"), "provider-create-rejected");
    // The call's own line names the receipt a member can read.
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    let receipt = public_session(&all)
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no receipt for the refused call: {all:?}"))
        .clone();
    assert!(
        logs::all().iter().any(|line| {
            field(line, "message") == "Assistant provider call stopped"
                && field(line, "delivery") == receipt.id
                && field(line, "reason") == "provider-create-rejected"
        }),
        "{:?}",
        logs::all()
    );
    // Nothing of the provider's address or the key is in any line.
    let text = format!("{:?}", logs::all());
    assert!(!text.contains(&a.provider.base), "{text}");
    assert!(!text.contains("assistant-behaviour-token"), "{text}");
    close(r, ai).await;
}

/// An assistant that joins and leaves is no warning.
#[tokio::test]
async fn an_assistant_that_leaves_is_told_as_finished() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let status = join(&mut r, &a, &mut ai, &host).await;
    assert_eq!(status, AssistantVapiStatus::ContextReady);
    assert!(lines(&r.cid, "Hosted assistant stopped").is_empty());
    assert!(lines(&r.cid, "Hosted assistant step failed").is_empty());
    ai.session_command(leave_request(
        &r.cid,
        "assistant-leave",
        &a.participant,
        topology(&r.f, &r.cid).await,
    ))
    .await
    .unwrap();
    assert_eq!(
        stopped(&host, &r.cid, &a, Duration::from_secs(10)).await,
        None
    );
    let told = lines(&r.cid, "Hosted assistant stopped");
    assert_eq!(told.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&told[0], "reason"), "finished");
    assert_eq!(field(&told[0], "level"), "INFO");
    assert!(
        lines(&r.cid, "Hosted assistant step failed").is_empty(),
        "{:?}",
        logs::of(&r.cid)
    );
    close(r, ai).await;
}

/// The call was running and the Session ends for everybody. That is an
/// ordinary end: one line at info with its own word, and no warning at all.
#[tokio::test]
async fn a_session_that_ends_is_told_as_ended_and_not_as_a_refusal() {
    let mut r = room(guest_scope(), vec![]).await;
    let _call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let status = join(&mut r, &a, &mut ai, &host).await;
    assert_eq!(status, AssistantVapiStatus::ContextReady);
    r.host
        .session_command(Request {
            operation_id: "session-end".into(),
            conversation_id: r.cid.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(topology(&r.f, &r.cid).await),
            action: Action::End {
                reason_code: 0,
                reason: "done".into(),
            },
        })
        .await
        .unwrap();
    assert_eq!(
        stopped(&host, &r.cid, &a, Duration::from_secs(10)).await,
        None
    );
    assert_eq!(a.provider.ends(), 1, "the provider call was closed");
    let told = lines(&r.cid, "Hosted assistant stopped");
    assert_eq!(told.len(), 1, "{:?}", logs::of(&r.cid));
    assert_eq!(field(&told[0], "reason"), "session-ended");
    assert_eq!(field(&told[0], "level"), "INFO");
    let warnings = logs::of(&r.cid)
        .into_iter()
        .filter(|line| field(line, "level") != "INFO")
        .collect::<Vec<_>>();
    assert!(warnings.is_empty(), "{warnings:?}");
    close(r, ai).await;
}
