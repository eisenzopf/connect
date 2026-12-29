//! A call placed to the assistant: the assistant has accepted before any
//! person's sound exists. The server waits for the first published connection
//! and then starts the provider call. Nothing is asked again on a timer, and
//! a wait that never ends is over with the Session.
use super::*;

fn field<'a>(line: &'a logs::Line, name: &str) -> &'a str {
    line.get(name).map(String::as_str).unwrap_or("")
}

fn told(cid: &str, message: &str) -> usize {
    logs::of(cid)
        .iter()
        .filter(|line| field(line, "message") == message)
        .count()
}

/// The person's sound starts three seconds after the assistant accepted. The
/// provider is asked once and hears the person.
#[tokio::test]
async fn the_assistant_accepts_and_the_person_speaks_three_seconds_later() {
    let mut r = room(guest_scope(), vec![]).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    accept(&mut r, &a, &mut ai, &host).await;
    let notice = next_control(&mut r.host).await;
    assert_eq!(notice.kind(), "session.accept", "{:?}", notice.original());
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        host.status(&r.cid, SESSION, &a.identity, a.epoch),
        Some(AssistantVapiStatus::Preparing),
        "{:?}",
        logs::of(&r.cid)
    );
    assert_eq!(a.provider.creates(), 0, "nobody can be heard yet");
    assert_eq!(
        told(&r.cid, "Hosted assistant waits for the first sound"),
        1
    );

    let call = establish_call(&mut r).await;
    let status = settled(&host, &r.cid, &a).await;
    assert_eq!(
        status,
        AssistantVapiStatus::ContextReady,
        "{:?}",
        logs::of(&r.cid)
    );
    assert!(
        feed_until_heard(
            &r.host,
            call.host_handle,
            &a.provider,
            60_000,
            Duration::from_secs(8)
        )
        .await,
        "the provider hears the person"
    );
    assert_eq!(told(&r.cid, "Hosted assistant step failed"), 0);
    assert_eq!(told(&r.cid, "Hosted assistant stopped"), 0);
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// One person can be heard and the call starts with them. When the second
/// person's connection is published, that call makes room for a new one that
/// hears both. No call is left open at the provider.
#[tokio::test]
async fn somebody_whose_sound_comes_later_is_heard_by_a_new_call() {
    let mut r = room(guest_scope(), vec![]).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    accept(&mut r, &a, &mut ai, &host).await;
    let notice = next_control(&mut r.host).await;
    assert_eq!(notice.kind(), "session.accept", "{:?}", notice.original());

    let first =
        offer_connection(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    let status = settled(&host, &r.cid, &a).await;
    assert_eq!(
        status,
        AssistantVapiStatus::ContextReady,
        "{:?}",
        logs::of(&r.cid)
    );
    assert_eq!(a.provider.creates(), 1);
    assert!(
        feed_until_heard(
            &r.host,
            first.handle(),
            &a.provider,
            1_000,
            Duration::from_secs(8)
        )
        .await,
        "the first call hears the first person"
    );

    let second = offer_connection(
        &mut r.guest,
        &r.cid,
        "guest-conn",
        "guest-offer",
        "guest-voice",
    )
    .await;
    a.provider.created(2).await;
    assert_eq!(a.provider.ends(), 1, "the first call was closed");
    let before = a.provider.heard_by(1);
    assert!(
        feed_until_heard(
            &r.guest,
            second.handle(),
            &a.provider,
            1_000,
            Duration::from_secs(8)
        )
        .await,
        "the new call hears the second person"
    );
    assert!(a.provider.heard_by(1) > before);
    assert_eq!(
        told(&r.cid, "Hosted assistant step failed"),
        0,
        "{:?}",
        logs::of(&r.cid)
    );
    assert_eq!(told(&r.cid, "Hosted assistant stopped"), 0);
    assert_eq!((a.provider.creates(), a.provider.ends()), (2, 1));
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// Nobody ever sends sound and the assistant leaves. It was never a failure,
/// the provider was never asked, and its connection is not kept.
#[tokio::test]
async fn nobody_ever_speaks_and_the_assistant_leaves() {
    let mut r = room(guest_scope(), vec![]).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    accept(&mut r, &a, &mut ai, &host).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        host.status(&r.cid, SESSION, &a.identity, a.epoch),
        Some(AssistantVapiStatus::Preparing)
    );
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
    assert_eq!(a.provider.creates(), 0);
    let lines = logs::of(&r.cid);
    assert_eq!(told(&r.cid, "Hosted assistant step failed"), 0, "{lines:?}");
    let end = lines
        .iter()
        .find(|line| field(line, "message") == "Hosted assistant stopped")
        .unwrap_or_else(|| panic!("{lines:?}"));
    assert_eq!(field(end, "reason"), "finished");
    let people = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(
        people.values().all(|state| state != "ready"),
        "a connection stays: {people:?}"
    );
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// Nobody ever sends sound and the Session ends. The wait ends with it and
/// the server shuts down with nothing left to close.
#[tokio::test]
async fn nobody_ever_speaks_and_the_wait_ends_with_the_session() {
    let mut r = room(guest_scope(), vec![]).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    accept(&mut r, &a, &mut ai, &host).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        host.status(&r.cid, SESSION, &a.identity, a.epoch),
        Some(AssistantVapiStatus::Preparing)
    );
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
    // A Session that ended for everybody is an ordinary end.
    let problem = stopped(&host, &r.cid, &a, Duration::from_secs(10)).await;
    assert_eq!(a.provider.creates(), 0);
    let lines = logs::of(&r.cid);
    assert_eq!(problem, None, "{lines:?}");
    assert_eq!(told(&r.cid, "Hosted assistant step failed"), 0, "{lines:?}");
    let end = lines
        .iter()
        .find(|line| field(line, "message") == "Hosted assistant stopped")
        .unwrap_or_else(|| panic!("{lines:?}"));
    assert_eq!(field(end, "reason"), "session-ended");
    assert_eq!(field(end, "level"), "INFO");
    let people = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(
        people.values().all(|state| state != "ready"),
        "a connection stays: {people:?}"
    );
    ai.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

/// Somebody the call already hears drops their connection and comes back on
/// a new one. They were in the call, so the same provider call goes on and
/// hears them again. A device that comes and goes never costs a new call.
#[tokio::test]
async fn somebody_who_comes_back_on_a_new_connection_keeps_the_same_call() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    assert!(
        feed_until_heard(
            &r.guest,
            call.guest_handle,
            &a.provider,
            1_000,
            Duration::from_secs(8)
        )
        .await,
        "the call hears the person before they drop"
    );
    r.guest.close();
    let mut back = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    let again = offer_connection(
        &mut back,
        &r.cid,
        "guest-conn-2",
        "guest-offer-2",
        "guest-voice-2",
    )
    .await;
    assert!(
        feed_until_heard(
            &back,
            again.handle(),
            &a.provider,
            1_000,
            Duration::from_secs(8)
        )
        .await,
        "the same call hears the person who came back: {:?}",
        logs::of(&r.cid)
    );
    assert_eq!(
        (a.provider.creates(), a.provider.ends()),
        (1, 0),
        "a returning device caused another provider call: {:?}",
        logs::of(&r.cid)
    );
    assert_eq!(
        host.status(&r.cid, SESSION, &a.identity, a.epoch),
        Some(AssistantVapiStatus::ContextReady)
    );
    back.close();
    ai.close();
    r.host.close();
    r.f.server.shutdown().await.unwrap();
}
