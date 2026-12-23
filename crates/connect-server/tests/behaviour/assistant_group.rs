//! The people around the assistant change. Its provider remembers what it
//! heard, so the same call goes on only with people who were in it.
use super::*;

async fn leaves(client: &mut CanonicalClient, f: &Fixture, cid: &str, participant: &str) {
    client
        .session_command(leave_request(
            cid,
            &format!("{participant}-leave"),
            participant,
            topology(f, cid).await,
        ))
        .await
        .unwrap();
}

async fn says(r: &mut Room, id: &str, text: &str) {
    r.host
        .send_message(
            id,
            &r.cid,
            id,
            connect_client::messages::MessageDraft::text_all(text),
        )
        .await
        .unwrap();
}

async fn finish(r: Room, ai: CanonicalClient) {
    ai.close();
    r.host.close();
    r.guest.close();
    let shutdown = r.f.server.shutdown().await;
    assert!(shutdown.is_ok(), "{shutdown:?}");
}

#[tokio::test]
async fn the_same_call_goes_on_when_someone_leaves() {
    let mut r = room(guest_scope(), vec![guest_scope()]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    let (mut extra, _, identity) = r.extras.remove(0);
    let participant = r.participants[&identity].clone();
    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let (f, cid) = (&r.f, r.cid.clone());
    let ((), during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        leaves(&mut extra, f, &cid, &participant).await;
    })
    .await;
    assert_continuous("someone leaves", &idle, &during);
    assert!(
        feed_until_heard(
            &r.host,
            call.host_handle,
            &a.provider,
            60_000,
            Duration::from_secs(8)
        )
        .await,
        "the provider still hears the people who remain"
    );
    // What is written now reaches the same call as an update.
    says(&mut r, "after-leaving", "written after someone left").await;
    a.provider.told(0, "written after someone left").await;
    assert_eq!(
        (a.provider.creates(), a.provider.ends()),
        (1, 0),
        "the provider call was replaced"
    );
    assert_eq!(
        host.status(&cid, SESSION, &a.identity, a.epoch),
        Some(AssistantVapiStatus::ContextReady)
    );
    extra.close();
    finish(r, ai).await;
}
