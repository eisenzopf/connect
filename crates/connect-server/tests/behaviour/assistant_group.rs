//! The people around the assistant change. Its provider remembers what it
//! heard, so the same call goes on only with people who were in it. When
//! somebody joins, the old call ends first and a new one follows.
use super::group_support::*;
use super::*;

/// The new call starts only after the old one is confirmed closed, and it is
/// told only what the newcomer may read as well.
#[tokio::test]
async fn a_new_call_without_the_old_memory_follows_when_someone_joins() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    says(&mut r, "before", "only for the first group").await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    assert_eq!(
        join(&mut r, &a, &mut ai, &host).await,
        AssistantVapiStatus::ContextReady
    );
    a.provider.told(0, "only for the first group").await;
    let mut new = newcomer(&r, "newcomer", 95).await;
    new.invited(&r.f, &r.cid).await;
    assert_eq!(a.provider.ends(), 0, "an invitation alone changes nothing");

    a.provider
        .hold_end
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let (f, cid) = (&r.f, r.cid.clone());
    let ((), during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        new.joins(f, &cid).await;
        a.provider.ending.notified().await;
        // The old call has been asked to end and has not confirmed it.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(a.provider.creates(), 1, "two calls at once");
        a.provider.confirm_end.notify_one();
        a.provider.created(2).await;
        reaches(&host, &cid, &a, ready).await;
    })
    .await;
    assert_continuous("someone joins", &idle, &during);
    assert_eq!((a.provider.creates(), a.provider.ends()), (2, 1));
    let told = a.provider.told_to(1);
    assert!(!told.is_empty(), "the new call has its context");
    assert!(
        !told.iter().any(|t| t.contains("only for the first group")),
        "the new call knows what the newcomer may not read: {told:?}"
    );
    let old = a.provider.heard_by(0);
    assert!(
        feed_until_heard(
            &r.host,
            call.host_handle,
            &a.provider,
            60_000,
            Duration::from_secs(8)
        )
        .await,
        "the new call hears the people"
    );
    assert_eq!(a.provider.heard_by(0), old, "the old call still listens");
    assert!(a.provider.heard_by(1) > 0);
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    let mine = public_session(&all);
    assert_eq!(mine.len(), 2, "one receipt for each call: {all:?}");
    assert_eq!(
        mine.iter()
            .filter(|d| d.lifecycle.as_ref().is_some_and(|l| l.closed))
            .count(),
        1,
        "{all:?}"
    );
    new.client.close();
    finish(r, ai).await;
}

/// The old call heard nothing of the newcomer, but it is over all the same.
#[tokio::test]
async fn a_leave_during_the_restart_does_not_bring_the_old_call_back() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    join(&mut r, &a, &mut ai, &host).await;
    let mut new = newcomer(&r, "newcomer", 95).await;
    new.invited(&r.f, &r.cid).await;
    a.provider
        .hold_end
        .store(true, std::sync::atomic::Ordering::SeqCst);
    new.joins(&r.f, &r.cid).await;
    a.provider.ending.notified().await;
    let old = a.provider.heard_by(0);
    new.leaves(&r.f, &r.cid).await;
    a.provider.confirm_end.notify_one();
    a.provider.created(2).await;
    reaches(&host, &r.cid, &a, ready).await;
    assert!(
        feed_until_heard(
            &r.host,
            call.host_handle,
            &a.provider,
            60_000,
            Duration::from_secs(8)
        )
        .await,
        "the new call hears the people"
    );
    assert_eq!(a.provider.heard_by(0), old, "the old call came back");
    assert_eq!((a.provider.creates(), a.provider.ends()), (2, 1));
    new.client.close();
    finish(r, ai).await;
}

#[tokio::test]
async fn the_assistant_waits_silently_when_the_new_call_cannot_start() {
    let mut r = room(guest_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let a = add_assistant(&mut r, assistant_scope()).await;
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    join(&mut r, &a, &mut ai, &host).await;
    let mut new = newcomer(&r, "newcomer", 95).await;
    new.invited(&r.f, &r.cid).await;
    a.provider
        .refuse
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let idle = baseline(&r.host, call.host_handle, &mut r.guest, 10_000).await;
    let (f, cid) = (&r.f, r.cid.clone());
    let (status, during) = with_audio(&r.host, call.host_handle, &mut r.guest, 20_000, async {
        new.joins(f, &cid).await;
        reaches(&host, &cid, &a, |s| {
            matches!(
                s,
                AssistantVapiStatus::Paused { .. } | AssistantVapiStatus::Stopped { .. }
            )
        })
        .await
    })
    .await;
    assert!(
        matches!(status, AssistantVapiStatus::Paused { .. }),
        "{status:?}"
    );
    assert_continuous("the new call is refused", &idle, &during);
    assert_eq!(a.provider.creates(), 2, "no retry without a new reason");
    let people = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(
        people.values().filter(|state| *state == "ready").count() >= 3,
        "the assistant left the Session: {people:?}"
    );

    a.provider
        .refuse
        .store(false, std::sync::atomic::Ordering::SeqCst);
    new.leaves(&r.f, &r.cid).await;
    a.provider.created(3).await;
    reaches(&host, &r.cid, &a, ready).await;
    assert!(
        feed_until_heard(
            &r.host,
            call.host_handle,
            &a.provider,
            60_000,
            Duration::from_secs(8)
        )
        .await,
        "the assistant hears the people again"
    );
    new.client.close();
    finish(r, ai).await;
}
