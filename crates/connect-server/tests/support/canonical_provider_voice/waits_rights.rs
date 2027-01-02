//! A call that waits for a busy lock is asked for again when the lock is
//! free. Whoever asked for it must still be allowed to: a right that was lost
//! during the wait ends the call before anything is dialed.
use super::*;
use connect_protocol::membership::{MembershipAction, MembershipRequest};
use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};

/// Longer than any single step waits.
const LONG: Duration = Duration::from_millis(2_600);

/// The state of the Session's call as the third person reads it.
async fn call(r: &mut Room, sid: &str) -> Option<ProviderCallState> {
    let all = serde_json::from_value(json!({})).unwrap();
    let page = r.third.conversation_snapshot(&r.cid, all).await;
    page.unwrap()
        .items
        .into_iter()
        .find_map(|item| match serde_json::from_value(item).unwrap() {
            SnapshotItem::ProviderCall(c) if c.session_id == sid => Some(c.state),
            _ => None,
        })
}

/// The assistant and the third person are in a Session. The assistant asks
/// for the call to the phone with `login` while its role is being given.
async fn asked(
    r: &mut Room,
    sid: &str,
    login: &mut CanonicalHttpClient,
) -> connect_store::ProviderRoleChange {
    let request = r.invite(sid, None, &[2]);
    r.assistant.session_command(request).await.unwrap();
    let request = r.accept(sid, &format!("{sid}-accept"), 0);
    r.third.session_command(request).await.unwrap();
    let store = &r.f.server.store;
    let role = store.change_provider_role(&r.cid, sid, &r.people[0]);
    let role = role.unwrap().unwrap();
    let request = r.invite(sid, Some(1), &[1]);
    login.session_command(request).await.unwrap();
    role
}

/// Another login of the assistant, and what takes it away.
async fn login(r: &Room) -> (CanonicalHttpClient, impl FnOnce()) {
    let store = r.f.server.store.clone();
    let until = chrono::Utc::now().timestamp() + 600;
    let issued = store.issue(&r.f.client.identity_id, Scope::operator(), until);
    let issued = issued.unwrap();
    let client = http(&r.f, issued.token.clone()).await;
    let revoke = move || {
        let actor = store.authenticate(&issued.token).unwrap();
        store.revoke(&actor, &issued.id).unwrap();
    };
    (client, revoke)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_call_is_not_placed_after_the_login_that_asked_is_revoked() {
    let mut r = Room::open().await;
    let line = Line::new(8);
    let worker = r.worker(&line);

    // It waits to be saved.
    let sid = "revoked-before-it-is-saved";
    let (mut second, revoke) = login(&r).await;
    let role = asked(&mut r, sid, &mut second).await;
    tokio::time::sleep(LONG).await;
    revoke();
    drop(role);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(call(&mut r, sid).await, None);
    assert_eq!(line.starts.load(Ordering::SeqCst), 0);

    // A reader holds the Conversation, as for the call that waits to be dialed.
    let sid = "revoked-before-it-is-dialed";
    let (mut second, revoke) = login(&r).await;
    let role = asked(&mut r, sid, &mut second).await;
    let room = [AuthorityScope::conversation(&r.cid, AuthorityMode::Read).unwrap()];
    let wait = AuthorityWait::new(Duration::from_secs(5));
    let held = r.f.server.store.acquire_authority(&room, &wait).unwrap();
    drop(role);
    tokio::time::sleep(LONG).await;
    assert_eq!(line.starts.load(Ordering::SeqCst), 0);
    revoke();
    drop(held);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let state = call(&mut r, sid).await;
    assert_ne!(state, Some(ProviderCallState::Active), "{sid}");
    assert_eq!(line.starts.load(Ordering::SeqCst), 0, "{sid}: {state:?}");

    worker.shutdown().await.unwrap();
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_call_is_not_placed_after_whoever_asked_is_removed() {
    let mut r = Room::open().await;
    let line = Line::new(8);
    let worker = r.worker(&line);
    let sid = "removed-before-it-is-saved";
    let (mut second, _revoke) = login(&r).await;
    let role = asked(&mut r, sid, &mut second).await;
    tokio::time::sleep(LONG).await;
    let store = r.f.server.store.clone();
    let until = chrono::Utc::now().timestamp() + 600;
    let admin = store.issue(&r.f.client.identity_id, Scope::operator(), until);
    let admin = admin.unwrap().id;
    let before = store.membership_snapshot(&admin, &r.cid).unwrap();
    let request = MembershipRequest {
        operation_id: "remove-whoever-asked".into(),
        conversation_id: r.cid.clone(),
        expected_revision: before.revision,
        change: MembershipAction::Remove {
            participant_id: r.people[0].clone(),
            reason: None,
        },
    };
    let service = r.f.server.service.clone();
    let removed = service.execute_membership(admin, request);
    removed.await.unwrap();
    drop(role);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(call(&mut r, sid).await, None);
    assert_eq!(line.starts.load(Ordering::SeqCst), 0);
    worker.shutdown().await.unwrap();
    r.f.server.shutdown().await.unwrap();
}
