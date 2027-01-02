//! An outgoing call needs locks that others hold for a while. Each of its
//! steps waits up to two seconds for them. A call that meets a longer holder
//! is still placed, once, when that holder is done.
use super::*;
use connect_store::{AuthorityMode, AuthorityScope};

/// Longer than any single step waits.
const LONG: Duration = Duration::from_millis(2_600);

/// The assistant and the third person are in a Session. The call to the
/// phone is asked for while the assistant's role is being given.
async fn asked_while_a_role_is_given(r: &mut Room, sid: &str) -> connect_store::ProviderRoleChange {
    let request = r.invite(sid, None, &[2]);
    r.assistant.session_command(request).await.unwrap();
    let request = r.accept(sid, &format!("{sid}-accept"), 0);
    r.third.session_command(request).await.unwrap();
    let store = &r.f.server.store;
    let role = store.change_provider_role(&r.cid, sid, &r.people[0]);
    let role = role.unwrap().unwrap();
    let request = r.invite(sid, Some(1), &[1]);
    r.assistant.session_command(request).await.unwrap();
    role
}

fn room(r: &Room, mode: AuthorityMode) -> [AuthorityScope; 1] {
    [AuthorityScope::conversation(&r.cid, mode).unwrap()]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_is_placed_once_after_a_role_that_takes_long_to_save() {
    let mut r = Room::open().await;
    let line = Line::new(8);
    let worker = r.worker(&line);
    let sid = "waits-for-a-role";
    let role = asked_while_a_role_is_given(&mut r, sid).await;
    tokio::time::sleep(LONG).await;
    assert_eq!(r.provider_now(sid).await, None);
    drop(role);
    r.provider(sid, ProviderCallState::Active).await;
    assert_eq!(line.starts.load(Ordering::SeqCst), 1);
    worker.shutdown().await.unwrap();
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_is_placed_once_after_a_lock_that_is_held_long() {
    let mut r = Room::open().await;
    let line = Line::new(8);
    let worker = r.worker(&line);
    // A writer keeps the call from being saved. A reader lets it be saved and
    // keeps it from being dialed.
    for (sid, mode) in [
        ("waits-to-be-saved", AuthorityMode::Write),
        ("waits-to-be-dialed", AuthorityMode::Read),
    ] {
        let placed = line.starts.load(Ordering::SeqCst);
        let role = asked_while_a_role_is_given(&mut r, sid).await;
        let store = r.f.server.store.clone();
        let wait = connect_store::AuthorityWait::new(Duration::from_secs(5));
        let held = store.acquire_authority(&room(&r, mode), &wait).unwrap();
        drop(role);
        tokio::time::sleep(LONG).await;
        assert_eq!(line.starts.load(Ordering::SeqCst), placed, "{sid}");
        drop(held);
        r.provider(sid, ProviderCallState::Active).await;
        assert_eq!(line.starts.load(Ordering::SeqCst), placed + 1, "{sid}");
    }
    worker.shutdown().await.unwrap();
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_still_waits_is_not_placed_once_its_session_ends() {
    let mut r = Room::open().await;
    let line = Line::new(8);
    let worker = r.worker(&line);
    let sid = "ends-while-it-waits";
    let role = asked_while_a_role_is_given(&mut r, sid).await;
    tokio::time::sleep(LONG).await;
    let over = Action::End {
        reason_code: 200,
        reason: "done".into(),
    };
    let request = r.command(sid, "over", Some(2), over);
    r.assistant.session_command(request).await.unwrap();
    drop(role);
    // Nothing is left to do for it, and the worker stops without a rest.
    worker.shutdown().await.unwrap();
    assert_eq!(line.starts.load(Ordering::SeqCst), 0);
    assert_eq!(r.provider_now(sid).await, None);
    r.f.server.shutdown().await.unwrap();
}
