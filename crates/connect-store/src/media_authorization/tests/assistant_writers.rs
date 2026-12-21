//! The grant stays with the actual reader. Only the matching publication
//! exclusion may outlive a refused assistant metadata write.
use super::*;
use crate::Store;

fn blocked(store: &Store, read: &AuthorityScope) -> bool {
    store
        .media_authorization
        .control
        .lock()
        .unwrap()
        .blocks(std::slice::from_ref(read))
}

#[tokio::test]
async fn assistant_wait_defers_republication_only_until_the_refusing_reader_releases() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
    let room = AuthorityScope::conversation("room", AuthorityMode::Read).unwrap();
    let other = AuthorityScope::conversation("other", AuthorityMode::Read).unwrap();
    let read = store
        .try_acquire_authority(std::slice::from_ref(&room))
        .unwrap();
    let attempt =
        || Store::assistant_attempt(|| store.try_assistant_recording_writer(&[room.write_scope()]));
    let (denied, mut wake) = attempt();
    assert_eq!(denied.unwrap_err().code, "authority-busy");
    assert!(wake.blocked());
    assert!(blocked(&store, &room));
    assert!(!blocked(&store, &other));
    assert!(store.authority_covers(&read, std::slice::from_ref(&room)));
    // No admission file remains locked. Neither an unrelated writer nor
    // its change to the registry's sequence may wake this exact waiter.
    drop(
        store
            .try_acquire_authority(std::slice::from_ref(&room))
            .unwrap(),
    );
    drop(store.try_acquire_authority(&[other.write_scope()]).unwrap());
    tokio::select! {
        biased;
        _ = wake.released() => panic!("an unrelated change released the writer"),
        _ = std::future::ready(()) => {}
    }
    assert!(blocked(&store, &room));
    drop(read);
    tokio::time::timeout(Duration::from_secs(1), wake.released())
        .await
        .unwrap();
    assert!(!blocked(&store, &room));
    let (granted, wake) = attempt();
    assert!(!wake.blocked());
    drop(granted.unwrap());
    assert!(!blocked(&store, &room));
}

#[test]
fn abandoning_an_assistant_wait_or_rolling_back_a_refusal_restores_publication() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
    let room = AuthorityScope::conversation("room", AuthorityMode::Read).unwrap();
    let read = store
        .try_acquire_authority(std::slice::from_ref(&room))
        .unwrap();
    let attempt = || store.try_assistant_recording_writer(&[room.write_scope()]);
    assert_eq!(attempt().unwrap_err().code, "authority-busy");
    assert!(!blocked(&store, &room));
    let (result, wake) = Store::assistant_attempt(attempt);
    assert_eq!(result.unwrap_err().code, "authority-busy");
    assert!(blocked(&store, &room));
    drop(wake);
    assert!(!blocked(&store, &room));
    let (result, wake) = Store::assistant_attempt(|| {
        assert_eq!(attempt().unwrap_err().code, "authority-busy");
        Err::<(), _>(Error::forbidden())
    });
    assert_eq!(result.unwrap_err().code, "forbidden");
    assert!(!wake.blocked());
    assert!(!blocked(&store, &room));
    assert!(store.authority_covers(&read, &[room]));
}

#[tokio::test]
async fn a_late_assistant_reader_waits_for_the_exact_pending_notice() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
    let room = AuthorityScope::conversation("room", AuthorityMode::Read).unwrap();
    let read = store
        .try_acquire_authority(std::slice::from_ref(&room))
        .unwrap();
    let original = store.media_authorization.watch_assistant(&read).unwrap();
    let (result, writer) =
        Store::assistant_attempt(|| store.try_assistant_recording_writer(&[room.write_scope()]));
    assert_eq!(result.unwrap_err().code, "authority-busy");
    tokio::time::timeout(Duration::from_secs(1), original.requested())
        .await
        .unwrap();
    let late = || {
        let guard = store.try_acquire_authority(std::slice::from_ref(&room))?;
        store.media_authorization.watch_assistant(&guard)
    };
    let (refused, mut wake) = Store::assistant_attempt(late);
    assert!(refused.is_err_and(|e| e.code == "authority-busy"));
    assert!(wake.blocked());
    drop(
        store
            .try_acquire_authority(&[
                AuthorityScope::conversation("other", AuthorityMode::Write).unwrap()
            ])
            .unwrap(),
    );
    tokio::select! {
        biased;
        _ = wake.released() => panic!("an unrelated writer woke a deferred reader"),
        _ = std::future::ready(()) => {}
    }
    drop(writer);
    tokio::time::timeout(Duration::from_secs(1), wake.released())
        .await
        .unwrap();
    let (granted, wake) = Store::assistant_attempt(late);
    drop(granted.unwrap());
    assert!(!wake.blocked());
}
