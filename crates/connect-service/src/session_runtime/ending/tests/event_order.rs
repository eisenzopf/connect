//! Exercise the normal Store projection and an installed Session owner on
//! the same persistent installation. No clock tick separates the writes.
use super::*;
use crate::Service;
use connect_protocol::{
    events::{EventPage, EventQuery, JournalData},
    messages::MessageDraft,
};

fn message(world: &TestStore, text: &str) {
    world
        .store
        .execute(
            &world.key,
            &Operation::Send {
                request_id: text.into(),
                conversation_id: world.conversation.clone(),
                message: MessageDraft::text_all(text),
            },
        )
        .unwrap();
}

fn events(world: &TestStore, after: &str, limit: u32) -> EventPage {
    let page = world
        .store
        .conversation_events(
            &world.key,
            &world.conversation,
            EventQuery {
                after: Some(after.into()),
                limit: Some(limit),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!page.resync_required);
    assert!(page.snapshot.is_none());
    page
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_message_and_session_events_resume_by_installation_order_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("mixed.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let start = world.cursor();
    message(&world, "before");
    service
        .canonical_session_held(world.key.clone(), invitation(&world), None, None, None)
        .await
        .unwrap();
    message(&world, "after");

    let live = events(&world, &start, 100);
    assert!(!live.has_more);
    let [first, session, last] = live.events.as_slice() else {
        panic!(
            "expected two messages and a single Session delivery, got {} events",
            live.events.len()
        )
    };
    assert!(matches!(&first.data, JournalData::Message(m) if m.body == "before"));
    assert!(matches!(&session.data, JournalData::SessionControl(s) if s.id == "solo"));
    assert!(matches!(&last.data, JournalData::Message(m) if m.body == "after"));
    let middle = events(&world, &first.cursor, 1);
    assert!(middle.has_more);
    assert_eq!(middle.events[0].event_id, session.event_id);
    let epoch = world.store.runtime_epoch().to_owned();
    service.drain_canonical_runtime().await.unwrap();
    drop(service);
    let world = world.reopen();
    assert_ne!(world.store.runtime_epoch(), epoch);
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let mut cursor = start;
    for (index, expected) in live.events.iter().enumerate() {
        let page = events(&world, &cursor, 1);
        assert_eq!(page.has_more, index + 1 < live.events.len());
        assert_eq!(page.events.len(), 1);
        let actual = &page.events[0];
        assert_eq!(actual.event_id, expected.event_id);
        assert_eq!(actual.observed_at, expected.observed_at);
        assert_eq!(actual.data, expected.data);
        cursor = page.cursor;
    }
    assert!(events(&world, &cursor, 1).events.is_empty());
    assert_eq!(
        events(&world, &middle.cursor, 1).events[0].event_id,
        last.event_id
    );
    assert!(events(&world, &last.cursor, 1).events.is_empty());
    service.drain_canonical_runtime().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_recipient_ceiling_resyncs_without_skipping_events_on_reconnect() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("scope.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let before = world.cursor();
    let issue = |recipients| {
        world
            .store
            .issue(
                &world.owner,
                connect_store::Scope {
                    operations: vec!["*".into()],
                    recipients,
                },
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap()
            .id
    };
    let limited = vec![world.owner.clone()];
    let narrow = issue(limited.clone());
    let rotated = issue(limited);
    let request = |credential: &str, cursor: &str| {
        world
            .store
            .conversation_events(
                credential,
                &world.conversation,
                EventQuery {
                    after: Some(cursor.to_owned()),
                    limit: Some(100),
                    ..Default::default()
                },
            )
            .unwrap()
    };
    let reset = request(&narrow, &before);
    assert!(reset.resync_required && reset.snapshot.is_some() && reset.lease.is_none());
    let unchanged = request(&rotated, &reset.cursor);
    assert!(!unchanged.resync_required);
    assert!(unchanged.events.is_empty());
    assert!(unchanged.lease.is_some());
    let widened = request(&world.key, &unchanged.cursor);
    assert!(widened.resync_required && widened.snapshot.is_some());
    assert!(widened.lease.is_none() && widened.events.is_empty());
    let resumed = request(&world.key, &widened.cursor);
    assert!(!resumed.resync_required && resumed.lease.is_some());
    service.drain_canonical_runtime().await.unwrap();
}
