//! A recipient withdrawn between an end's issue and the restart that
//! settles it. The recovered Settlement keeps the signed, frozen audience;
//! only the read-time epoch binding decides who can read the ended event.
use super::*;
use connect_durable::session_journal::Phase;
use connect_protocol::{
    events::{EventQuery, JournalData},
    membership::{MembershipAction, MembershipRequest},
};

fn membership(world: &TestStore, id: &str, revision: u64, change: MembershipAction) {
    world
        .store
        .execute_membership(
            &world.key,
            MembershipRequest {
                operation_id: id.into(),
                conversation_id: world.conversation.clone(),
                expected_revision: revision,
                change,
            },
        )
        .unwrap();
}

/// Every ended event for the solo Session that `key` can read after `cursor`.
fn ended_events(world: &TestStore, key: &str, cursor: &str) -> usize {
    let page = world
        .store
        .conversation_events(
            key,
            &world.conversation,
            EventQuery {
                after: Some(cursor.into()),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!page.resync_required);
    page.events
        .iter()
        .filter(|e| matches!(&e.data, JournalData::SessionEnded(v) if v.session.id == "solo"))
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recipient_withdrawn_before_recovery_cannot_read_the_recovered_end() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("withdrawn.sqlite"));
    let members = |world: &TestStore| {
        world
            .store
            .membership_snapshot(&world.key, &world.conversation)
            .unwrap()
    };
    let before = members(&world);
    let peer = before
        .participants
        .iter()
        .find(|p| p.identity_id != world.owner)
        .unwrap()
        .clone();
    let service = crate::Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap().clone();
    runtime.ensure_session_owner();
    provision(&world.store, &runtime.durable, &world.owner)
        .await
        .unwrap();
    let invite = Request {
        action: Action::Invite {
            participants: vec![peer.identity_id.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
        ..invitation(&world)
    };
    service
        .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
        .await
        .unwrap();
    drop(runtime);
    let cursor = world.cursor();
    let view = world
        .store
        .session_view(&world.key, &world.conversation, "solo")
        .unwrap();
    let command = end_request(&invite, "end", view.topology_revision);
    let issued = interrupt_after_issue(&service, &world, &command).await;

    // Withdraw the peer while this process is stopped: remove it, then
    // admit the same identity again under a new membership epoch.
    let epoch = service
        .canonical_runtime
        .get()
        .unwrap()
        .durable
        .owner_epoch();
    service.drain_canonical_runtime().await.unwrap();
    drop(service);
    let world = world.reopen();
    membership(
        &world,
        "withdraw-peer",
        before.revision,
        MembershipAction::Remove {
            participant_id: peer.participant_id.clone(),
            reason: None,
        },
    );
    membership(
        &world,
        "readmit-peer",
        members(&world).revision,
        MembershipAction::Add {
            identity_id: peer.identity_id.clone(),
            kind: peer.kind.clone(),
            role: peer.role.clone(),
        },
    );
    let readmitted = members(&world)
        .participants
        .into_iter()
        .find(|p| p.identity_id == peer.identity_id)
        .unwrap();
    assert_ne!(readmitted.membership_epoch, peer.membership_epoch);

    let service = crate::Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap().clone();
    assert_ne!(runtime.durable.owner_epoch(), epoch, "a new process epoch");
    runtime.ensure_session_owner();
    runtime.activate_memberships().await.unwrap();

    // The resolver's Settlement carries the signed audience frozen at the
    // issue, including the withdrawn recipient at its original epoch.
    let facts = session_facts(&runtime).await;
    recovered_end(&facts, &issued);
    let settled = &facts[issued.len()].fact;
    assert!(matches!(
        settled.phase,
        Phase::Settlement { terminal: true, .. }
    ));
    let mut audience = settled
        .deliveries
        .iter()
        .map(|d| (d.recipient_k, d.membership_epoch))
        .collect::<Vec<_>>();
    audience.sort_unstable();
    let original = |identity: &str| {
        before
            .participants
            .iter()
            .find(|p| p.identity_id == identity)
            .map(|p| Some(p.membership_epoch as i64))
            .unwrap()
    };
    // Keys 1 and 2 are the owner and the peer, bound in identity order.
    let (owner_k, peer_k) = if world.owner < peer.identity_id {
        (1, 2)
    } else {
        (2, 1)
    };
    let mut expected = vec![
        (owner_k, original(&world.owner)),
        (peer_k, original(&peer.identity_id)),
    ];
    expected.sort_unstable();
    assert_eq!(audience, expected, "the frozen audience is not edited");

    // Read time decides: the current owner reads the ended event once; the
    // readmitted peer, at its new epoch, reads none.
    assert_eq!(ended_events(&world, &world.key, &cursor), 1);
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let peer_key = world
        .store
        .issue(&peer.identity_id, connect_store::Scope::operator(), expiry)
        .unwrap()
        .id;
    assert_eq!(ended_events(&world, &peer_key, &cursor), 0);
    drop(runtime);
    service.drain_canonical_runtime().await.unwrap();
}
