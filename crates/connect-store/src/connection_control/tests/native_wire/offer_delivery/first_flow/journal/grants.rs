//! A real first flow publishes the joined/start journal while an already
//! authorized device holds its catalog admission. No media command is retried.
use super::*;
use connect_protocol::native_streams::{Command, Intent};
use std::time::Duration;

async fn observed_roster(
    f: &mut Fixture,
    subscribe: bool,
) -> (
    Arc<d::Durable>,
    Vec<crate::SessionOfferLease>,
    crate::PeerAuthorityRequest,
) {
    let host = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    if !scope
        .operations
        .iter()
        .any(|op| op == "capability.advertise")
    {
        scope.operations.push("capability.advertise".into());
    }
    if subscribe {
        // The default voice-only credential cannot enroll an incoming route.
        scope.operations.push("stream.subscribe".into());
    }
    f.keys[0] = f.store.issue(&host, scope, crate::now() + 600).unwrap().id;
    let (db, signed) = roster(f).await;
    let mut leases = Vec::new();
    for (i, (owner, request)) in signed.iter().enumerate() {
        let (_, audience, handle, effect, lease) =
            issuer::dispatch(f, db.clone(), i, *owner, request).await;
        collision::confirm(f, &db, audience, handle, effect, &lease).await;
        leases.push(lease);
    }
    let mut request = signed.into_iter().next().unwrap().1;
    let target = leases[0].origin();
    request.command = crate::PeerCommand::NativeStream(Intent {
        command: Command::Advertise,
        operation_id: "held-advertisement".into(),
        session_id: target.session_id().into(),
        conversation_id: target.conversation_id().into(),
        connection_id: target.connection_id().into(),
        by_participant: Some(target.participant_id().into()),
        expected_revision: Some(5),
        payload: serde_json::json!({"by_participant": target.participant_id(),
            "trigger":"endpoint-change","capabilities":{}}),
    });
    (db, leases, request)
}

fn admit(f: &Fixture, request: &crate::PeerAuthorityRequest) -> crate::PeerAuthorityGuard {
    f.store
        .admit_session_control_peer(
            request,
            &crate::AuthorityWait::new(Duration::from_secs(1)),
            None,
        )
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn genuine_joins_and_start_keep_the_existing_signed_catalog_authority() {
    let mut f = Fixture::new();
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let (_db, leases, request) = observed_roster(&mut f, false).await;
    let held = admit(&f, &request);
    let plan = f.store.prepare_session_control(&held).unwrap();
    let read = plan.local_update_read(&f.store, &held).unwrap();
    let before = read.target().session.session.clone();
    assert_ne!(before.state, "active");
    for (i, sender) in [1, 2, 0, 3].into_iter().enumerate() {
        flow(&f, &leases[sender]).unwrap();
        let active = i == 3;
        assert_eq!(f.count("session_participant_facts"), (i + 1) as u64);
        assert_eq!(f.count("session_started_facts"), u64::from(active));
        assert!(read.current(), "media authority lost on join {i}");
        assert!(held.current(), "signed grant lost on join {i}");
        let fresh = plan.local_update_read(&f.store, &held).unwrap();
        let view = &fresh.target().session.session;
        assert!(view.revision > before.revision);
        assert_eq!(view.state == "active", active);
        assert_eq!(view.topology_revision, before.topology_revision);
    }
}

#[tokio::test]
async fn failed_join_keeps_the_same_signed_catalog_and_snapshot() {
    let mut f = Fixture::new();
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let (_db, leases, request) = observed_roster(&mut f, false).await;
    let held = admit(&f, &request);
    let plan = f.store.prepare_session_control(&held).unwrap();
    let read = plan.local_update_read(&f.store, &held).unwrap();
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER stop_join BEFORE INSERT ON session_participant_facts
         BEGIN SELECT RAISE(ABORT,'after updating Session revision'); END;",
        )
        .unwrap();
    assert!(matches!(flow(&f,&leases[1]), Err(e) if e.code == "storage-unavailable"));
    assert_eq!(f.count("session_participant_facts"), 0);
    assert!(read.current() && held.current());
    let fresh = plan.local_update_read(&f.store, &held).unwrap();
    assert_eq!(
        fresh.target().session.session.revision,
        read.target().session.session.revision
    );
}

mod fences;
mod late_invitation;
