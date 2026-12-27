//! A member withdrawn after a Session ends, but before its live hints are
//! authorized, must not cost the remaining members their notification.
use super::*;
use connect_protocol::membership::{MembershipAction, MembershipRequest};

async fn change(r: &Room, credential: &str, id: &str, change: MembershipAction) {
    let revision =
        r.f.server
            .store
            .membership_snapshot(credential, &r.cid)
            .unwrap()
            .revision;
    r.f.server
        .service
        .execute_membership(
            credential.to_owned(),
            MembershipRequest {
                operation_id: id.into(),
                conversation_id: r.cid.clone(),
                expected_revision: revision,
                change,
            },
        )
        .await
        .unwrap();
}

/// The next unsolicited end on a stream that asks for nothing. The client's
/// own receive timeout bounds the wait.
async fn live_end(client: &mut CanonicalClient) -> Value {
    loop {
        let frame = client
            .receive()
            .await
            .expect("a current member never received the live end");
        if frame.kind() == "session.ended" {
            return frame.original().clone();
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Third {
    Stays,
    Withdrawn,
    Readmitted,
}

async fn exercise(third: Third) {
    let mut r = room(guest_scope(), vec![guest_scope()]).await;
    let (mut withdrawn, _, identity) = r.extras.remove(0);
    let pid = r.participants[&identity].clone();
    let owner = r.participants[&r.f.client.identity_id].clone();
    let service = r.f.server.service.clone();
    // The owner's own Store credential; its clients hold signed bearers.
    let admin =
        r.f.server
            .store
            .issue(
                &r.f.client.identity_id,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap()
            .id;

    let held = service.hold_session_hints_for_test().await.unwrap();
    http(&r.f, &r.f.client.credential)
        .await
        .session_command(end(&r.cid, SESSION, "end-three", 2))
        .await
        .unwrap();
    if third != Third::Stays {
        change(
            &r,
            &admin,
            "withdraw",
            MembershipAction::Remove {
                participant_id: pid.clone(),
                reason: None,
            },
        )
        .await;
    }
    if third == Third::Readmitted {
        // The same identity returns under a later epoch. The end is not its.
        change(
            &r,
            &admin,
            "readmit",
            MembershipAction::Add {
                identity_id: identity.clone(),
                kind: connect_protocol::provisioning::IdentityKind::External,
                role: "guest".into(),
            },
        )
        .await;
    }
    drop(held);

    if third == Third::Stays {
        // The control: the same held hints reach all three members.
        assert_eq!(live_end(&mut withdrawn).await["sid"], SESSION);
    }
    for client in [&mut r.host, &mut r.guest] {
        let wire = live_end(client).await;
        assert_eq!(wire["cid"], r.cid);
        assert_eq!(wire["sid"], SESSION);
        assert!(wire.get("in_reply_to").is_none());
        assert_eq!(wire["payload"]["by"], owner);
        assert_eq!(wire["payload"]["reason"], "finished");
        let text = wire.to_string();
        assert!(!text.contains(&pid) && !text.contains(&identity));
    }

    // Every hint for this event has settled once the hold can be retaken. A
    // later reply on the same ordered stream then proves none was sent.
    drop(service.hold_session_hints_for_test().await.unwrap());
    let request = withdrawn.keepalive().await.unwrap();
    while third != Third::Stays {
        let frame = withdrawn.receive().await.unwrap();
        assert_ne!(frame.kind(), "session.ended", "withdrawn member was told");
        if frame.original()["in_reply_to"] == request.as_str() {
            break;
        }
    }
    drop(service);
    withdrawn.close();
    r.guest.close();
    r.host.close();
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_live_end_reaches_current_members_when_one_was_withdrawn() {
    exercise(Third::Withdrawn).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_live_end_is_not_sent_to_a_member_readmitted_after_it() {
    exercise(Third::Readmitted).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_live_end_reaches_every_member_when_none_was_withdrawn() {
    exercise(Third::Stays).await;
}
