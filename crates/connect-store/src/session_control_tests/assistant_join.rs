use super::*;
use connect_protocol::membership::{MembershipAction, MembershipRequest};
use std::sync::Arc;
use std::time::Duration;

fn accept(f: &Fixture, id: &str, revision: u64) -> Request {
    f.request(
        id,
        Some(revision),
        Action::Accept {
            capabilities: json!({"audio":["opus"]}),
        },
    )
}

#[tokio::test]
async fn assistant_join_is_single_use_and_old_appearances_cannot_claim_a_rejoin() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    f.apply(0, f.invite());
    let actor = f.store.revalidate(&f.keys[1]).unwrap();
    let first = accept(&f, "first", 0);
    let observe = |request| f.store.assistant_join(&actor, request).unwrap();
    assert!(observe(&first).is_none());
    let original = f.apply(1, first.clone());
    let join = observe(&first).unwrap();
    assert!(join.claim());
    assert_eq!(original, f.apply(1, first.clone()));
    assert!(!observe(&first).unwrap().claim());
    let mut wrong = first.clone();
    wrong.by_participant = Some(f.pids[2].clone());
    assert!(observe(&wrong).is_none());
    f.accept(2, 1);
    assert!(Arc::ptr_eq(&join, &observe(&first).unwrap()));
    let leave = |revision| {
        f.request(
            "leave",
            Some(revision),
            Action::Leave {
                participant_id: f.pids[1].clone(),
            },
        )
    };
    let invalid = f
        .store
        .execute(&f.keys[1], &Operation::SessionControl { request: leave(1) });
    assert_eq!(invalid.unwrap_err().code, "conflict");
    assert!(Arc::ptr_eq(&join, &observe(&first).unwrap()));
    let mut leave = leave(2);
    leave.operation_id = "leave-current".into();
    f.apply(1, leave);
    assert!(observe(&first).is_none());
    let mut next = f.request("again", Some(3), f.invite().action);
    if let Action::Invite { participants, .. } = &mut next.action {
        *participants = vec![f.pids[1].clone()];
    }
    f.apply(0, next);
    let second = accept(&f, "second", 4);
    f.apply(1, second.clone());
    // First poll after the rejoin must still see the exact earlier leave.
    tokio::time::timeout(Duration::from_secs(1), join.departed())
        .await
        .unwrap()
        .unwrap();
    assert!(observe(&first).is_none());
    let active = observe(&second).unwrap();
    assert_eq!(join.epoch(), active.epoch());
    assert_ne!(join.job_id(), active.job_id());
    assert!(active.claim() && !join.claim());

    // An administrative removal with the credential still valid is a loss
    // of membership, not a clean Session leave.
    let rev = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "remove".into(),
                conversation_id: f.cid.clone(),
                expected_revision: rev,
                change: MembershipAction::Remove {
                    participant_id: f.pids[1].clone(),
                    reason: None,
                },
            },
        )
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), active.departed())
            .await
            .unwrap()
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert!(f.store.revalidate(&f.keys[1]).is_ok());
    assert!(observe(&second).is_none());
}

#[test]
fn assistant_join_is_never_reconstructed_from_a_historical_accept() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    let request = accept(&f, "accepted", 0);
    f.apply(1, request.clone());
    f.store.load_runtime_memberships().unwrap();
    let actor = f.store.revalidate(&f.keys[1]).unwrap();
    assert!(f.store.assistant_join(&actor, &request).unwrap().is_none());
    // Absence of a job or a cold directory alone cannot displace a live
    // admission. Reentry requires a journaled departure of that appearance.
    let mut next = f.request("again", Some(1), f.invite().action);
    if let Action::Invite { participants, .. } = &mut next.action {
        *participants = vec![f.pids[1].clone()];
    }
    assert_eq!(
        f.store
            .execute(&f.keys[0], &Operation::SessionControl { request: next })
            .unwrap_err()
            .code,
        "conflict"
    );
}
