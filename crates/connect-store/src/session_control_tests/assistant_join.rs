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

// The installed Session owner publishes committed rosters. The retired
// Store-only Session command path cannot create an appearance.
/// The caller and an assistant that is still invited, or has accepted.
fn assistant_roster(f: &Fixture) -> impl Fn(bool) -> crate::RuntimeRoster {
    let c = f.store.connection().unwrap();
    let (conversation_k, tenant): (i64, String) = c
        .query_row(
            "SELECT conversation_k,tenant_id FROM conversations WHERE id=?1",
            [&f.cid],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let host = crate::audience::member(&c, &f.ids[0], &f.cid, true).unwrap();
    let assistant = crate::audience::member(&c, &f.ids[1], &f.cid, true).unwrap();
    drop(c);
    let mut invitation = f.invite();
    if let Action::Invite { participants, .. } = &mut invitation.action {
        *participants = vec![assistant.participant_id.clone()];
    }
    let source = Arc::new(crate::RuntimeInvitation {
        request: invitation,
        gateway_digest: None,
        issuer: host.identity_id.clone(),
        participant: host.participant_id.clone(),
        epoch: host.membership_epoch,
        record_id: "original-invitation".into(),
        resources: vec![assistant.identity_id.clone()],
        targets: vec![(assistant.participant_id.clone(), assistant.membership_epoch)],
    });
    let (cid, sid) = (f.cid.clone(), f.invite().session_id);
    move |present| crate::RuntimeRoster {
        closed: false,
        codec_policy: None,
        record_retention: None,
        terminal_reason_code: None,
        record_connections: Vec::new(),
        counterpart_identity: assistant.identity_id.clone(),
        session: SessionView {
            id: sid.clone(),
            conversation_id: cid.clone(),
            state: if present { "accepted" } else { "invited" }.into(),
            media: vec!["audio".into()],
            intent: Some("conference".into()),
            capabilities_offer: Some(json!({"audio":["opus"]})),
            codec_preferences: Vec::new(),
            is_main: true,
            revision: u64::from(present) + 1,
            topology_revision: u64::from(present),
            created_at: crate::now(),
            updated_at: crate::now(),
            ended_reason: None,
        },
        reconnect_deadline: None,
        initiator_identity: host.identity_id.clone(),
        conversation_k,
        conversation_revision: 0,
        tenant: tenant.clone(),
        members: vec![
            crate::RuntimeRosterMember {
                invitation: None,
                member: host.clone(),
                state: "present".into(),
                role: "participant".into(),
                accepted: None,
            },
            crate::RuntimeRosterMember {
                invitation: Some(source.clone()),
                member: assistant.clone(),
                state: if present { "present" } else { "invited" }.into(),
                role: "participant".into(),
                accepted: present.then(|| json!({"audio":["opus"]})),
            },
        ],
    }
}

#[tokio::test]
async fn a_removed_unclaimed_acceptance_cannot_start_even_with_a_retained_handle() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    let roster = assistant_roster(&f);
    let actor = f.store.revalidate(&f.keys[1]).unwrap();
    let request = accept(&f, "accepted-before-loss", 0);
    for present in [false, true] {
        f.store.publish_runtime_roster(roster(present)).unwrap();
        assert_eq!(
            f.store.assistant_join(&actor, &request).unwrap().is_some(),
            present
        );
    }
    let join = f.store.assistant_join(&actor, &request).unwrap().unwrap();
    let revision = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .revision;
    let removal = MembershipRequest {
        operation_id: "remove-before-claim".into(),
        conversation_id: f.cid.clone(),
        expected_revision: revision,
        change: MembershipAction::Remove {
            participant_id: f.pids[1].clone(),
            reason: None,
        },
    };
    let mut wrong = removal.clone();
    wrong.operation_id = "refused-removal".into();
    wrong.expected_revision += 1;
    assert!(f.store.execute_membership(&f.keys[0], wrong).is_err());
    assert!(join.current());
    f.store
        .execute_membership(&f.keys[0], removal.clone())
        .unwrap();
    f.store.execute_membership(&f.keys[0], removal).unwrap();
    assert!(!join.current());
    assert!(!join.claim());
    assert!(f.store.assistant_join(&actor, &request).unwrap().is_none());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), join.departed())
            .await
            .unwrap()
            .unwrap_err()
            .code,
        "forbidden"
    );
}

/// The assistant's own right to work in the call follows a lost change like
/// any other. It ends with a leave that was lost, and only with that.
#[tokio::test]
async fn a_lost_leave_ends_the_assistants_own_appearance() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    let roster = assistant_roster(&f);
    for present in [false, true] {
        f.store.publish_runtime_roster(roster(present)).unwrap();
    }
    let actor = f.store.revalidate(&f.keys[1]).unwrap();
    let request = accept(&f, "accepted-before-lost-leave", 0);
    let join = f.store.assistant_join(&actor, &request).unwrap().unwrap();
    let lose = |who: usize| {
        let mut next = roster(true);
        next.members[who].state = "left".into();
        next.session.revision += 1;
        next.session.topology_revision += 1;
        let sid = next.session.id.clone();
        f.store.lose_runtime_roster(&sid, Some(next), true).unwrap();
    };
    lose(0);
    assert!(join.current(), "somebody else left");
    lose(1);
    assert!(!join.current() && !join.claim());
    assert!(f.store.assistant_join(&actor, &request).unwrap().is_none());
    tokio::time::timeout(Duration::from_secs(1), join.departed())
        .await
        .unwrap()
        .expect("a leave is not a loss of membership");
}

/// An admitted leave or end waits for its record. Nobody who goes has media
/// meanwhile, whatever rosters still name them, and nobody else loses theirs.
/// A recorded departure and a later invitation give media again.
#[test]
fn whoever_goes_stays_silent_until_the_departure_is_recorded() {
    for everybody in [false, true] {
        let f = Fixture::new();
        f.store.load_runtime_memberships().unwrap();
        let roster = assistant_roster(&f);
        let sid = f.invite().session_id;
        let revision = std::cell::Cell::new(0);
        let publish = |state: &str| {
            revision.set(revision.get() + 1);
            let mut next = roster(true);
            next.members[0].state = state.into();
            next.session.revision = revision.get() + 1;
            next.session.topology_revision = revision.get();
            f.store.publish_runtime_roster(next).unwrap();
        };
        let granted = |who: usize| {
            let c = f.store.connection().unwrap();
            crate::runtime_membership::adapters::granted(&c, &sid, &f.pids[who], 1)
                .ok()
                .map(|(_, grant)| grant)
        };
        publish("present");
        let (goes, stays) = (granted(0).unwrap(), granted(1).unwrap());
        assert!(goes.current() && stays.current());
        let who = (!everybody).then(|| f.pids[0].as_str());
        f.store.silence_runtime_roster(&sid, who).unwrap();
        assert!(goes.terminal(), "sound goes on");
        assert_eq!(stays.current(), !everybody);
        // The record of the earlier change, and every one after a failed save.
        for _ in 0..3 {
            publish("present");
            assert!(granted(0).is_none(), "a later roster gave media back");
            assert_eq!(granted(1).is_some(), !everybody);
            assert_eq!(stays.current(), !everybody);
        }
        if everybody {
            continue;
        }
        for (state, heard) in [("left", false), ("invited", false), ("present", true)] {
            publish(state);
            assert_eq!(granted(0).is_some(), heard, "{state}");
            assert!(stays.current(), "{state}");
        }
        assert!(!goes.current(), "an ended grant came back");
    }
}
