use super::*;

#[test]
fn only_an_active_roster_reserves_an_additional_issue() {
    let (mut owner, mut routes, _) = opened("alice", &["bob"]);
    let issue = orig("more");
    let alice = a("alice");
    let guest = grant("guest", 1);
    assert_eq!(
        owner.invite(&mut routes, &issue, &alice, Some(0), vec![guest.clone()]),
        Err(Refusal::WrongState)
    );
    assert_eq!(owner.revision(), 0);
    assert!(owner.presence(&guest.participant).is_none());
    applied(owner.accept(&mut routes, &orig("yes"), &a("bob"), Some(0)));
    for (actor, revision, error) in [
        (a("bob"), Some(1), Refusal::Forbidden),
        (alice.clone(), None, Refusal::StaleRevision),
        (alice.clone(), Some(0), Refusal::StaleRevision),
    ] {
        assert_eq!(
            owner.invite(&mut routes, &issue, &actor, revision, vec![guest.clone()]),
            Err(error)
        );
    }
    assert_eq!(owner.revision(), 1);
    assert_eq!(owner.replay(&issue, &alice), Ok(None));
    assert_eq!(
        applied(owner.invite(&mut routes, &issue, &alice, Some(1), vec![guest])).revision,
        2
    );
    owner.lost_last(&routes, false);
    assert!(owner.grace_timer().is_none());
    owner.confirm_start(&routes, "c1", "s1", 2).unwrap();
    owner.lost_last(&routes, true);
    assert!(owner.grace_timer().is_some());
    assert_eq!(
        owner.invite(
            &mut routes,
            &orig("grace"),
            &alice,
            Some(2),
            vec![grant("other", 2)]
        ),
        Err(Refusal::WrongState)
    );
    assert_eq!(owner.revision(), 2);
}

#[test]
fn first_and_additional_refuse_capacity_or_aliases_before_reserving_any_target() {
    let mut owner = SessionMembership::new(
        cid("c1"),
        sid("s1"),
        SessionLimits {
            participants: 2,
            ..Default::default()
        },
    );
    let mut routes = Session::new(4);
    let first = orig("first");
    let host = grant("alice", 1);
    let guests = vec![grant("bob", 1), grant("carol", 1)];
    assert_eq!(
        owner.open(&mut routes, &first, host.clone(), guests.clone()),
        Err(Refusal::Capacity)
    );
    let mut alias = grant("other", 1);
    alias.identity = host.identity.clone();
    assert_eq!(
        owner.open(&mut routes, &first, host.clone(), vec![alias.clone()]),
        Err(Refusal::InvalidRequest)
    );
    assert_eq!(owner.phase(), Phase::Reserved);
    assert_eq!(owner.live_participants(), 0);
    let d = applied(owner.open(&mut routes, &first, host, vec![]));
    owner
        .confirm_invitation_delivery(None, &d.intent.unwrap(), true)
        .unwrap();
    let next = orig("next");
    assert_eq!(
        owner.invite(&mut routes, &next, &a("alice"), Some(0), guests),
        Err(Refusal::Capacity)
    );
    assert_eq!(
        owner.invite(&mut routes, &next, &a("alice"), Some(0), vec![alias]),
        Err(Refusal::WrongState)
    );
    assert_eq!(owner.revision(), 0);
    assert_eq!(owner.live_participants(), 1);
    assert_eq!(owner.replay(&next, &a("alice")), Ok(None));
}

#[test]
fn only_the_complete_original_issue_can_publish_after_the_writer_applies() {
    let (owner, _routes, d) = opened("alice", &["bob", "carol"]);
    let intent = d.intent.unwrap();
    assert!(owner
        .confirm_invitation_delivery(None, &intent, false)
        .is_err());
    let mut foreign = intent.clone();
    foreign.original = orig("unrelated").id;
    assert!(owner
        .confirm_invitation_delivery(None, &foreign, true)
        .is_err());
    for mutation in ["epoch", "omit", "duplicate"] {
        let mut stale = intent.clone();
        let Fact::SessionOpened { invited, .. } = &mut stale.fact else {
            panic!("open")
        };
        match mutation {
            "epoch" => invited[0].1 += 1,
            "omit" => {
                invited.pop();
            }
            _ => invited[0] = invited[1].clone(),
        }
        assert!(owner
            .confirm_invitation_delivery(None, &stale, true)
            .is_err());
    }
    owner
        .confirm_invitation_delivery(None, &intent, true)
        .unwrap();
}

#[test]
fn departed_appearance_refuses_an_older_epoch_or_substituted_identity_before_staging() {
    let mut owner = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
    let mut routes = Session::new(8);
    let guest = grant("guest", 3);
    applied(owner.open(
        &mut routes,
        &orig("open"),
        grant("alice", 1),
        vec![guest.clone()],
    ));
    applied(owner.accept(&mut routes, &orig("accept"), &a("guest"), Some(0)));
    applied(owner.leave(
        &mut routes,
        &orig("depart"),
        &a("guest"),
        Some(1),
        &guest.participant,
    ));
    let issue = orig("next");
    let mut foreign = guest.clone();
    foreign.identity = a("other").identity;
    for stale in [grant("guest", 2), foreign] {
        assert_eq!(
            owner.invite(&mut routes, &issue, &a("alice"), Some(2), vec![stale]),
            Err(Refusal::StaleEpoch)
        );
        assert_eq!(owner.revision(), 2);
        assert_eq!(owner.replay(&issue, &a("alice")), Ok(None));
    }
    applied(owner.invite(&mut routes, &issue, &a("alice"), Some(2), vec![guest]));
}

#[test]
fn solo_acceptance_does_not_issue_an_invitation_and_replay_cannot_reopen_the_roster() {
    let (mut owner, mut routes, opened) = opened("alice", &[]);
    assert_eq!(owner.phase(), Phase::Accepted);
    assert_eq!(owner.live_participants(), 1);
    let intent = opened.intent.unwrap();
    assert!(matches!(
        &intent.fact,
        Fact::SessionOpened { invited, phase: Phase::Accepted, .. } if invited.is_empty()
    ));
    let first = orig("open");
    let next = orig("more");
    assert_eq!(
        owner.invite(&mut routes, &next, &a("alice"), Some(0), vec![]),
        Err(Refusal::InvalidRequest)
    );
    assert_eq!(owner.revision(), 0);
    applied(owner.invite(
        &mut routes,
        &next,
        &a("alice"),
        Some(0),
        vec![grant("bob", 1)],
    ));
    applied(owner.accept(&mut routes, &orig("yes"), &a("bob"), Some(1)));
    let replay = owner.open(&mut routes, &first, grant("alice", 1), vec![]);
    assert_eq!(replay, Ok(Answer::Replay { revision: 0 }));
    assert_eq!(owner.live_participants(), 2);
    assert_eq!(owner.revision(), 2);
}
