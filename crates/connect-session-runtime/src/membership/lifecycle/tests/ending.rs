use super::*;

#[test]
fn administrative_scope_does_not_restore_a_closed_membership() {
    let (mut m, mut routes) = call();
    let external = crate::membership::tests::admin("other");
    assert!(matches!(
        m.begin_end(&mut routes, &orig("end"), &external, Some(1), 486, "done"),
        Err(Refusal::Forbidden)
    ));
    let ticket = begin(&mut m, &mut routes);
    applied(m.end_joined(&mut routes, &ticket, true));
    let revision = m.revision();
    m.revoke(&mut routes, &revocation("bob", 1)).unwrap();
    assert_eq!(m.revision(), revision);
    let elevated = crate::membership::tests::admin("bob");
    assert!(matches!(
        m.begin_end(&mut routes, &orig("end"), &elevated, Some(1), 486, "done"),
        Err(Refusal::Forbidden)
    ));
}

#[test]
fn a_second_membership_cannot_claim_an_open_owner() {
    let (_, mut first) = call();
    let mut another = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
    assert!(matches!(
        another.open(&mut first, &orig("second"), grant("alice", 1), vec![]),
        Err(Refusal::WrongScope)
    ));
    assert_eq!(another.phase(), Phase::Reserved);
    assert_eq!(first.edges().count(), 2);
}

#[test]
fn matching_public_names_cannot_fence_a_sibling_route_owner() {
    let (mut m, mut first) = call();
    let (other, mut second) = call();
    assert_eq!(m.session(), other.session());
    assert_eq!(m.conversation(), other.conversation());
    assert!(matches!(
        m.begin_end(&mut second, &orig("end"), &a("bob"), Some(1), 486, "done"),
        Err(Refusal::WrongScope)
    ));
    assert_eq!(first.edges().count(), 2);
    assert_eq!(second.edges().count(), 2);
    assert!(m.permits(&p("bob"), Permission::Receive));
    let ticket = begin(&mut m, &mut first);
    assert!(m.end_joined(&mut second, &ticket, true).is_err());
    assert!(m.end_joined(&mut first, &ticket, true).is_ok());
    assert_eq!(second.edges().count(), 2);
}

#[test]
fn equal_grace_clocks_are_not_the_same_owner_or_deadline() {
    let expiring = || {
        let (mut m, mut routes, _) = opened("alice", &[]);
        m.attach(&mut routes, &a("alice"), c("a")).unwrap();
        m.confirm_start(&routes, "c1", "s1", 0).unwrap();
        m.revoke(&mut routes, &revocation("alice", 1)).unwrap();
        let timer = m.grace_timer().unwrap().clone();
        routes.at(timer.at);
        (m, routes, timer)
    };
    let (mut m, mut a_routes, timer) = expiring();
    let (_, mut other, other_timer) = expiring();
    assert_eq!(timer.at, other_timer.at);
    assert!(m.grace_expiry(&mut other, &timer, false).is_err());
    assert!(m.grace_expiry(&mut a_routes, &other_timer, false).is_err());
    assert!(!other.can_release() && !a_routes.can_release());
    m.grace_expiry(&mut a_routes, &timer, false).unwrap();
    assert!(m
        .grace_joined(&mut a_routes, &other_timer, &orig("expired").id, true)
        .is_err());
    m.grace_joined(&mut a_routes, &timer, &orig("expired").id, true)
        .unwrap();
}

fn begin(m: &mut SessionMembership, routes: &mut Session) -> EndJoin {
    let EndDispatch::Join { ticket, effects } = m
        .begin_end(routes, &orig("end"), &a("bob"), Some(1), 486, "done")
        .unwrap()
    else {
        panic!("fresh end")
    };
    assert_eq!(removed_edges(&effects).len(), 2);
    ticket
}

#[test]
fn only_joining_the_exact_original_produces_the_end_fact() {
    let (mut m, mut routes) = call();
    let (mut other, mut other_routes) = call();
    let ticket = begin(&mut m, &mut routes);
    let another = begin(&mut other, &mut other_routes);
    assert!(routes.can_release());
    assert!(m.ending().is_none());
    assert_eq!(m.revision(), 1);
    assert_eq!(m.replay(&orig("end"), &a("bob")), Ok(None));
    assert!(!m.permits(&p("alice"), Permission::Receive));
    assert!(!m.permits(&p("bob"), Permission::Send));
    assert!(m.attach(&mut routes, &a("alice"), c("fresh")).is_err());
    assert!(m.end_joined(&mut routes, &ticket, false).is_err());
    assert!(m.end_joined(&mut routes, &another, true).is_err());
    assert!(m.end_joined(&mut other_routes, &ticket, true).is_err());
    assert!(matches!(
        m.begin_end(&mut routes, &orig("end"), &a("bob"), Some(1), 486, "done"),
        Err(Refusal::Unavailable)
    ));
    let mut changed = orig("end");
    changed.digest.push('x');
    assert!(matches!(
        m.begin_end(&mut routes, &changed, &a("bob"), Some(1), 0, "different"),
        Err(Refusal::Conflict)
    ));
    assert_eq!(m.revision(), 1);
    assert!(m.ending().is_none());
    let d = applied(m.end_joined(&mut routes, &ticket, true));
    assert_eq!(d.revision, 2);
    assert_eq!(d.releases.len(), 3);
    assert_eq!(m.live_participants(), 0);
    let intent = d.intent.unwrap();
    assert_eq!(intent.original, orig("end").id);
    assert_eq!(
        intent.audience,
        ["alice", "bob", "carol"].map(|id| a(id).identity)
    );
    let Fact::SessionEnded {
        by,
        reason_code,
        ending,
        recipients,
    } = intent.fact
    else {
        panic!("wrong fact")
    };
    assert_eq!(by.unwrap().participant, p("bob"));
    assert_eq!(reason_code, 486);
    assert_eq!(&*ending.reason, "done");
    assert_eq!(recipients.len(), 3);
    assert!(recipients.iter().all(|m| m.epoch == 1));
    assert!(m.end_joined(&mut routes, &ticket, true).is_err());
    assert!(matches!(
        m.begin_end(&mut routes, &orig("end"), &a("bob"), Some(1), 486, "done"),
        Ok(EndDispatch::Replay { revision: 2 })
    ));
    assert!(matches!(
        m.begin_end(&mut routes, &orig("end"), &a("alice"), Some(1), 486, "done"),
        Err(Refusal::Forbidden)
    ));
}

#[test]
fn a_closing_session_drops_revoked_epochs_without_rearming_grace() {
    let (mut m, mut routes) = call();
    let ticket = begin(&mut m, &mut routes);
    let removed = m.revoke(&mut routes, &revocation("alice", 1)).unwrap();
    assert_eq!(removed.revision, 2);
    assert!(m.grace_timer().is_none());
    let done = applied(m.end_joined(&mut routes, &ticket, true));
    let fact = done.intent.unwrap();
    assert_eq!((fact.base_revision, fact.revision), (2, 3));
    assert_eq!(fact.audience, [a("bob").identity, a("carol").identity]);
    assert_eq!(done.releases.len(), 2);
}

#[test]
fn an_invitation_or_stale_revision_cannot_end_a_call() {
    let (mut m, mut routes) = call();
    for (name, expected, refusal) in [
        ("bob", None, Refusal::StaleRevision),
        ("bob", Some(0), Refusal::StaleRevision),
        ("carol", Some(1), Refusal::Forbidden),
        ("stranger", Some(1), Refusal::Forbidden),
    ] {
        assert!(
            matches!(m.begin_end(&mut routes, &orig("end"), &a(name), expected, 0, "bye"), Err(error) if error == refusal)
        );
        assert_eq!(routes.edges().count(), 2);
        assert_eq!(m.revision(), 1);
        assert!(m.permits(&p("bob"), Permission::Send));
    }
}

#[test]
fn end_requires_both_v3_steps_in_every_live_engagement() {
    let model = crate::RuntimeModel::compiled();
    for from in [
        EndFrom::Inviting,
        EndFrom::Negotiating,
        EndFrom::Active,
        EndFrom::Grace,
    ] {
        assert!(model.routed_shutdown(from, false).is_err());
        let shutdown = model.routed_shutdown(from, true).unwrap();
        assert!(shutdown.joined(false, true).is_err());
        assert!(shutdown.joined(true, false).is_err());
        shutdown.joined(true, true).unwrap();
        assert!(model.session_end(from, false, Some(3), 3).is_err());
        assert!(model.session_end(from, true, Some(2), 3).is_err());
        let turn = model.session_end(from, true, Some(3), 3).unwrap();
        assert!(turn.joined(false, true).is_err());
        assert!(turn.joined(true, false).is_err());
        turn.joined(true, true).unwrap();
    }
}
