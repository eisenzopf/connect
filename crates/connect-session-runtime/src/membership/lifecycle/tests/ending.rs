use super::*;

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
    assert_eq!(m.replay(&orig("end")), Ok(None));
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
    let removed = m.revoke(&mut routes, &revocation("alice", 1));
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
        assert!(model.session_end(from, false, Some(3), 3).is_err());
        assert!(model.session_end(from, true, Some(2), 3).is_err());
        let turn = model.session_end(from, true, Some(3), 3).unwrap();
        assert!(turn.joined(false, true).is_err());
        assert!(turn.joined(true, false).is_err());
        turn.joined(true, true).unwrap();
    }
}
