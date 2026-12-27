use super::*;
use crate::membership::INTERRUPTED;

#[test]
fn the_server_ends_a_half_switched_session_as_nobody() {
    let (mut m, mut routes) = call();
    let (held, effects) = m.interrupt(&mut routes).unwrap();
    assert_eq!(removed_edges(&effects).len(), 2);
    assert!(!m.permits(&p("alice"), Permission::Receive));
    assert!(!m.permits(&p("bob"), Permission::Send));
    assert!(m.attach(&mut routes, &a("alice"), c("fresh")).is_err());
    assert!(m.ending().is_none());

    // Asking again names the same interruption and removes nothing twice.
    let (again, effects) = m.interrupt(&mut routes).unwrap();
    assert!(effects.is_empty());
    let id = orig(INTERRUPTED).id;
    assert!(matches!(
        m.interruption_joined(&mut routes, &held, &id, false),
        Err(Refusal::WrongState)
    ));
    let ended = m
        .interruption_joined(&mut routes, &again, &id, true)
        .unwrap();
    assert!(ended.intent.is_some());
    let ending = m.ending().unwrap();
    assert_eq!(&*ending.reason, INTERRUPTED);
    assert!(m
        .interruption_joined(&mut routes, &held, &id, true)
        .is_err());
}

#[test]
fn an_interruption_does_not_replace_an_end_that_already_began() {
    let (mut m, mut routes) = call();
    let EndDispatch::Join { ticket, .. } = m
        .begin_end(&mut routes, &orig("end"), &a("bob"), Some(1), 486, "done")
        .unwrap()
    else {
        panic!("fresh end")
    };
    assert!(matches!(m.interrupt(&mut routes), Err(Refusal::WrongState)));
    applied(m.end_joined(&mut routes, &ticket, true));
    assert_eq!(&*m.ending().unwrap().reason, "done");
}

#[test]
fn an_interruption_belongs_to_one_route_owner() {
    let (mut m, mut routes) = call();
    let (mut other, mut other_routes) = call();
    assert!(matches!(
        m.interrupt(&mut other_routes),
        Err(Refusal::WrongScope)
    ));
    assert_eq!(other_routes.edges().count(), 2);
    let (held, _) = m.interrupt(&mut routes).unwrap();
    let (foreign, _) = other.interrupt(&mut other_routes).unwrap();
    let id = orig(INTERRUPTED).id;
    assert!(m
        .interruption_joined(&mut routes, &foreign, &id, true)
        .is_err());
    assert!(m.interruption_joined(&mut routes, &held, &id, true).is_ok());
}

#[test]
fn the_end_waits_for_a_cut_that_is_still_in_flight() {
    let (mut m, mut s, attempt) = switching_handoff();
    let (held, effects) = m.interrupt(&mut s).unwrap();
    assert!(!removed_edges(&effects).is_empty());
    let id = orig(INTERRUPTED).id;
    // The media engine may still answer this cut.
    m.interrupt(&mut s).unwrap();
    assert!(!s.can_release());
    assert!(m.interruption_joined(&mut s, &held, &id, true).is_err());
    s.complete_cut(&attempt, crate::CutOutcome::Uncertain, 11)
        .unwrap();
    // It has answered, and only the end can settle what it said.
    assert!(!s.can_release());
    m.interrupt(&mut s).unwrap();
    assert!(s.can_release());
    m.interruption_joined(&mut s, &held, &id, true).unwrap();
}

#[test]
#[cfg(feature = "store-projection")]
fn an_uncertain_device_move_still_holds_the_end() {
    let (mut m, mut s, plan) = moving_call();
    s.complete_cut(&plan.attempt, crate::CutOutcome::Uncertain, 11)
        .unwrap();
    m.interrupt(&mut s).unwrap();
    assert!(!s.can_release());
}
