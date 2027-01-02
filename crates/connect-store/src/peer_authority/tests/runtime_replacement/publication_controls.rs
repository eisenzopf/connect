//! A control permission belongs to its exact audience, not to one roster.
use super::*;
use crate::runtime_membership::{Access, ConnectionScope, Generation};

fn control(f: &Fixture, original: &RuntimeReplacement) -> Generation {
    let actor = f.store.revalidate(&f.user).unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let scope = ConnectionScope {
        tenant: &original.tenant,
        conversation: &original.conversation,
        session: &original.session,
        participant: &original.participant,
        epoch: original.epoch,
        subjects: std::slice::from_ref(&original.owner),
        epochs: Some(&[(original.participant.clone(), original.epoch)]),
    };
    owner.memberships.connection(&actor, scope).unwrap()
}

/// The permission to switch one's own microphone or camera. It asks for the
/// people whom the offer names and not for a fixed audience.
fn gate(f: &Fixture, original: &RuntimeReplacement, access: Access) -> Generation {
    let actor = f.store.revalidate(&f.user).unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let scope = ConnectionScope {
        tenant: &original.tenant,
        conversation: &original.conversation,
        session: &original.session,
        participant: &original.participant,
        epoch: original.epoch,
        subjects: std::slice::from_ref(&original.owner),
        epochs: None,
    };
    let index = &owner.memberships;
    index.connection_control(&actor, scope, access).unwrap()
}

/// The roster before its first media flow, and what the owner publishes next.
fn waiting(f: &Fixture, original: &RuntimeReplacement) -> crate::RuntimeRoster {
    let mut waiting = roster(f, original, 2);
    waiting.session.state = "accepted".into();
    waiting
}

fn started(f: &Fixture, original: &RuntimeReplacement) -> crate::RuntimeRoster {
    let mut started = roster(f, original, 2);
    started.session.revision += 1;
    started.session.updated_at += 1;
    started
}

#[test]
fn a_held_control_permission_survives_the_start_of_the_call() {
    let (f, original) = setup();
    let before = waiting(&f, &original);
    f.store.publish_runtime_roster(before).unwrap();
    let held = control(&f, &original);
    let next = started(&f, &original);
    f.store.publish_runtime_roster(next).unwrap();
    assert!(held.current());
    assert!(control(&f, &original).same(&held));
}

#[test]
fn a_start_that_also_changes_who_may_do_what_withdraws_it() {
    type Change = fn(&mut crate::RuntimeRoster);
    let changes: [(&str, Change); 5] = [
        ("role", |next| next.members[1].role = "observer".into()),
        ("member", |next| next.members[1].state = "left".into()),
        ("epoch", |next| next.members[1].member.membership_epoch += 1),
        ("topology", |next| next.session.topology_revision += 1),
        ("grace", |next| {
            next.reconnect_deadline = Some(crate::now() + 30);
        }),
    ];
    for (name, change) in changes {
        let (f, original) = setup();
        let before = waiting(&f, &original);
        f.store.publish_runtime_roster(before).unwrap();
        let held = control(&f, &original);
        let mut next = started(&f, &original);
        change(&mut next);
        f.store.publish_runtime_roster(next).unwrap();
        assert!(!held.current(), "{name}");
    }
}

/// Somebody else's new device takes their place. Nobody's rights change.
#[test]
fn a_held_control_permission_survives_the_cut_of_a_device_move_and_nothing_more() {
    type Change = fn(&mut crate::RuntimeRoster);
    let changes: [(&str, bool, Change); 7] = [
        ("the cut alone", true, |_| {}),
        ("role", false, |next| {
            next.members[1].role = "observer".into();
        }),
        ("member", false, |next| {
            next.members[1].state = "left".into();
        }),
        ("epoch", false, |next| {
            next.members[1].member.membership_epoch += 1;
        }),
        ("a second cut", false, |next| {
            next.session.topology_revision += 1;
        }),
        ("another revision", false, |next| next.session.revision += 1),
        ("grace", false, |next| {
            next.reconnect_deadline = Some(crate::now() + 30);
        }),
    ];
    for (name, kept, change) in changes {
        let (f, original) = setup();
        let running = roster(&f, &original, 2);
        f.store.publish_runtime_roster(running).unwrap();
        let held = control(&f, &original);
        let muting = gate(&f, &original, Access::Gate);
        let leaving = gate(&f, &original, Access::End);
        let ordinary = gate(&f, &original, Access::Roster);
        let mut next = started(&f, &original);
        next.session.topology_revision += 1;
        change(&mut next);
        f.store.publish_runtime_roster(next).unwrap();
        assert_eq!(held.current(), kept, "{name}");
        assert_eq!(muting.current(), kept, "{name}");
        assert_eq!(leaving.current(), kept, "{name}");
        assert!(!ordinary.current(), "{name}");
    }
}
