use super::*;
use crate::membership::tests::admin;

#[test]
fn another_participant_or_manager_cannot_replay_the_original_answer() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let op = orig("accept-bob");
    applied(m.accept(&mut s, &op, &a("bob"), Some(0)));
    for other in [a("carol"), a("alice"), admin("outside")] {
        assert_eq!(
            m.accept(&mut s, &op, &other, Some(0)),
            Err(Refusal::Forbidden)
        );
    }
    assert_eq!(
        m.accept(&mut s, &op, &a("bob"), Some(0)),
        Ok(Answer::Replay { revision: 1 })
    );
    assert_eq!(m.revision(), 1);
    assert_eq!(m.state_of(&p("carol")), Some(PresenceState::Invited));
}

#[test]
fn closing_the_epoch_retires_replay_even_for_an_administrator() {
    let (mut m, mut s) = call();
    m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    let before = m.revision();
    assert_eq!(
        m.accept(&mut s, &orig("acc"), &admin("bob"), Some(0)),
        Err(Refusal::Forbidden)
    );
    assert_eq!(m.revision(), before);
    assert!(!m.permits(&p("bob"), Permission::Send));
}

#[test]
fn a_new_grant_does_not_inherit_the_previous_epochs_reject_receipt() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let op = orig("reject-bob");
    applied(m.reject(&mut s, &op, &a("bob"), None, "busy"));
    assert_eq!(
        m.reject(&mut s, &op, &a("bob"), None, "busy"),
        Ok(Answer::Replay { revision: 1 })
    );
    m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    applied(m.accept(&mut s, &orig("carol"), &a("carol"), Some(1)));
    applied(m.invite(
        &mut s,
        &orig("next"),
        &a("alice"),
        Some(2),
        vec![grant("bob", 2)],
    ));
    assert_eq!(
        m.reject(&mut s, &op, &a("bob"), None, "busy"),
        Err(Refusal::Forbidden)
    );
    assert_eq!(m.revision(), 3);
    assert_eq!(m.state_of(&p("bob")), Some(PresenceState::Invited));
    applied(m.accept(&mut s, &orig("accept-next"), &a("bob"), Some(3)));
}

#[test]
fn the_same_actor_cannot_replay_accept_as_reject_with_the_same_digest() {
    let (mut m, mut s) = call();
    assert_eq!(
        m.reject(&mut s, &orig("acc"), &a("bob"), Some(0), "busy"),
        Err(Refusal::Conflict)
    );
    assert_eq!(m.revision(), 1);
    assert_eq!(s.edges().count(), 2);
}

#[test]
fn manager_replay_needs_current_scope_and_its_own_identity() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    applied(m.accept(&mut s, &orig("accept-bob"), &a("bob"), Some(0)));
    let op = orig("manager-invite");
    applied(m.invite(&mut s, &op, &admin("bob"), Some(1), vec![grant("dave", 1)]));
    assert_eq!(m.replay(&op, &a("bob")), Err(Refusal::Forbidden));
    assert_eq!(m.replay(&op, &admin("carol")), Err(Refusal::Forbidden));
    assert_eq!(m.replay(&op, &admin("bob")), Ok(Some(2)));
    let mut changed = op.clone();
    changed.digest.push('!');
    assert_eq!(m.replay(&changed, &admin("carol")), Err(Refusal::Forbidden));
    assert_eq!(m.replay(&changed, &admin("bob")), Err(Refusal::Conflict));
    assert_eq!(m.revision(), 2);
}

#[test]
fn no_other_session_command_can_recover_an_invitees_receipt() {
    let (mut m, mut s) = call();
    let op = orig("acc");
    let actor = a("alice");
    assert_eq!(
        m.open(&mut s, &op, grant("alice", 1), vec![]),
        Err(Refusal::Forbidden)
    );
    assert_eq!(
        m.invite(&mut s, &op, &actor, Some(1), vec![grant("zoe", 1)]),
        Err(Refusal::Forbidden)
    );
    assert_eq!(
        m.leave(&mut s, &op, &actor, Some(1), &p("bob")),
        Err(Refusal::Forbidden)
    );
    assert_eq!(
        m.set_role(&mut s, &op, &actor, Some(1), &p("bob"), Role::observer()),
        Err(Refusal::Forbidden)
    );
    assert_eq!(
        m.cancel(&mut s, &op, &actor, Some(1), cancel(&p("alice"), "busy")),
        Err(Refusal::Forbidden)
    );
    assert!(matches!(
        m.begin_end(&mut s, &op, &actor, Some(1), 0, "done"),
        Err(Refusal::Forbidden)
    ));
    assert_eq!(m.revision(), 1);
    assert_eq!(s.edges().count(), 2);
}

#[test]
fn a_closing_members_revocation_before_join_cannot_detach_the_epoch_from_its_receipt() {
    let (mut m, mut s) = call();
    let actor = a("bob");
    let op = orig("close");
    let EndDispatch::Join { ticket, .. } = m
        .begin_end(&mut s, &op, &actor, Some(1), 0, "done")
        .unwrap()
    else {
        panic!("missing terminal ticket")
    };
    m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    applied(m.end_joined(&mut s, &ticket, true));
    assert_eq!(m.replay(&op, &actor), Err(Refusal::Forbidden));
    assert!(matches!(
        m.begin_end(&mut s, &op, &actor, Some(1), 0, "done"),
        Err(Refusal::Forbidden)
    ));
}

#[test]
fn a_manager_only_end_rechecks_the_manager_grant_during_join_and_replay() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let op = orig("manager-end");
    let manager = admin("bob");
    let EndDispatch::Join { ticket, .. } = m
        .begin_end(&mut s, &op, &manager, Some(0), 0, "done")
        .unwrap()
    else {
        panic!("missing terminal ticket")
    };
    assert!(matches!(
        m.begin_end(&mut s, &op, &a("bob"), Some(0), 0, "done"),
        Err(Refusal::Forbidden)
    ));
    applied(m.end_joined(&mut s, &ticket, true));
    assert_eq!(m.replay(&op, &a("bob")), Err(Refusal::Forbidden));
    assert!(matches!(
        m.begin_end(&mut s, &op, &manager, Some(0), 0, "done"),
        Ok(EndDispatch::Replay { revision: 1 })
    ));
}

#[test]
fn another_authorized_manager_cannot_replay_the_creators_cancel() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let op = orig("withdraw");
    applied(m.cancel(&mut s, &op, &a("alice"), None, cancel(&p("alice"), "stop")));
    assert_eq!(
        m.cancel(&mut s, &op, &admin("bob"), None, cancel(&p("bob"), "stop")),
        Err(Refusal::Forbidden)
    );
    assert_eq!(
        m.cancel(&mut s, &op, &a("alice"), None, cancel(&p("alice"), "stop")),
        Ok(Answer::Replay { revision: 1 })
    );
}
