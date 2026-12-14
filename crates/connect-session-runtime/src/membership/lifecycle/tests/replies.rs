use super::*;
use crate::membership::tests::admin;

#[test]
fn a_delayed_reject_cannot_consume_another_invitation_to_the_same_epoch() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol", "dave"]);
    let bob = a("bob");
    let first = m.pending_invitation(&bob).unwrap();
    let op = orig("first-reject");
    let reject =
        |m: &mut SessionMembership, s: &mut Session, id: &Original, target: &PendingInvitation| {
            let expected = (id != &op).then_some(m.revision());
            m.reply(
                s,
                id,
                &bob,
                expected,
                target,
                InvitationReply::Reject("busy"),
            )
        };
    let original = applied(reject(&mut m, &mut s, &op, &first));
    let Fact::InvitationRejected { source, .. } = original.intent.unwrap().fact else {
        panic!("wrong fact")
    };
    assert_eq!(source.original, orig("open").id);
    applied(m.accept(&mut s, &orig("active"), &a("dave"), Some(1)));
    applied(m.invite(
        &mut s,
        &orig("second"),
        &a("alice"),
        Some(2),
        vec![grant("bob", 1)],
    ));
    let next = m.pending_invitation(&bob).unwrap();
    assert_eq!(
        reject(&mut m, &mut s, &op, &first),
        Ok(Answer::Replay { revision: 1 })
    );
    assert_eq!(reject(&mut m, &mut s, &op, &next), Err(Refusal::Conflict));
    let fresh = orig("late-reject");
    assert_eq!(
        reject(&mut m, &mut s, &fresh, &first),
        Err(Refusal::WrongState)
    );
    assert_eq!(m.replay(&fresh, &bob), Ok(None));
    assert_eq!(m.revision(), 3);
    assert_eq!(m.state_of(&p("bob")), Some(PresenceState::Invited));
    let d = applied(reject(&mut m, &mut s, &fresh, &next));
    let Fact::InvitationRejected { source, .. } = d.intent.unwrap().fact else {
        panic!("wrong fact")
    };
    assert_eq!(
        (source.original.clone(), source.revision),
        (orig("second").id, 3)
    );
    assert_eq!(m.state_of(&p("carol")), Some(PresenceState::Invited));
}

#[test]
fn same_names_on_another_owner_and_siblings_on_one_source_are_distinct() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let (other, _, _) = opened("alice", &["bob", "carol"]);
    let bob = a("bob");
    let target = m.pending_invitation(&bob).unwrap();
    let sibling = m.pending_invitation(&a("carol")).unwrap();
    let foreign = other.pending_invitation(&bob).unwrap();
    let op = orig("reply");
    for wrong in [&foreign, &sibling] {
        assert_eq!(
            m.reply(&mut s, &op, &bob, Some(0), wrong, InvitationReply::Accept),
            Err(Refusal::WrongState)
        );
        assert_eq!(m.revision(), 0);
        assert_eq!(m.replay(&op, &bob), Ok(None));
    }
    let done = applied(m.reply(&mut s, &op, &bob, Some(0), &target, InvitationReply::Accept));
    let Fact::InvitationAccepted { source, epoch, .. } = done.intent.unwrap().fact else {
        panic!("wrong fact")
    };
    assert_eq!((source.original.clone(), epoch), (orig("open").id, 1));
    assert_eq!(
        m.reply(
            &mut s,
            &op,
            &bob,
            Some(0),
            &foreign,
            InvitationReply::Accept
        ),
        Err(Refusal::Conflict)
    );
    assert_eq!(
        m.reply(&mut s, &op, &bob, Some(0), &target, InvitationReply::Accept),
        Ok(Answer::Replay { revision: 1 })
    );
    applied(m.reply(
        &mut s,
        &orig("other"),
        &a("carol"),
        Some(1),
        &sibling,
        InvitationReply::Accept,
    ));
    assert_eq!(m.revision(), 2);
}

#[test]
fn a_rejoined_manager_cannot_revive_their_retired_invitation() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let bob = admin("bob");
    let guest = a("guest");
    applied(m.accept(&mut s, &orig("active"), &bob, Some(0)));
    applied(m.invite(
        &mut s,
        &orig("manager-invite"),
        &bob,
        Some(1),
        vec![grant("guest", 1)],
    ));
    let original = m.pending_invitation(&guest).unwrap();
    m.revoke(&mut s, &revocation("bob", 1)).unwrap();
    applied(m.invite(
        &mut s,
        &orig("manager-back"),
        &a("alice"),
        Some(3),
        vec![grant("bob", 2)],
    ));
    let op = orig("guest-answer");
    assert_eq!(
        m.reply(
            &mut s,
            &op,
            &guest,
            Some(4),
            &original,
            InvitationReply::Accept
        ),
        Err(Refusal::Forbidden)
    );
    assert_eq!(
        m.reject(&mut s, &op, &guest, Some(4), "busy"),
        Err(Refusal::Forbidden)
    );
    assert_eq!(m.replay(&op, &guest), Ok(None));
    assert_eq!(m.revision(), 4);
    applied(m.accept(&mut s, &orig("independent"), &a("carol"), Some(4)));
}

#[test]
fn a_known_issuers_epoch_must_still_be_current_on_replay() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    let op = orig("reply");
    let target = m.pending_invitation(&a("bob")).unwrap();
    applied(m.accept(&mut s, &op, &a("bob"), Some(0)));
    m.revoke(&mut s, &revocation("alice", 1)).unwrap();
    let before = m.revision();
    assert_eq!(m.replay(&op, &a("bob")), Err(Refusal::Forbidden));
    assert_eq!(
        m.reply(
            &mut s,
            &op,
            &a("bob"),
            Some(0),
            &target,
            InvitationReply::Accept
        ),
        Err(Refusal::Forbidden)
    );
    assert_eq!(m.revision(), before);
}

#[test]
fn an_external_manager_can_issue_under_their_own_scope_only() {
    let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
    applied(m.accept(&mut s, &orig("active"), &a("bob"), Some(0)));
    let op = orig("invite");
    applied(m.invite(
        &mut s,
        &op,
        &admin("external"),
        Some(1),
        vec![grant("guest", 1)],
    ));
    assert_eq!(m.replay(&op, &a("external")), Err(Refusal::Forbidden));
    assert_eq!(m.replay(&op, &admin("external")), Ok(Some(2)));
    let guest = a("guest");
    let target = m.pending_invitation(&guest).unwrap();
    applied(m.reply(
        &mut s,
        &orig("yes"),
        &guest,
        Some(2),
        &target,
        InvitationReply::Accept,
    ));
    assert_eq!(m.revision(), 3);
}
