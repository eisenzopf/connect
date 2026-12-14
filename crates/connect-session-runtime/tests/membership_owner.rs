#![allow(clippy::unwrap_used)]
//! The transition projection cannot open a second path around membership.
use connect_session_runtime::{membership::*, *};

fn original(name: &str) -> Original {
    Original {
        id: OriginalId::new(name).unwrap(),
        digest: format!("intent-{name}"),
    }
}

fn grant(name: &str) -> Grant {
    Grant {
        conversation: ConversationId::new("room").unwrap(),
        session: SessionId::new("call").unwrap(),
        participant: ParticipantId::new(name).unwrap(),
        identity: IdentityId::new(name).unwrap(),
        epoch: 1,
        role: Role::participant(),
    }
}

fn roster() -> SessionMembership {
    let grant = grant("host");
    SessionMembership::new(grant.conversation, grant.session, SessionLimits::default())
}

fn open(routes: &mut Session) -> SessionMembership {
    let mut owner = roster();
    owner
        .open(routes, &original("open"), grant("host"), vec![])
        .unwrap();
    owner
}

#[test]
fn a_new_roster_binds_its_conversation_before_any_store_projection() {
    let mut routes = Session::new(8);
    let owner = open(&mut routes);
    assert_eq!(
        routes.project_topology("foreign", 2),
        Err(MoveError::NotPermitted)
    );
    assert_eq!(routes.conversation(), Some(owner.conversation().as_str()));
    assert_eq!(routes.topology_revision(), owner.revision());
}

#[test]
fn a_late_invitation_cannot_be_accepted_through_a_projected_permit() {
    let mut routes = Session::new(8);
    let mut owner = open(&mut routes);
    let guest = grant("later");
    let actor = Actor::member(grant("host").identity);
    owner
        .invite(
            &mut routes,
            &original("invite"),
            &actor,
            Some(0),
            vec![guest.clone()],
        )
        .unwrap();
    assert_eq!(
        routes.project_permit(&guest.participant, 1),
        Err(MoveError::NotPermitted)
    );
    assert!(routes.permit_of(&guest.participant).is_none());
    assert_eq!(routes.topology_revision(), 1);
    assert_eq!(
        routes.project_topology("room", 7),
        Err(MoveError::NotPermitted)
    );
    owner
        .accept(
            &mut routes,
            &original("accept"),
            &Actor::member(guest.identity),
            Some(1),
        )
        .unwrap();
    assert_eq!(routes.permit_of(&guest.participant).unwrap().epoch, 1);
}

#[test]
fn a_projected_guest_cannot_survive_the_installation_of_an_unrelated_roster() {
    let mut routes = Session::new(8);
    let guest = grant("other");
    routes.project_permit(&guest.participant, 1).unwrap();
    let mut owner = roster();
    assert!(matches!(
        owner.open(&mut routes, &original("open"), grant("host"), vec![]),
        Err(Refusal::WrongScope)
    ));
    assert_eq!(owner.phase(), Phase::Reserved);
    assert!(routes.permit_of(&grant("host").participant).is_none());
    assert_eq!(routes.permit_of(&guest.participant).unwrap().epoch, 1);
}

/// Same one-Session sequence as Store's invitation_plan. This exercises
/// ownership and correlation without constructing a Store or an SQL fixture.
#[test]
fn one_session_reinvite_rejects_the_old_reply_and_replays_without_another_decision() {
    let mut routes = Session::new(8);
    let mut owner = roster();
    let guest = grant("first");
    let target = Actor::member(guest.identity.clone());
    let host = Actor::member(grant("host").identity);
    owner
        .open(
            &mut routes,
            &original("open"),
            grant("host"),
            vec![guest.clone(), grant("second"), grant("third")],
        )
        .unwrap();
    let old = owner.pending_invitation(&target).unwrap();
    owner
        .reply(
            &mut routes,
            &original("accept"),
            &target,
            Some(0),
            &old,
            InvitationReply::Accept,
        )
        .unwrap();
    owner
        .leave(
            &mut routes,
            &original("leave"),
            &target,
            Some(1),
            &guest.participant,
        )
        .unwrap();
    assert!(routes.permit_of(&guest.participant).is_none());
    let issue = original("reinvite");
    let issued = owner
        .invite(&mut routes, &issue, &host, Some(2), vec![guest.clone()])
        .unwrap();
    assert!(issued.decision().is_some());
    assert_eq!(owner.revision(), 3);
    assert_eq!(
        owner
            .invite(&mut routes, &issue, &host, Some(2), vec![guest.clone()])
            .unwrap(),
        Answer::Replay { revision: 3 }
    );
    assert!(owner
        .reply(
            &mut routes,
            &original("stale"),
            &target,
            Some(3),
            &old,
            InvitationReply::Accept
        )
        .is_err());
    assert_eq!(owner.revision(), 3);
    assert!(routes.permit_of(&guest.participant).is_none());
    let current = owner.pending_invitation(&target).unwrap();
    owner
        .reply(
            &mut routes,
            &original("accept-again"),
            &target,
            Some(3),
            &current,
            InvitationReply::Accept,
        )
        .unwrap();
    assert_eq!(owner.revision(), 4);
    assert_eq!(
        routes.permit_of(&guest.participant).unwrap().epoch,
        guest.epoch
    );
}
