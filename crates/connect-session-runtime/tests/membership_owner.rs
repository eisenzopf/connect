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
