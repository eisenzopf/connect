//! No sockets or SIP stack. Check the role and tenant that the move
//! would place on its private Core reservation.
use super::*;
use crate::telephone_replacement::authority::bind_target;

#[test]
fn installed_route_keeps_logical_identity_and_epoch_on_the_same_installation() {
    let mut prepared = view();
    prepared.session.actor.role = "observer".into();
    prepared.session.actor.membership_epoch = 7;
    prepared.session.conversation_revision = 9;
    let original = crate::canonical_runtime::current_member(&actor(), &prepared.session).unwrap();
    let route = || {
        let mut principal = actor();
        principal.subject = "route-owner".into();
        principal.scopes.push("sip_dial".into());
        principal
    };
    let bind = |p, id| {
        bind_target(
            p,
            id,
            "desk",
            "telephone",
            "sip:101@example.invalid",
            &original,
        )
    };
    let bound = bind(route(), "identity").unwrap();
    assert_eq!(bound.principal.subject, "route-owner");
    assert_eq!(bound.member.identity(), original.identity());
    assert_eq!(bound.member.epoch(), 7);
    assert_eq!(bound.member.participant(), original.participant());
    assert_eq!(bound.member.default_role(), original.default_role());
    assert_eq!(bound.endpoint.identity(), original.identity());
    assert_eq!(bound.endpoint.device().as_str(), "telephone");
    assert_eq!(bound.endpoint.endpoint().as_str(), "desk");
    assert_eq!(bound.endpoint.transport(), Transport::Sip);
    assert!(bind(route(), "other-member").is_err());
    let mut foreign = route();
    foreign.tenant = Some("other-installation".into());
    assert!(bind(foreign, "identity").is_err());
    let mut expired = route();
    expired.expires_at = Some(chrono::Utc::now() - chrono::Duration::seconds(5));
    assert!(bind(expired, "identity").is_err());
}
