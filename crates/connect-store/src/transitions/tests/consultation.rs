//! Controlled Session registrations exercise Store admission with no external media.
use super::*;
#[test]
fn consultation_excludes_retained_remote_and_requires_an_explicit_primary_in_private_audience() {
    let f = Fixture::new();
    let extra = f.store.create_identity("other-consultant").unwrap().id;
    let revision = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .revision;
    let added = f
        .store
        .execute_membership(
            &f.keys[0],
            connect_protocol::membership::MembershipRequest {
                operation_id: "add-other-consultant".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: connect_protocol::membership::MembershipAction::Add {
                    identity_id: extra,
                    kind: connect_protocol::provisioning::IdentityKind::Human,
                    role: "consultant".into(),
                },
            },
        )
        .unwrap();
    let connect_protocol::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!()
    };
    f.republish();
    for (name, private) in [
        (
            "remote-in-private",
            vec![f.parts[0].clone(), f.parts[1].clone()],
        ),
        (
            "primary-not-private",
            vec![f.parts[2].clone(), participant.participant_id],
        ),
    ] {
        let mut request = f.request(name);
        request.connection_id = Some("conn-alice".into());
        let TransitionIntent::Consult {
            private_participants,
            ..
        } = &mut request.intent
        else {
            panic!()
        };
        *private_participants = private;
        assert_eq!(
            f.store
                .admit_transition(&f.keys[0], request)
                .unwrap_err()
                .code,
            "invalid-request"
        );
        f.assert_consultation(name, None);
    }
    let mut request = f.request("private-primary");
    request.connection_id = Some("conn-alice".into());
    assert_eq!(
        f.store.admit_transition(&f.keys[0], request).unwrap().state,
        OperationState::Accepted
    );
}
#[test]
fn consultation_cannot_treat_a_declared_ready_row_as_a_settled_native_retained_route() {
    // The offer has a settled journal result, but the Session owner has
    // not published the retained registration. No route can use it yet.
    let f = Fixture::with_observations(Limits::default(), false, |_, _| {});
    assert!(f.offers[1].current());
    assert_eq!(
        f.store
            .admit_transition(&f.keys[0], f.request("unconfirmed-ready"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    let c = f.store.connection().unwrap();
    assert!(!authority::retained_ready(&c, "conn-bob", "ready", &f.store).unwrap());
    assert!(!authority::retained_ready(&c, "conn-carol", "preparing", &f.store).unwrap());
    drop(c);
    f.assert_consultation("unconfirmed-ready", None);
}

#[test]
fn retirement_with_a_completed_registration_never_restores_the_retained_route() {
    let f = Fixture::new();
    let bob = &f.offers[1];
    assert!(bob.current());
    bob.retire();
    assert!(!bob.current());
    assert!(f.offers[0].current());
    assert_eq!(
        f.store
            .admit_transition(&f.keys[0], f.request("retired-bob"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.assert_consultation("retired-bob", None);
}
